package com.itsblyo.vigia.detector;

import com.itsblyo.vigia.eventos.Alerta;
import com.itsblyo.vigia.eventos.Alerta.Tipo;
import com.itsblyo.vigia.eventos.Transaccion;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

/**
 * Lo que el sistema recuerda de una tarjeta. Es inmutable y no sabe de Kafka: recibe una
 * transacción y devuelve el perfil nuevo junto con las alertas.
 *
 * <p>La media y la varianza se actualizan con el método de Welford, sin guardar el historial.
 */
public record Perfil(List<Reciente> recientes, Transaccion ultima, long cantidad, double media, double desviaciones) {

    static final Duration VENTANA = Duration.ofMinutes(1);
    static final int RAFAGA = 5;
    static final double KMH_MAXIMO = 900;   // la velocidad de un avión comercial
    static final double KM_MINIMO = 50;     // por debajo, puede ser imprecisión del GPS
    static final int HISTORIA_MINIMA = 10;  // antes de eso no se sabe qué es normal
    static final double SIGMAS = 4;

    public record Reciente(UUID id, Instant momento) {
    }

    public record Resultado(Perfil perfil, List<Alerta> alertas) {
    }

    public static Perfil nuevo() {
        return new Perfil(List.of(), null, 0, 0, 0);
    }

    public Resultado revisar(Transaccion t) {
        if (recientes.stream().anyMatch(r -> r.id().equals(t.id()))) {
            return new Resultado(this, List.of()); // la misma transacción, enviada otra vez
        }
        var alertas = new ArrayList<Alerta>();

        var nuevas = new ArrayList<>(recientes.stream()
                .filter(r -> r.momento().isAfter(t.momento().minus(VENTANA))).toList());
        nuevas.add(new Reciente(t.id(), t.momento()));
        long enVentana = nuevas.stream().filter(r -> !r.momento().isAfter(t.momento())).count();
        if (enVentana == RAFAGA) { // avisa al cruzar el límite, no en cada compra siguiente
            alertas.add(Alerta.de(Tipo.RAFAGA, t, enVentana + " compras en menos de un minuto"));
        }

        boolean enOrden = ultima == null || t.momento().isAfter(ultima.momento());
        if (ultima != null && enOrden) {
            double km = distancia(ultima, t);
            double horas = Duration.between(ultima.momento(), t.momento()).toMillis() / 3_600_000.0;
            if (km > KM_MINIMO && km / horas > KMH_MAXIMO) {
                alertas.add(Alerta.de(Tipo.VIAJE_IMPOSIBLE, t, String.format(Locale.ROOT, "%.0f km en %.0f min", km, horas * 60)));
            }
        }

        double monto = t.monto().doubleValue();
        // El piso evita alertar por céntimos cuando alguien siempre gasta lo mismo
        double sigma = Math.max(Math.sqrt(cantidad > 1 ? desviaciones / (cantidad - 1) : 0), media * 0.1);
        boolean inusual = cantidad >= HISTORIA_MINIMA && monto > media + SIGMAS * sigma;
        if (inusual) {
            alertas.add(Alerta.de(Tipo.MONTO_INUSUAL, t, String.format(Locale.ROOT, "%.1f veces su gasto habitual", monto / media)));
        }

        // Un monto sospechoso no se aprende: si no, el fraude se volvería lo normal
        long n = inusual ? cantidad : cantidad + 1;
        double m = inusual ? media : media + (monto - media) / n;
        double d = inusual ? desviaciones : desviaciones + (monto - media) * (monto - m);
        return new Resultado(new Perfil(List.copyOf(nuevas), enOrden ? t : ultima, n, m, d), List.copyOf(alertas));
    }

    static double distancia(Transaccion a, Transaccion b) {
        double lat = Math.toRadians(b.latitud() - a.latitud()) / 2;
        double lon = Math.toRadians(b.longitud() - a.longitud()) / 2;
        double h = Math.pow(Math.sin(lat), 2) + Math.cos(Math.toRadians(a.latitud()))
                * Math.cos(Math.toRadians(b.latitud())) * Math.pow(Math.sin(lon), 2);
        return 2 * 6371 * Math.asin(Math.sqrt(h));
    }
}
