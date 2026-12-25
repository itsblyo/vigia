package com.itsblyo.vigia.eventos;

import java.math.BigDecimal;
import java.time.Instant;

/** Actividad total en una ventana de 10 segundos. */
public record Resumen(Instant desde, long cantidad, BigDecimal monto) {

    public static final String TEMA = "vigia.resumen";

    public static Resumen vacio() {
        return new Resumen(null, 0, BigDecimal.ZERO);
    }

    public Resumen sumar(BigDecimal otro) {
        return new Resumen(desde, cantidad + 1, monto.add(otro));
    }
}
