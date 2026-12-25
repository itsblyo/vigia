package com.itsblyo.vigia.eventos;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

public record Alerta(UUID id, Tipo tipo, String tarjeta, UUID transaccionId, BigDecimal monto, String detalle,
                     Instant momento) {

    public static final String TEMA = "vigia.alertas";

    public enum Tipo { RAFAGA, VIAJE_IMPOSIBLE, MONTO_INUSUAL }

    /** El id sale de la transacción y la regla: reprocesar produce la misma alerta, no otra. */
    public static Alerta de(Tipo tipo, Transaccion t, String detalle) {
        var id = UUID.nameUUIDFromBytes((t.id() + "/" + tipo).getBytes(StandardCharsets.UTF_8));
        return new Alerta(id, tipo, t.tarjeta(), t.id(), t.monto(), detalle, t.momento());
    }
}
