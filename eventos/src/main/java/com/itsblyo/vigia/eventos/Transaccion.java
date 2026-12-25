package com.itsblyo.vigia.eventos;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** "tarjeta" es un identificador interno, nunca el número real. */
public record Transaccion(UUID id, String tarjeta, BigDecimal monto, String comercio, double latitud, double longitud,
                          Instant momento) {

    public static final String TEMA = "vigia.transacciones";
}
