package com.itsblyo.vigia.ingesta;

import com.itsblyo.vigia.eventos.Transaccion;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.util.Assert;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@Tag(name = "Ingesta", description = "Recibe transacciones para vigilarlas")
@RestController
class IngestaController {

    private final KafkaTemplate<String, Transaccion> kafka;
    private final byte[] clave;

    IngestaController(KafkaTemplate<String, Transaccion> kafka, @Value("${vigia.api-key}") String clave) {
        Assert.isTrue(clave.length() >= 16, "API_KEY necesita al menos 16 caracteres");
        this.kafka = kafka;
        this.clave = clave.getBytes(StandardCharsets.UTF_8);
    }

    record NuevaTransaccion(
            @NotNull UUID id,
            @Schema(example = "tar_7f3k9a", description = "Identificador interno. Un número de tarjeta real se rechaza.")
            @NotNull @Pattern(regexp = "tar_[a-z0-9]{4,40}") String tarjeta,
            @Schema(example = "129.90") @NotNull @DecimalMin("0.01") @Digits(integer = 9, fraction = 2) BigDecimal monto,
            @Schema(example = "Bodega de ejemplo") @NotBlank @Size(max = 120) String comercio,
            @Schema(example = "-5.1945") @DecimalMin("-90") @DecimalMax("90") double latitud,
            @Schema(example = "-80.6328") @DecimalMin("-180") @DecimalMax("180") double longitud,
            @NotNull Instant momento) {
    }

    record Recibida(UUID id) {
    }

    @Operation(summary = "Enviar una transacción", description = "Responde cuando Kafka confirma que la guardó.")
    @PostMapping("/api/transacciones")
    @ResponseStatus(HttpStatus.ACCEPTED)
    CompletableFuture<Recibida> recibir(@RequestHeader("X-API-Key") String recibida, @Valid @RequestBody NuevaTransaccion n) {
        if (!MessageDigest.isEqual(clave, recibida.getBytes(StandardCharsets.UTF_8))) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "X-API-Key no es válida");
        }
        if (n.momento().isAfter(Instant.now().plus(Duration.ofMinutes(1)))) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "La hora está en el futuro");
        }
        // La tarjeta es la clave: todas sus transacciones llegan en orden a la misma partición
        return kafka.send(Transaccion.TEMA, n.tarjeta(), new Transaccion(n.id(), n.tarjeta(), n.monto(), n.comercio(),
                        n.latitud(), n.longitud(), n.momento()))
                .handle((ok, error) -> {
                    if (error != null) {
                        throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Intenta de nuevo en un momento", error);
                    }
                    return new Recibida(n.id());
                });
    }
}
