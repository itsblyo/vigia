package com.itsblyo.vigia.alertas;

import com.itsblyo.vigia.alertas.Bandeja.Estado;
import com.itsblyo.vigia.alertas.Bandeja.Ficha;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import java.security.Principal;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@Tag(name = "Alertas", description = "Revisar y resolver lo que encontró el detector")
@RestController
@RequestMapping("/api/alertas")
class AlertaController {

    private final Bandeja bandeja;
    private final EnVivo enVivo;

    AlertaController(Bandeja bandeja, EnVivo enVivo) {
        this.bandeja = bandeja;
        this.enVivo = enVivo;
    }

    record Resolucion(@NotNull Estado estado) {
    }

    @Operation(summary = "Ver las últimas 50 alertas")
    @GetMapping
    List<Ficha> ultimas() {
        return bandeja.ultimas();
    }

    @Operation(summary = "Recibir alertas y actividad en vivo")
    @GetMapping(path = "/en-vivo", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    SseEmitter enVivo() {
        return enVivo.conectar();
    }

    @Operation(summary = "Resolver una alerta", description = "FRAUDE o DESCARTADA. Solo se resuelve una vez.")
    @PostMapping("/{id}/resolver")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void resolver(Principal analista, @PathVariable UUID id, @Valid @RequestBody Resolucion r) {
        if (r.estado() == Estado.ABIERTA) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Elige FRAUDE o DESCARTADA");
        }
        if (!bandeja.resolver(id, r.estado(), analista.getName())) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "La alerta no existe o ya fue resuelta");
        }
    }
}
