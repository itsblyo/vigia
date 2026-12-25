package com.itsblyo.vigia.alertas;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.itsblyo.vigia.eventos.Alerta;
import com.itsblyo.vigia.eventos.Resumen;
import java.io.IOException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.http.MediaType;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Reenvía a los paneles abiertos. Cada réplica usa un grupo propio, y por eso todas reciben
 * todo: da igual a cuál esté conectado cada panel.
 */
@Component
class EnVivo {

    private final Set<SseEmitter> paneles = ConcurrentHashMap.newKeySet();
    private final ObjectMapper json;

    EnVivo(ObjectMapper json) {
        this.json = json;
    }

    SseEmitter conectar() {
        var panel = new SseEmitter(0L);
        panel.onCompletion(() -> paneles.remove(panel));
        panel.onTimeout(() -> paneles.remove(panel));
        panel.onError(e -> paneles.remove(panel));
        paneles.add(panel);
        return panel;
    }

    @KafkaListener(topics = {Alerta.TEMA, Resumen.TEMA}, groupId = "alertas-vivo-${random.uuid}",
            properties = "auto.offset.reset=latest")
    void alRecibir(ConsumerRecord<String, String> r) throws JsonProcessingException {
        boolean esAlerta = r.topic().equals(Alerta.TEMA);
        // En Kafka la fecha viaja como número. El panel debe recibir el mismo formato que da la API
        var datos = json.writeValueAsString(json.readValue(r.value(), esAlerta ? Alerta.class : Resumen.class));
        enviar(() -> SseEmitter.event().name(esAlerta ? "alerta" : "resumen").data(datos, MediaType.APPLICATION_JSON));
    }

    /** Descubre y olvida los paneles que se cerraron sin avisar. */
    @Scheduled(fixedDelay = 15_000)
    void latido() {
        enviar(() -> SseEmitter.event().comment("sigo aquí"));
    }

    /** Sin esto, el apagado esperaría 30 segundos por cada panel abierto. */
    @EventListener(ContextClosedEvent.class)
    void cerrar() {
        paneles.forEach(SseEmitter::complete);
    }

    private void enviar(Supplier<SseEmitter.SseEventBuilder> evento) {
        for (var panel : paneles) {
            try {
                panel.send(evento.get());
            } catch (IOException | IllegalStateException e) {
                paneles.remove(panel);
            }
        }
    }
}
