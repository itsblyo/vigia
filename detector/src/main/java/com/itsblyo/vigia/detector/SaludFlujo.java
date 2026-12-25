package com.itsblyo.vigia.detector;

import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Component;

/** La aplicación puede seguir encendida con el flujo muerto: así se nota desde fuera. */
@Component
class SaludFlujo implements HealthIndicator {

    private final StreamsBuilderFactoryBean fabrica;

    SaludFlujo(StreamsBuilderFactoryBean fabrica) {
        this.fabrica = fabrica;
    }

    @Override
    public Health health() {
        var flujo = fabrica.getKafkaStreams();
        if (flujo == null) {
            return Health.down().withDetail("estado", "sin iniciar").build();
        }
        var estado = flujo.state();
        return (estado.isRunningOrRebalancing() ? Health.up() : Health.down()).withDetail("estado", estado.name()).build();
    }
}
