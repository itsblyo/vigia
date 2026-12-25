package com.itsblyo.vigia.detector;

import com.itsblyo.vigia.eventos.Alerta;
import com.itsblyo.vigia.eventos.Resumen;
import com.itsblyo.vigia.eventos.Transaccion;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

@SpringBootApplication
@EnableKafkaStreams
public class DetectorApplication {

    public static void main(String[] args) {
        SpringApplication.run(DetectorApplication.class, args);
    }

    @Bean
    KafkaAdmin.NewTopics temas() {
        return new KafkaAdmin.NewTopics(TopicBuilder.name(Transaccion.TEMA).partitions(6).replicas(1).build(),
                TopicBuilder.name(Alerta.TEMA).partitions(3).replicas(1).build(),
                TopicBuilder.name(Resumen.TEMA).partitions(1).replicas(1).build());
    }
}
