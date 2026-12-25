package com.itsblyo.vigia.ingesta;

import com.itsblyo.vigia.eventos.Transaccion;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;

@SpringBootApplication
public class IngestaApplication {

    public static void main(String[] args) {
        SpringApplication.run(IngestaApplication.class, args);
    }

    @Bean
    NewTopic transacciones() {
        return TopicBuilder.name(Transaccion.TEMA).partitions(6).replicas(1).build();
    }
}
