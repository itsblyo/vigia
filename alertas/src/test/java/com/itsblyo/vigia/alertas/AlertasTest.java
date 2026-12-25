package com.itsblyo.vigia.alertas;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.boot.test.context.SpringBootTest.WebEnvironment.RANDOM_PORT;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.itsblyo.vigia.eventos.Alerta;
import com.itsblyo.vigia.eventos.Transaccion;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.JacksonUtils;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

@SpringBootTest(webEnvironment = RANDOM_PORT, properties = "CLAVE_PANEL=clave-de-prueba")
class AlertasTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class Contenedores {
        @Bean
        @ServiceConnection
        PostgreSQLContainer<?> basePostgres() {
            return new PostgreSQLContainer<>("postgres:17-alpine");
        }

        @Bean
        @ServiceConnection
        KafkaContainer baseKafka() {
            return new KafkaContainer("apache/kafka:3.9.1");
        }
    }

    @Autowired
    KafkaTemplate<String, String> kafka;
    @Autowired
    ObjectMapper json;
    @Autowired
    JdbcClient jdbc;
    @Autowired
    TestRestTemplate web;
    @Autowired
    KafkaListenerEndpointRegistry oyentes;
    @LocalServerPort
    int puerto;

    @BeforeEach
    void esperarOyentes() {
        oyentes.getListenerContainers().forEach(c -> ContainerTestUtils.waitForAssignment(c,
                c.getGroupId().equals("alertas") ? 1 : 2));
        jdbc.sql("delete from alerta").update();
    }

    @Test
    void unaAlertaRepetidaSeGuardaUnaVezYSoloSeResuelveUnaVez() throws Exception {
        var a = publicar();
        kafka.send(Alerta.TEMA, a.tarjeta(), json.writeValueAsString(a)).get();
        await().atMost(Duration.ofSeconds(20)).until(() -> contar() == 1);
        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).until(() -> contar() == 1);

        assertThat(resolver(a.id(), "FRAUDE", null)).isEqualTo(204);
        assertThat(resolver(a.id(), "DESCARTADA", null)).isEqualTo(409);
    }

    @Test
    void elPanelRecibeLaAlertaEnVivo() throws Exception {
        var pedido = HttpRequest.newBuilder(URI.create("http://localhost:" + puerto + "/api/alertas/en-vivo"))
                .header("Authorization", "Basic " + HttpHeaders.encodeBasicAuth("analista", "clave-de-prueba", null)).build();
        // El servidor envía las cabeceras junto con el primer evento
        var respuesta = HttpClient.newHttpClient().sendAsync(pedido, BodyHandlers.ofInputStream());
        var linea = CompletableFuture.supplyAsync(() -> {
            var lector = new BufferedReader(new InputStreamReader(respuesta.join().body()));
            return lector.lines().filter(l -> l.startsWith("data:")).findFirst().orElseThrow();
        });
        await().pollDelay(Duration.ofMillis(500)).until(() -> true);

        var a = publicar();

        // La misma fecha que daría la API, para que el panel ordene bien
        assertThat(linea.get(20, TimeUnit.SECONDS)).contains(a.id().toString(), "\"" + a.momento() + "\"");
    }

    @Test
    void sinClaveODesdeOtraWebNoSePuedeCambiarNada() throws Exception {
        var a = publicar();
        await().atMost(Duration.ofSeconds(20)).until(() -> contar() == 1);

        assertThat(web.getForEntity("/api/alertas", String.class).getStatusCode().value()).isEqualTo(401);
        assertThat(resolver(a.id(), "DESCARTADA", "cross-site")).isEqualTo(403);
        assertThat(resolver(a.id(), "FRAUDE", "same-origin")).isEqualTo(204);
    }

    private Alerta publicar() throws Exception {
        var t = new Transaccion(UUID.randomUUID(), "tar_prueba", new BigDecimal("50.00"), "Bodega", 0, 0, Instant.now());
        var a = Alerta.de(Alerta.Tipo.RAFAGA, t, "5 compras en menos de un minuto");
        // Se escribe igual que el detector, con las fechas como números
        kafka.send(Alerta.TEMA, a.tarjeta(), JacksonUtils.enhancedObjectMapper().writeValueAsString(a)).get();
        return a;
    }

    private int resolver(UUID id, String estado, String origen) {
        var cabeceras = new HttpHeaders();
        if (origen != null) {
            cabeceras.set("Sec-Fetch-Site", origen);
        }
        return web.withBasicAuth("analista", "clave-de-prueba").postForEntity("/api/alertas/" + id + "/resolver",
                new HttpEntity<>(Map.of("estado", estado), cabeceras), String.class).getStatusCode().value();
    }

    private long contar() {
        return jdbc.sql("select count(*) from alerta").query(Long.class).single();
    }
}
