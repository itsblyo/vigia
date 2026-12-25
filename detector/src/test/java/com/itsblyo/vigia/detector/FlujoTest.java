package com.itsblyo.vigia.detector;

import static org.assertj.core.api.Assertions.assertThat;

import com.itsblyo.vigia.eventos.Alerta;
import com.itsblyo.vigia.eventos.Alerta.Tipo;
import com.itsblyo.vigia.eventos.Resumen;
import com.itsblyo.vigia.eventos.Transaccion;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.serializer.JsonSerde;

/** Ejecuta la topología real en memoria, sin levantar Kafka. */
class FlujoTest {

    private static final Instant T0 = Instant.parse("2030-01-07T15:00:00Z");
    private static final double[] PIURA = {-5.1945, -80.6328};
    private static final double[] LIMA = {-12.0464, -77.0428};

    private TopologyTestDriver kafka;
    private TestInputTopic<String, Transaccion> entrada;
    private TestOutputTopic<String, Alerta> alertas;
    private TestOutputTopic<String, Resumen> resumen;

    @BeforeEach
    void armar() {
        var constructor = new StreamsBuilder();
        new Flujo().armar(constructor);
        var p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, "prueba-" + UUID.randomUUID());
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "sin-uso:9092");
        p.put(StreamsConfig.STATE_DIR_CONFIG, "target/kafka-streams");
        kafka = new TopologyTestDriver(constructor.build(), p);
        var texto = Serdes.String();
        entrada = kafka.createInputTopic(Transaccion.TEMA, texto.serializer(), new JsonSerde<>(Transaccion.class).serializer());
        alertas = kafka.createOutputTopic(Alerta.TEMA, texto.deserializer(), new JsonSerde<>(Alerta.class).deserializer());
        resumen = kafka.createOutputTopic(Resumen.TEMA, texto.deserializer(), new JsonSerde<>(Resumen.class).deserializer());
    }

    @AfterEach
    void cerrar() {
        kafka.close();
    }

    @Test
    void avisaUnaVezCuandoHayUnaRafaga() {
        for (int i = 0; i < 8; i++) {
            comprar("a", 20, PIURA, i * 5);
        }
        assertThat(tipos()).containsExactly(Tipo.RAFAGA);
    }

    @Test
    void cuatroComprasSeguidasSonNormalesYCadaTarjetaVaPorSuLado() {
        for (int i = 0; i < 4; i++) {
            comprar("a", 20, PIURA, i * 5);
            comprar("b", 20, PIURA, i * 5);
        }
        assertThat(tipos()).isEmpty();
    }

    @Test
    void nadieViajaDePiuraALimaEnDiezMinutos() {
        comprar("a", 20, PIURA, 0);
        comprar("a", 20, LIMA, 600);
        assertThat(alertas.readValue().detalle()).isEqualTo("858 km en 10 min");

        comprar("b", 20, PIURA, 0);
        comprar("b", 20, LIMA, 3 * 3600); // tres horas alcanzan para un vuelo
        assertThat(tipos()).isEmpty();
    }

    @Test
    void aprendeElGastoHabitualYNoSeAcostumbraAlFraude() {
        for (int i = 0; i < 12; i++) {
            comprar("a", 40 + i % 3 * 5, PIURA, i * 600);
        }
        assertThat(tipos()).isEmpty();
        comprar("a", 900, PIURA, 8000);
        comprar("a", 900, PIURA, 9000);
        assertThat(tipos()).containsExactly(Tipo.MONTO_INUSUAL, Tipo.MONTO_INUSUAL);
    }

    @Test
    void unaTransaccionRepetidaNoCuentaDosVeces() {
        var t = transaccion("a", 20, PIURA, 0);
        for (int i = 0; i < 6; i++) {
            entrada.pipeInput(t.tarjeta(), t);
        }
        assertThat(tipos()).isEmpty();
    }

    @Test
    void resumeCadaDiezSegundosSegunLaHoraDeCompra() {
        comprar("a", 10, PIURA, 1);
        comprar("b", 15, PIURA, 9);
        comprar("c", 7, PIURA, 12);
        assertThat(resumen.readValuesToList()).last().satisfies(r -> assertThat(r.cantidad()).isEqualTo(1));
        comprar("d", 5, PIURA, 5); // llegó tarde, pero pertenece a la primera ventana
        var r = resumen.readValue();
        assertThat(r.desde()).isEqualTo(T0);
        assertThat(r.cantidad()).isEqualTo(3);
        assertThat(r.monto()).isEqualByComparingTo("30");
    }

    private void comprar(String tarjeta, double monto, double[] lugar, long segundos) {
        entrada.pipeInput(tarjeta, transaccion(tarjeta, monto, lugar, segundos));
    }

    private static Transaccion transaccion(String tarjeta, double monto, double[] lugar, long segundos) {
        return new Transaccion(UUID.randomUUID(), tarjeta, BigDecimal.valueOf(monto), "Bodega", lugar[0], lugar[1],
                T0.plusSeconds(segundos));
    }

    private List<Tipo> tipos() {
        return alertas.readValuesToList().stream().map(Alerta::tipo).toList();
    }
}
