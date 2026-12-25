package com.itsblyo.vigia.detector;

import com.itsblyo.vigia.eventos.Alerta;
import com.itsblyo.vigia.eventos.Resumen;
import com.itsblyo.vigia.eventos.Transaccion;
import java.time.Duration;
import java.util.Set;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorSupplier;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonSerde;

/**
 * transacciones ─┬─ perfil por tarjeta ──▶ alertas
 *                └─ ventanas de 10 s ────▶ resumen
 */
@Configuration
class Flujo {

    private static final String PERFILES = "perfiles";

    @Autowired
    void armar(StreamsBuilder constructor) {
        KStream<String, Transaccion> transacciones = constructor.stream(Transaccion.TEMA,
                Consumed.with(Serdes.String(), json(Transaccion.class))
                        // Cuenta la hora de la compra, no la hora en que llegó
                        .withTimestampExtractor((r, previo) -> r.value() instanceof Transaccion t
                                ? t.momento().toEpochMilli() : previo));

        transacciones.processValues(new Vigilante())
                .to(Alerta.TEMA, Produced.with(Serdes.String(), json(Alerta.class)));

        transacciones.groupBy((tarjeta, t) -> "total", Grouped.with(Serdes.String(), json(Transaccion.class)))
                .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofSeconds(10), Duration.ofSeconds(30)))
                .aggregate(Resumen::vacio, (k, t, r) -> r.sumar(t.monto()), Materialized.with(Serdes.String(), json(Resumen.class)))
                .toStream()
                .map((ventana, r) -> KeyValue.pair(ventana.key(),
                        new Resumen(ventana.window().startTime(), r.cantidad(), r.monto())))
                .to(Resumen.TEMA, Produced.with(Serdes.String(), json(Resumen.class)));
    }

    private static <T> Serde<T> json(Class<T> tipo) {
        return new JsonSerde<>(tipo).ignoreTypeHeaders().noTypeInfo();
    }

    /** Kafka Streams guarda el perfil en disco y lo respalda en un tema: sobrevive a un reinicio. */
    private static final class Vigilante implements FixedKeyProcessorSupplier<String, Transaccion, Alerta> {

        @Override
        public Set<StoreBuilder<?>> stores() {
            return Set.of(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(PERFILES), Serdes.String(), json(Perfil.class)));
        }

        @Override
        public FixedKeyProcessor<String, Transaccion, Alerta> get() {
            return new FixedKeyProcessor<>() {
                private FixedKeyProcessorContext<String, Alerta> contexto;
                private KeyValueStore<String, Perfil> perfiles;

                @Override
                public void init(FixedKeyProcessorContext<String, Alerta> contexto) {
                    this.contexto = contexto;
                    this.perfiles = contexto.getStateStore(PERFILES);
                }

                @Override
                public void process(FixedKeyRecord<String, Transaccion> registro) {
                    var perfil = perfiles.get(registro.key());
                    var resultado = (perfil == null ? Perfil.nuevo() : perfil).revisar(registro.value());
                    perfiles.put(registro.key(), resultado.perfil());
                    resultado.alertas().forEach(a -> contexto.forward(registro.withValue(a)));
                }
            };
        }
    }
}
