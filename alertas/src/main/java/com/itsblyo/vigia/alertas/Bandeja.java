package com.itsblyo.vigia.alertas;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.itsblyo.vigia.eventos.Alerta;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
class Bandeja {

    private final JdbcClient jdbc;
    private final ObjectMapper json;

    Bandeja(JdbcClient jdbc, ObjectMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    enum Estado { ABIERTA, FRAUDE, DESCARTADA }

    record Ficha(UUID id, String tipo, String tarjeta, BigDecimal monto, String detalle, Instant momento, Estado estado) {
    }

    @KafkaListener(topics = Alerta.TEMA, groupId = "alertas")
    void guardar(String contenido) throws JsonProcessingException {
        var a = json.readValue(contenido, Alerta.class);
        jdbc.sql("""
                insert into alerta (id, tipo, tarjeta, transaccion_id, monto, detalle, momento)
                values (?, ?, ?, ?, ?, ?, ?) on conflict (id) do nothing
                """).params(a.id(), a.tipo().name(), a.tarjeta(), a.transaccionId(), a.monto(), a.detalle(),
                Timestamp.from(a.momento())).update();
    }

    List<Ficha> ultimas() {
        return jdbc.sql("select * from alerta order by momento desc limit 50")
                .query((f, n) -> new Ficha(f.getObject("id", UUID.class), f.getString("tipo"), f.getString("tarjeta"),
                        f.getBigDecimal("monto"), f.getString("detalle"), f.getTimestamp("momento").toInstant(),
                        Estado.valueOf(f.getString("estado")))).list();
    }

    /** Solo la primera persona resuelve la alerta. */
    boolean resolver(UUID id, Estado estado, String quien) {
        return jdbc.sql("""
                update alerta set estado = ?, resuelta_por = ?, resuelta_en = now() where id = ? and estado = 'ABIERTA'
                """).params(estado.name(), quien, id).update() == 1;
    }
}
