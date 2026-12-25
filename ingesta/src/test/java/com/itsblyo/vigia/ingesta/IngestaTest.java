package com.itsblyo.vigia.ingesta;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.itsblyo.vigia.eventos.Transaccion;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

@WebMvcTest(properties = "API_KEY=clave-solo-para-pruebas")
class IngestaTest {

    @Autowired
    MockMvc web;
    @MockitoBean
    KafkaTemplate<String, Transaccion> kafka;

    @Test
    void aceptaCuandoKafkaConfirma() throws Exception {
        when(kafka.send(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        var r = enviar("tar_abcd", "clave-solo-para-pruebas").andExpect(request().asyncStarted()).andReturn();
        web.perform(asyncDispatch(r)).andExpect(status().isAccepted());
        verify(kafka).send(eq(Transaccion.TEMA), eq("tar_abcd"), any());
    }

    @Test
    void siKafkaFallaNoFingeQueLaRecibio() throws Exception {
        when(kafka.send(any(), any(), any())).thenReturn(CompletableFuture.failedFuture(new RuntimeException("caído")));
        var r = enviar("tar_abcd", "clave-solo-para-pruebas").andReturn();
        web.perform(asyncDispatch(r)).andExpect(status().isServiceUnavailable());
    }

    @Test
    void rechazaNumerosDeTarjetaYClavesFalsas() throws Exception {
        enviar("4111111111111111", "clave-solo-para-pruebas").andExpect(status().isBadRequest());
        enviar("tar_abcd", "otra").andExpect(status().isUnauthorized());
        verify(kafka, never()).send(any(), any(), any());
    }

    private ResultActions enviar(String tarjeta, String clave) throws Exception {
        return web.perform(post("/api/transacciones").header("X-API-Key", clave).contentType(MediaType.APPLICATION_JSON).content("""
                {"id":"0f8fad5b-d9cb-469f-a165-70867728950e","tarjeta":"%s","monto":10,"comercio":"Bodega",
                 "latitud":-5.19,"longitud":-80.63,"momento":"%s"}""".formatted(tarjeta, Instant.now())));
    }
}
