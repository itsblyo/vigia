package com.itsblyo.vigia.ingesta;

import io.swagger.v3.oas.annotations.OpenAPIDefinition;
import io.swagger.v3.oas.annotations.info.Info;
import org.springframework.context.annotation.Configuration;

@Configuration
@OpenAPIDefinition(info = @Info(title = "Vigía · Ingesta", version = "1.0", description = "Recibe transacciones para vigilarlas"))
class Documentacion {
}
