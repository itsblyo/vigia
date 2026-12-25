# Vigía

Detección de fraude en tiempo real con Kafka Streams, y un panel que muestra las alertas al momento.

> Proyecto personal. La empresa, los datos y los usuarios son ficticios.

![Panel](docs/panel.png)

## Arquitectura

```mermaid
flowchart LR
  T[Sistema de pagos] -- REST --> I[Ingesta]
  I -- transacciones --> K{{Kafka}}
  K --> D[Detector<br/>Kafka Streams]
  D -- alertas y resumen --> K
  K --> A[Alertas]
  A -- Server-Sent Events --> P[Panel]
  A --- B[(PostgreSQL)]
```

## Qué detecta

| Alerta | Cuándo |
|---|---|
| Ráfaga | 5 compras en menos de un minuto |
| Viaje imposible | Dos compras tan lejos que habría que viajar a más de 900 km/h |
| Monto inusual | Muy por encima del gasto habitual de esa tarjeta |

## Decisiones

- **Exactamente una vez** dentro de Kafka (`exactly_once_v2`). El id de cada alerta sale de la transacción y la regla, así que reprocesar no la duplica.
- **Hora de la compra**, no hora de llegada. Las transacciones atrasadas entran en su ventana correcta.
- **Aprende sin guardar el historial.** La media y la varianza se actualizan con el método de Welford, y un monto sospechoso no se aprende.
- **Regla pura.** [Perfil.java](detector/src/main/java/com/itsblyo/vigia/detector/Perfil.java) no conoce Kafka, y la topología se prueba en memoria.
- **Sin números de tarjeta.** La API solo acepta identificadores internos (`tar_…`).
- **Salud real.** Si el flujo muere, el chequeo de salud lo muestra aunque la aplicación siga encendida.

## Cómo correrlo

Necesitas Docker y, para la demo, Node 18 o superior.

```bash
cp .env.example .env   # y cambia los valores
docker compose up -d --build --wait
node scripts/demo.mjs
```

Panel en http://localhost:9482 (usuario `analista`) y Swagger en http://localhost:9480/swagger-ui.html.

## Pruebas

```bash
mvn verify            # usa Testcontainers: solo necesita Java 17, Maven y Docker
node scripts/demo.mjs # recorre el sistema ya levantado
```


## Límites conocidos

- Son reglas y estadística, no un modelo entrenado.
- Kafka corre con un solo nodo, sin réplicas.

**Stack:** Java 17, Spring Boot 3.5, Kafka Streams, PostgreSQL, Server-Sent Events, Flyway, Docker.
