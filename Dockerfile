# syntax=docker/dockerfile:1
# Un solo Dockerfile para todos: SERVICIO elige cuál empaquetar.
FROM maven:3.9-eclipse-temurin-17 AS compilar
WORKDIR /app
COPY . .
RUN --mount=type=cache,target=/root/.m2 mvn -q -B -DskipTests package

# No es Alpine a propósito: RocksDB, que usa Kafka Streams, necesita glibc y libstdc++
FROM eclipse-temurin:17-jre
ARG SERVICIO
RUN useradd --no-create-home app
USER app
COPY --from=compilar /app/${SERVICIO}/target/${SERVICIO}-1.0.0.jar /app.jar
# Dentro de Docker todos escuchan en el mismo puerto, y así comparten el chequeo de salud
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=70" SERVER_PORT=8080
HEALTHCHECK --interval=5s --timeout=5s --start-period=60s --retries=5 \
  CMD wget -q -O /dev/null http://localhost:8080/actuator/health || exit 1
ENTRYPOINT ["java", "-jar", "/app.jar"]
