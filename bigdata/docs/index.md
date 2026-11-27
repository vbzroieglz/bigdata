# Examen final práctico de Big Data — Variante 4: temperatura

**Alumno:** Renzo Juli Machaca (`renzojuli`) · **Proyecto:** CriptoAnalytics (`BD-Criptoana-lisis`) · **Duración:** 120 min · **Puntaje:** 20 ptos

!!! info "Para qué es esta guía"
    Es mi guía de estudio, armada después de practicar el examen completo de punta a punta. Cada paso tiene un **reto**: qué lograr, en qué guía mirar y qué adaptar. Debajo va la **respuesta**, plegada para intentarlo antes de mirarla. En el examen (sin IA) solo se consulta lo que permita el docente.

## 1. Qué se construye

El examen extiende la arquitectura Lambda del proyecto con un flujo nuevo de punta a punta. Un sensor simulado publica temperatura, Spark aprende a predecir la temperatura del segundo siguiente y Grafana muestra la lectura real junto a la predicción.

```mermaid
flowchart LR
    A[Wokwi<br/>ESP32 + DHT22] -- MQTT --> B[test.mosquitto.org<br/>broker público]
    B --> C[Puente<br/>bridge.py]
    C -- key = sensorId --> D[(Kafka<br/>renzojuli-temperatura-eventos)]
    D -- read batch --> E[Parquet<br/>historial ~10 min]
    E --> F[Modelo<br/>lead + baseline + LR]
    D -- readStream --> G[foreachBatch<br/>predicción en vivo]
    F -. PipelineModel .-> G
    G -- PUT --> H[Pushgateway]
    H --> I[Prometheus]
    I --> J[Grafana<br/>real vs predicción]
```

| Pregunta | Tramo del flujo | Puntos |
|---|---|---|
| [0 · Máquina desde cero](p0-maquina.md) | Docker → proyecto → servicios encendidos | — |
| [P1 · Ingesta](p1-ingesta.md) | Wokwi → MQTT → puente → Kafka | 5 |
| [P2 · Historial y modelo](p2-historial-modelo.md) | Kafka → Parquet → `lead` → baseline vs. LinearRegression | 6 |
| [P3 · Streaming](p3-streaming.md) | Kafka en vivo → modelo → `foreachBatch` | 4 |
| [P4 · Grafana](p4-grafana.md) | Pushgateway → Prometheus → Grafana | 5 |

## 2. Mis datos de la variante (de memoria)

!!! warning "Un flujo sin tu nombre no se califica"
    Si te equivocas en una sola letra, el dato no llega al siguiente tramo.

| Dato | Valor |
|---|---|
| Variable | `temperatura` (°C, rango −40 a 80, sensor DHT22) |
| sensorId (llave de Kafka) | `esp32-renzojuli` |
| Topic MQTT | `lambda26/renzojuli/temperatura/lecturas` |
| Topic de Kafka | `renzojuli-temperatura-eventos` |
| Job del Pushgateway | `lambda26_renzojuli_ml` |
| Métricas | `lambda26_ml_temperatura_real` y `lambda26_ml_temperatura_prediccion_siguiente` |
| Frecuencia | 1 lectura por segundo |

**Contrato del evento:**

```json
{ "tipoEvento": "sensor.lectura", "sensorId": "esp32-renzojuli", "temperatura": 21.3, "origen": "wokwi", "timestamp": 1789697567664 }
```

## 3. Puertos y nombres de mi proyecto

Todo vive en **un solo `compose.yml`** en la raíz del repo, con contenedores `criptobd-*`.

| Servicio | Desde el navegador | Desde Jupyter / Docker |
|---|---|---|
| Kafka | — | `kafka:9092` |
| Kafka UI | http://localhost:48085 | — |
| Jupyter | http://localhost:8888 (token `criptoanalytics`) | — |
| Prometheus | http://localhost:49090 | `http://prometheus:9090` |
| Pushgateway | http://localhost:49091 | `http://pushgateway:9091` |
| Grafana | http://localhost:43000 (`admin` / `admin`) | — |

!!! danger "El conector de Kafka de las guías NO sirve en mi proyecto"
    Mi Spark es **3.5.0** (Scala 2.12). Las guías traen `_2.13:4.2.0`. El correcto es:
    ```
    org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0
    ```
    Regla: el número tiene que coincidir con la **Version** que muestra Spark.

## 4. Antes de empezar

=== "Máquina del examen (solo Docker)"

    Sigue **[0 · Máquina desde cero](p0-maquina.md)**: descargar el proyecto en ZIP, abrir CMD en la carpeta y encender los 7 servicios. La primera descarga puede tardar 10–20 min: **arráncala en el minuto 0**.

=== "Mi PC (con datos de la práctica)"

    Borra el topic viejo y los resultados para empezar limpio:
    ```bash
    docker compose up -d kafka kafka-ui pyspark-jupyter prometheus pushgateway grafana kafka-exporter
    docker exec -it criptobd-kafka /opt/kafka/bin/kafka-topics.sh --delete --topic renzojuli-temperatura-eventos --bootstrap-server kafka:9092
    ```
    Después borra la carpeta `notebooks\artifacts\renzojuli_examen`.

!!! tip "PC liviana"
    Cierra pestañas y programas pesados. En la práctica Wokwi corrió al 32–43 % de velocidad y publicaba más lento de lo esperado.

## 5. Plan de tiempo

| Minutos | Qué |
|---|---|
| 0–5 | Descargar el ZIP del proyecto y lanzar `docker compose up -d ...` ([página 0](p0-maquina.md)) |
| 5–15 | Mientras descarga: Wokwi con el sketch y el diagrama listos (P1, Paso 3) |
| 15–25 | Servicios arriba: crear el topic, arrancar el puente, ▶ Wokwi |
| 25–35 | **Corre el historial:** mover el slider cada 30–60 s. Mientras tanto, notebook con SparkSession y panel de Grafana armado |
| 35–60 | P2 con ≥ 5 min (ideal 10) de lecturas |
| 60–80 | P3: arrancar el stream |
| 80–100 | P4: Pushgateway, Prometheus, Grafana |
| 100–120 | Margen y revisión en vivo, con Wokwi **visible** |

## 6. Qué revisa el docente en vivo

| Pregunta | Qué mira |
|---|---|
| 1 | Monitor serie de Wokwi; Kafka UI (`renzojuli-temperatura-eventos`, key `esp32-renzojuli`) |
| 2 | Carpeta Parquet con su conteo, dataset con `lead`, RMSE del baseline y del modelo |
| 3 | Salida del `foreachBatch`: una predicción por cada lectura nueva |
| 4 | Prometheus (las dos métricas) y el panel de Grafana mientras mueve el sensor en Wokwi |
