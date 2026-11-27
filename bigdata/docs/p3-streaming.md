# P3 · Inferencia en streaming (4 ptos)

**Guía:** S10, paso 3.7.2 (inferencia en tiempo real).

**Qué pide:** en el cuaderno de Jupyter, recargar el modelo guardado y aplicarlo con `foreachBatch` sobre el topic de Kafka. **Cada lectura nueva produce una predicción** del valor siguiente, visible en la salida de la celda o en un Parquet. Aquí todavía no se usa Grafana.

```mermaid
flowchart LR
    K[(Kafka)] -- readStream latest --> P[from_json + filtro]
    P --> M[modelo_cargado.transform]
    M --> FB[foreachBatch]
    FB --> PQ[Parquet predicciones_stream]
```

---

## Paso 8 · `readStream` + modelo + `foreachBatch`

**Objetivo:** que cada lectura nueva pase por el modelo guardado y quede su predicción en un Parquet.

**Dónde mirar:** S10, 3.7.2.

**Qué adaptar:** el topic, el esquema (el del Paso 5), `estacionId` → `sensorId` y `CE` → `temperatura`.

??? success "Respuesta"
    **Celda A: leer Kafka en vivo y aplicar el modelo**
    ```python
    crudo_stream = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "renzojuli-temperatura-eventos")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load())

    eventos = (crudo_stream
        .select(F.from_json(F.col("value").cast("string"), esquema).alias("e"))
        .select("e.*")
        .filter(F.col("sensorId") == "esp32-renzojuli")
        .filter(F.col("temperatura").isNotNull()))

    predicciones_stream = modelo_cargado.transform(eventos)
    ```

    **Celda B: `foreachBatch`, arrancar la consulta**
    ```python
    RUTA_PRED  = "/home/jovyan/work/artifacts/renzojuli_examen/predicciones_stream"
    CHECKPOINT = "/home/jovyan/work/artifacts/renzojuli_examen/chk_predicciones"

    def guardar_predicciones_microlote(df_microlote, id_lote):
        filas = df_microlote.count()
        if filas == 0:
            print(f"Micro-lote {id_lote}: sin filas")
            return
        df_microlote.select(
            F.lit(id_lote).alias("batchId"), "sensorId",
            (F.col("timestamp") / 1000).cast("timestamp").alias("fechaHora"),
            "temperatura",
            F.col("prediction").alias("prediccionSiguiente"),
        ).write.mode("append").parquet(RUTA_PRED)
        print(f"Micro-lote {id_lote}: {filas} predicciones guardadas")

    consulta = (predicciones_stream.writeStream
        .foreachBatch(guardar_predicciones_microlote)
        .option("checkpointLocation", CHECKPOINT)
        .start())
    ```

    **Celda C: ver las predicciones** (es lo que mira el docente)
    ```python
    spark.read.parquet(RUTA_PRED).orderBy(F.desc("fechaHora")).show(10, truncate=False)
    ```

    | Parte | Qué hace |
    |---|---|
    | **`readStream`** (no `read`) | Se queda escuchando mensajes nuevos |
    | `startingOffsets = "latest"` | Solo lo que llegue desde ahora, no el historial |
    | `failOnDataLoss = "false"` | No se cae si el topic se borró y se volvió a crear |
    | `filter(... isNotNull())` | Una lectura vacía haría fallar al modelo y **mataría el stream** |
    | `modelo_cargado.transform` | Agrega `prediction` **sin reentrenar** |
    | `foreachBatch` | Cada pocos segundos llama a la función con lo nuevo (un micro-lote) |
    | `write.mode("append")` | Agrega filas al Parquet sin borrar las anteriores |
    | `checkpointLocation` | Donde Spark anota hasta qué offset leyó |

    **Cómo recordarlo:** readStream → transform → foreachBatch → write append.

**Esperado:**

```
+-------+---------------+-----------------------+-----------+-------------------+
|batchId|sensorId       |fechaHora              |temperatura|prediccionSiguiente|
+-------+---------------+-----------------------+-----------+-------------------+
|152    |esp32-renzojuli|2026-11-27 04:26:51.875|21.0       |21.05434409975492  |
|151    |esp32-renzojuli|2026-11-27 04:26:50.869|21.0       |21.05434409975492  |
```

Vuelve a correr la celda C: aparecen filas nuevas arriba.

!!! note "Lo que NO lleva (te lo pueden preguntar)"
    Ni `withWatermark` ni `window`. El modelo aprendió a predecir el siguiente valor a partir del **actual**, así que **una sola lectura basta**: no hay que guardar estado entre lecturas.

!!! info "`Micro-lote 0: sin filas`"
    No es un error. Spark dispara el primer micro-lote apenas se suscribe, casi siempre antes de que llegue la primera lectura.

!!! warning "No detengas la consulta"
    La necesitas viva para P4. Si vuelves a correr la Celda B con una consulta anterior viva, primero haz `consulta.stop()`.
