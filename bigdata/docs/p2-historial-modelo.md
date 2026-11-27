# P2 · Historial y modelo (6 ptos)

**Guías:** S03 (escribir y leer Parquet) y S10, pasos 3.3 a 3.6.

| Ítem | Puntos |
|---|---|
| Historial en Parquet | 2 |
| Dataset supervisado y división | 2 |
| Modelo y baseline | 2 |

!!! warning "Empieza P2 solo cuando ya tengas lecturas llegando"
    El historial son los ~10 minutos (mínimo 5) que se acumulan mientras avanzas. **Mueve el slider del DHT22 cada 30–60 s** durante todo ese tiempo.

**Cómo mover el slider (ejemplo de 5 minutos):**

| Minuto | Slider |
|---|---|
| 0:00 | 35 °C |
| ~0:45 | 15 °C |
| ~1:30 | 30 °C |
| ~2:15 | 10 °C |
| ~3:00 | 25 °C |
| ~3:45 | 40 °C |
| ~4:30 | 20 °C |

Entre un cambio y otro **no toques nada**. Así el modelo ve un sensor que a veces se queda quieto y a veces salta. Después de cada cambio, revisa en el monitor serie que `"temperatura":` muestre el valor nuevo (tarda ~2 s: el DHT22 se actualiza cada 2 s).

---

## Paso 4 · Notebook y SparkSession

**Objetivo:** encender Spark **con el conector de Kafka**.

**Dónde mirar:** S10, 3.1.1.

**Qué adaptar:** el conector. El de la guía (`_2.13:4.2.0`) no funciona en mi proyecto.

??? success "Respuesta"
    En Jupyter → carpeta `work` → **File → New → Notebook** → `examen_renzojuli.ipynb`.

    ```python
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    spark = (
        SparkSession.builder
        .appName("examen-renzojuli")
        .master("local[*]")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark
    ```

    **Esperado:** "SparkSession - in-memory", **Version v3.5.0**.

!!! danger "Error frecuente (me pasó en la práctica)"
    Si corriste la celda con el conector equivocado, corregir la línea **no basta**: `getOrCreate()` devuelve el Spark viejo. Haz **Kernel → Restart Kernel** (ícono ↻) y vuelve a correrla. A la izquierda debe decir **`[1]`**.

---

## Paso 5 · Historial en Parquet

**Objetivo:** leer **todo** el topic una sola vez, convertir el JSON en columnas, guardarlo en Parquet y mostrar el conteo.

**Dónde mirar:** S10 3.7.2 (esquema y `from_json`) y S03 3.10–3.11 (Parquet).

**Qué adaptar:** la guía usa `readStream` (en vivo). Aquí va **`read`** (batch) con `startingOffsets = earliest` y `endingOffsets = latest`. El esquema lleva solo los 5 campos del contrato.

??? success "Respuesta"
    ```python
    from pyspark.sql.types import StructType, StringType, DoubleType, LongType

    # 1) Esquema: los 5 campos del contrato
    esquema = (StructType()
        .add("tipoEvento", StringType())
        .add("sensorId", StringType())
        .add("temperatura", DoubleType())
        .add("origen", StringType())
        .add("timestamp", LongType()))

    # 2) Leer TODO el topic, una sola vez (batch)
    crudo = (spark.read.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "renzojuli-temperatura-eventos")
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load())

    # 3) JSON -> columnas, solo lecturas válidas de mi sensor
    lecturas = (crudo
        .select("offset", F.from_json(F.col("value").cast("string"), esquema).alias("e"))
        .select("offset", "e.*")
        .filter(F.col("sensorId") == "esp32-renzojuli")
        .filter(F.col("temperatura").isNotNull())
        .cache())

    print("Lecturas leídas de Kafka:", lecturas.count())

    # 4) Guardar en Parquet y volver a leer para contar
    RUTA_HIST = "/home/jovyan/work/artifacts/renzojuli_examen/historial"
    lecturas.write.mode("overwrite").parquet(RUTA_HIST)

    historial = spark.read.parquet(RUTA_HIST)
    print("Lecturas en el Parquet:", historial.count())
    historial.orderBy("timestamp").show(5)
    ```

    | Bloque | Qué hace |
    |---|---|
    | `esquema` | Qué campos trae el JSON y de qué tipo |
    | `spark.read` + `earliest`/`latest` | Lee desde el primer hasta el último mensaje que hay **ahora** |
    | `from_json(value.cast("string"))` | Kafka guarda bytes en `value`: bytes → texto → columnas |
    | `offset` | Se guarda para desempatar el orden si dos lecturas tienen el mismo segundo |
    | `.cache()` | "Congela" la foto del topic: Kafka sigue recibiendo y así los conteos no cambian |

    **Esperado:** los **dos conteos iguales** (por ejemplo, 600 y 600).

    **Cómo recordarlo:** esquema → leer → convertir → guardar → contar.

!!! warning "Si sale 0 lecturas"
    Corre `print(crudo.count())`. Si da 0, **Kafka está vacío**: revisa el puente (¿`forwarded`?) y Wokwi (¿`Publicado:`?). Si da más de 0, el problema está en el filtro: revisa el `sensorId` y el JSON.

---

## Paso 6 · Dataset supervisado con `lead` y división 80/20

**Objetivo:** `label` = temperatura **siguiente**, en orden cronológico; 80 % más antiguo para train y 20 % más reciente para test, **por posición y no al azar**.

**Dónde mirar:** S10, 3.3.1 y 3.3.2.

**Qué adaptar:** `"CE"` → `"temperatura"`, `"DateTime"` → `"timestamp"` (+ `"offset"`), `df_gold` → `historial`.

??? success "Respuesta"
    **Celda A: `lead`**
    ```python
    orden = Window.orderBy("timestamp", "offset")

    dataset = (historial
        .withColumn("label", F.lead("temperatura", 1).over(orden))
        .select("timestamp", "offset", "temperatura", "label")
        .na.drop())

    print("Filas del historial:", historial.count())
    print("Filas del dataset supervisado:", dataset.count())
    dataset.orderBy("timestamp").show(5)
    ```

    **Celda B: división cronológica**
    ```python
    numerado = dataset.withColumn("numeroFila", F.row_number().over(orden))
    total_filas = numerado.count()
    corte = int(total_filas * 0.80)

    train = numerado.filter(F.col("numeroFila") <= corte).drop("numeroFila")
    test  = numerado.filter(F.col("numeroFila") > corte).drop("numeroFila")

    max_train = train.agg(F.max("timestamp")).first()[0]
    min_test  = test.agg(F.min("timestamp")).first()[0]
    if max_train >= min_test:
        raise ValueError("La division no respeta el orden cronologico.")

    print(f"Entrenamiento: {train.count()} filas")
    print(f"Prueba: {test.count()} filas")
    print("Variacion en test (desv. estandar):", test.agg(F.stddev("label")).first()[0])
    ```

    | Línea | Qué hace |
    |---|---|
    | `F.lead("temperatura", 1)` | En cada fila trae la temperatura de **la siguiente**: eso es lo que se predice |
    | `.na.drop()` | La última fila no tiene siguiente: se descarta (el dataset queda con **una fila menos**) |
    | `row_number()` + `corte` | Numera en orden de tiempo y corta en el 80 % |
    | `if max_train >= min_test` | Comprueba que ninguna fila de test sea anterior a train |

!!! danger "Si `Variacion en test` sale 0.0"
    No moviste el slider en el último 20 % del tiempo. El baseline acierta siempre, R² sale `NaN` y la comparación no demuestra nada. Mueve el slider unos minutos más y repite desde el Paso 5.

---

## Paso 7 · Baseline, LinearRegression y guardar

**Objetivo:** medir **primero** la persistencia, entrenar LinearRegression, comparar el RMSE y guardar el modelo.

**Dónde mirar:** S10, 3.4.1, 3.4.2, 3.5.1 y 3.6.1.

**Qué adaptar:** baseline `F.col("CE")` → `F.col("temperatura")`; `VARIABLES_8` → `["temperatura"]`.

??? success "Respuesta"
    **Celda A: baseline de persistencia**
    ```python
    from pyspark.ml.evaluation import RegressionEvaluator

    evaluador_rmse = RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName="rmse")
    evaluador_mae  = RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName="mae")
    evaluador_r2   = RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName="r2")

    def evaluar(predicciones, nombre):
        resultado = {
            "Modelo": nombre,
            "RMSE": evaluador_rmse.evaluate(predicciones),
            "MAE":  evaluador_mae.evaluate(predicciones),
            "R2":   evaluador_r2.evaluate(predicciones),
        }
        print(f"{nombre}: RMSE={resultado['RMSE']:.4f}  MAE={resultado['MAE']:.4f}  R2={resultado['R2']:.4f}")
        return resultado

    test_persistencia = test.withColumn("prediction", F.col("temperatura"))
    resultado_persistencia = evaluar(test_persistencia, "Persistencia")
    ```

    **Celda B: LinearRegression como Pipeline y comparación**
    ```python
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.regression import LinearRegression
    import pandas as pd

    pipeline = Pipeline(stages=[
        VectorAssembler(inputCols=["temperatura"], outputCol="features"),
        LinearRegression(featuresCol="features", labelCol="label"),
    ])
    modelo = pipeline.fit(train)

    predicciones_lr = modelo.transform(test)
    resultado_lr = evaluar(predicciones_lr, "LinearRegression")

    comparacion = pd.DataFrame([resultado_persistencia, resultado_lr])
    comparacion["MejoraRMSE_%"] = 100 * (resultado_persistencia["RMSE"] - comparacion["RMSE"]) / resultado_persistencia["RMSE"]
    comparacion
    ```

    **Celda C: guardar y recargar**
    ```python
    from pyspark.ml import PipelineModel

    RUTA_MODELO = "/home/jovyan/work/artifacts/renzojuli_examen/modelo_lr"
    modelo.write().overwrite().save(RUTA_MODELO)

    modelo_cargado = PipelineModel.load(RUTA_MODELO)
    modelo_cargado.transform(test).select("temperatura", "label", "prediction").show(5)
    print("Modelo guardado y recargado en:", RUTA_MODELO)
    ```

    | Parte | Qué hace |
    |---|---|
    | `withColumn("prediction", F.col("temperatura"))` | **Todo** el baseline: predice el valor actual, no entrena nada |
    | `VectorAssembler(["temperatura"])` | Spark ML exige un vector `features`, aunque sea una sola columna |
    | `pipeline.fit(train)` | Entrena solo con train; se evalúa sobre test, que nunca vio |
    | `MejoraRMSE_%` | Positivo = gana el modelo. Negativo = gana el baseline |
    | Guardar el **Pipeline** | El modelo guardado trae el `VectorAssembler` adentro y funciona directo en P3 |

    **Cómo recordarlo:** baseline primero → Pipeline → comparar → guardar.

### Resultado de mi práctica

| Modelo | RMSE | MAE | R² | Mejora RMSE |
|---|---|---|---|---|
| Persistencia | 2.2878 | 0.3870 | 0.8043 | 0.00 % |
| LinearRegression | 2.6162 | 1.1340 | 0.7440 | −14.36 % |

!!! quote "Cómo defenderlo"
    "El modelo **no supera** al baseline de persistencia. Con un sensor que cambia a saltos, el valor actual ya es la mejor predicción: la persistencia solo falla justo en los saltos (MAE bajo). LinearRegression aprendió un coeficiente de 0.62 que jala la predicción hacia el promedio, así que se equivoca un poco en todas las lecturas. Lo reporto tal cual, como en el caso M4 de S10: se califica que la comparación sea correcta y honesta, no que gane el modelo."
