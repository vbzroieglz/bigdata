# P4 · Pushgateway, Prometheus y Grafana (5 ptos)

**Guía:** S11, pasos 3.4 (Pushgateway y Prometheus), 3.8–3.9 (publicar y confirmar) y 3.11 (tablero).

| Ítem | Puntos |
|---|---|
| Publicar en el Pushgateway | 2 |
| Prometheus las ve | 1 |
| Panel de Grafana en vivo | 1 |
| Cambio en vivo desde Wokwi | 1 |

!!! info "En mi proyecto ya está todo configurado"
    `compose.yml` ya trae el servicio `pushgateway`, y `obs/prometheus/prometheus.yml` ya lo scrapea con `honor_labels: true`. No hay que tocar nada: solo publicar.

---

## Paso 9 · Publicar en cada micro-lote

**Objetivo:** en **cada micro-lote**, enviar la temperatura real y la predicción con **mi job** y **mis dos métricas**.

**Dónde mirar:** S11, 3.8 (`publicar_prediccion_en_vivo`).

**Qué adaptar:** job `lambda26_ml_streaming` → `lambda26_renzojuli_ml`; métricas `lambda26_ml_ce_real` / `lambda26_ml_prediccion_siguiente` → las mías; `estacionId`/`CE` → `sensorId`/`temperatura`.

??? success "Respuesta"
    **Celda A: detener la consulta del Paso 8**
    ```python
    consulta.stop()
    ```

    **Celda B: la función que publica**
    ```python
    import urllib.request

    PUSHGATEWAY_BASE = "http://pushgateway:9091/metrics/job/lambda26_renzojuli_ml/instance"

    def publicar_prediccion_en_vivo(sensor_id, temp_real, prediccion):
        cuerpo = (
            "# TYPE lambda26_ml_temperatura_real gauge\n"
            f"lambda26_ml_temperatura_real {temp_real}\n"
            "# TYPE lambda26_ml_temperatura_prediccion_siguiente gauge\n"
            f"lambda26_ml_temperatura_prediccion_siguiente {prediccion}\n"
        )
        peticion = urllib.request.Request(f"{PUSHGATEWAY_BASE}/{sensor_id}",
                                          data=cuerpo.encode("utf-8"), method="PUT")
        urllib.request.urlopen(peticion).close()
    ```

    **Celda C: el mismo `foreachBatch` del Paso 8, ahora publicando (⬅️)**
    ```python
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

        for fila in df_microlote.select("sensorId", "temperatura", "prediction").collect():        # ⬅️
            publicar_prediccion_en_vivo(fila["sensorId"], fila["temperatura"], fila["prediction"])  # ⬅️

        print(f"Micro-lote {id_lote}: {filas} predicciones guardadas y publicadas")

    consulta = (predicciones_stream.writeStream
        .foreachBatch(guardar_predicciones_microlote)
        .option("checkpointLocation", CHECKPOINT)
        .start())
    ```

    | Parte | Qué hace |
    |---|---|
    | `.../job/lambda26_renzojuli_ml/instance/esp32-renzojuli` | La "dirección" de mis métricas: **job** = mi nombre, **instance** = mi sensor |
    | `# TYPE ... gauge` | Un valor que sube y baja, como un termómetro |
    | `nombre valor` | Formato de Prometheus: nombre, espacio, valor |
    | `method="PUT"` | **Reemplaza** el valor anterior del grupo por el nuevo |
    | `.collect()` | Trae las pocas filas del micro-lote a Python para enviarlas por HTTP |

    **Cómo recordarlo:** stop → función (job + 2 métricas + PUT) → agregar el `for` → start.

!!! note "Por qué Pushgateway (y por qué es un atajo)"
    Prometheus funciona por **pull**: va a buscar las métricas a un servicio vivo. Un notebook no expone un endpoint, así que **empuja** las métricas a un intermediario (el Pushgateway) y Prometheus las scrapea de ahí. Para un job batch es lo correcto. Para uno continuo como este es un **atajo pragmático**: si el stream muere, el Pushgateway sigue mostrando el último valor como si fuera reciente (S11, 2.3).

---

## Paso 10 · Comprobar que Prometheus las ve

Espera unos **20 s**, porque Prometheus scrapea cada 15 s.

??? success "Respuesta"
    ```python
    import json

    for nombre in ["lambda26_ml_temperatura_real", "lambda26_ml_temperatura_prediccion_siguiente"]:
        url = f"http://prometheus:9090/api/v1/query?query={nombre}"
        resultado = json.load(urllib.request.urlopen(url))["data"]["result"]
        print(nombre, "→", resultado[0]["value"][1] if resultado else "SIN DATOS")
    ```

    **Esperado:**
    ```
    lambda26_ml_temperatura_real → 21
    lambda26_ml_temperatura_prediccion_siguiente → 21.054...
    ```

    También en el navegador:

    - http://localhost:49091 → grupo `job="lambda26_renzojuli_ml"`, `instance="esp32-renzojuli"`.
    - http://localhost:49090 → escribir la métrica → **Execute**.

---

## Paso 11 · Panel de Grafana en vivo

??? success "Respuesta"
    1. http://localhost:43000 → `admin` / `admin` (si pide cambiar la clave, **Skip**).
    2. **Dashboards → New → New dashboard → + Add visualization → Prometheus**.
    3. Consulta **A** en modo **Code**: `lambda26_ml_temperatura_real`.
    4. **+ Add query** → consulta **B**: `lambda26_ml_temperatura_prediccion_siguiente`.
    5. Visualización **Time series**.
    6. Arriba a la derecha: **Last 5 minutes** y refresh **5s**.
    7. Title: `Tablero: temperatura (renzojuli)`.
    8. (Opcional) en cada consulta, **Options → Legend → Custom**: `Temperatura real` / `Predicción siguiente`.
    9. **Save dashboard**.

**Cambio en vivo (lo que hace el docente):** mueve el slider del DHT22. En 15–20 s cambia el monitor serie, aparece un mensaje nuevo en Kafka UI y **las dos líneas del panel se mueven**.

### Cómo leer el panel de mi práctica

- **Línea verde (real):** bajó de 35.4 a 25 cuando moví el slider.
- **Línea amarilla (predicción):** sigue a la real, pero queda **por debajo cuando hace calor**, porque el coeficiente 0.62 jala hacia el promedio. **El gráfico confirma la tabla de P2.**

!!! warning "Error frecuente: «No data» en Grafana"
    Revisa la cadena **de atrás hacia adelante**: Pushgateway (¿está el grupo?) → Prometheus (¿la consulta devuelve valor?) → Jupyter (`print(consulta.isActive)`). Si el stream se detuvo, vuelve a arrancarlo.

!!! warning "Error frecuente: el panel queda plano"
    Si el stream o Wokwi se detienen, el Pushgateway repite el último valor y la línea queda plana. No es "en vivo": hay que revisar la cadena.

---

## Cierre (solo al terminar la revisión)

```python
consulta.stop()
urllib.request.urlopen(urllib.request.Request(
    "http://pushgateway:9091/metrics/job/lambda26_renzojuli_ml/instance/esp32-renzojuli",
    method="DELETE")).close()
print("Consulta detenida y grupo borrado del Pushgateway")
```

El `DELETE` evita que Grafana siga mostrando un valor congelado.
