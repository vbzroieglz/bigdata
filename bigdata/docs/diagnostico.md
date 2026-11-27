# Diagnóstico y defensa

## 1. La regla de oro: revisa la cadena tramo por tramo

Si algo no aparece al final, el corte está antes. Revisa en orden y detente en el primer tramo que falle.

```mermaid
flowchart LR
    A[Wokwi<br/>¿Publicado:?] --> B[Puente<br/>¿forwarded?]
    B --> C[Kafka UI<br/>¿Message Count sube?]
    C --> D[Spark<br/>¿consulta.isActive?]
    D --> E[Pushgateway<br/>¿está el grupo?]
    E --> F[Prometheus<br/>¿la consulta da valor?]
    F --> G[Grafana]
```

| Tramo | Cómo se comprueba |
|---|---|
| Wokwi | Monitor serie con `Publicado: {...}` cada segundo; el cronómetro avanza |
| Puente | Terminal con `"status": "forwarded"` y el `offset` subiendo |
| Kafka | Kafka UI → topic → Message Count sube; Messages → Key `esp32-renzojuli` |
| Spark | `print(consulta.isActive)` → `True` |
| Pushgateway | http://localhost:49091 → grupo `lambda26_renzojuli_ml` |
| Prometheus | http://localhost:49090 → la métrica devuelve valor |

## 2. Errores que me pasaron en la práctica (y los de una máquina nueva)

| Síntoma | Causa | Arreglo |
|---|---|---|
| `error during connect` al usar `docker` | Docker Desktop apagado o arrancando | Abrirlo y esperar **Engine running** |
| `docker compose up` tarda muchísimo | Primera descarga y construcción de imágenes | Normal en máquina limpia: lanzarlo en el minuto 0 |
| `no configuration file provided` | CMD no está en la carpeta del proyecto | Abrir CMD desde la barra de direcciones de esa carpeta |
| `port is already allocated` | Otro programa usa ese puerto | Cerrarlo o avisar al docente |
| Jupyter pide token | Es normal | `criptoanalytics` |
| `Dockerfile.txt` / Docker no encuentra el Dockerfile | El Bloc de notas agregó `.txt` | Guardar como **Todos los archivos (\*.\*)** |
| Error de YAML al levantar el puente (Opción B) | Sangría mal en `compose.yml` | 2 espacios antes de `bridge-temperatura:`, sin tabulaciones |
| El monitor serie de Wokwi no aparece | `diagram.json` con `TX0`/`RX0` | Cambiar a `TX`/`RX` y reiniciar la simulación |
| El código de Wokwi sale como `#incluir` | Chrome está traduciendo la página | Ícono de traducir → No traducir nunca este sitio |
| Dejan de llegar lecturas | Wokwi se pausó (pestaña oculta o la PC se suspendió) | Ventana aparte y visible; ▶ Start Simulation |
| El puente no muestra `forwarded` | Topic MQTT distinto en el sketch y en el puente, o el puente se detuvo | Comparar letra por letra; reiniciar el puente |
| `Failed to find data source: kafka` o error al leer Kafka | Conector `_2.13:4.2.0` de la guía | `_2.12:3.5.0` + **Restart Kernel** |
| Corregí el conector y sigue igual | `getOrCreate()` devolvió el Spark viejo (la celda dice `[5]`, no `[1]`) | Restart Kernel |
| `Lecturas leídas de Kafka: 0` | El topic está vacío | `crudo.count()`; revisar el puente y Wokwi |
| `Variacion en test: 0.0` y R² `NaN` | No moví el slider: la serie es plana | Mover el slider unos minutos y repetir P2 |
| "324 minutos" de historial | Hueco de horas entre dos sesiones de Wokwi | Empezar limpio (borrar el topic y los artifacts) |
| Grafana dice «No data» | El stream se detuvo o se corrió el Cierre | Revisar la cadena hacia atrás y arrancar la consulta |
| Wokwi al 32–43 % de velocidad | PC cargada | Cerrar programas; juntar historial más tiempo |

## 3. Preguntas de defensa

??? question "¿Por qué `lead` y no `lag`?"
    El label es la temperatura **siguiente** (`t+1`). `lead` trae la fila de adelante; `lag` traería la anterior.

??? question "¿Por qué no `randomSplit`?"
    Mezclaría el tiempo: el modelo entrenaría con lecturas posteriores a las de prueba. Es una fuga de información y el error saldría artificialmente bajo.

??? question "¿Por qué tu modelo no le gana al baseline?"
    Con un sensor que cambia a saltos, el valor actual ya es la mejor predicción. La persistencia solo falla en los saltos; LinearRegression (coeficiente 0.62) jala hacia el promedio y se equivoca un poco siempre. Se reporta honestamente, como el caso M4 de S10.

??? question "¿Por qué `sensorId` como llave de Kafka?"
    Todos los mensajes con la misma llave van a la misma partición, así Kafka conserva el **orden** de las lecturas del sensor.

??? question "¿Para qué sirve el puente?"
    El ESP32 habla MQTT, no Kafka, y no puede llegar a mi PC. Los dos se conectan hacia afuera al broker público; el puente reenvía de MQTT a Kafka **sin validar ni transformar**.

??? question "¿Por qué el streaming no necesita ventanas ni estado?"
    El modelo predice `t+1` a partir de la lectura actual. Cada lectura trae todo lo que necesita.

??? question "¿Por qué guardar el Pipeline completo?"
    Incluye el `VectorAssembler`. Así `transform()` funciona directo sobre eventos nuevos que todavía no tienen la columna `features`.

??? question "¿Por qué Pushgateway y no que Prometheus lea el notebook?"
    Prometheus funciona por pull y el notebook no expone un endpoint `/metrics`. El job empuja al Pushgateway y Prometheus lo scrapea. Para un job continuo es un atajo: si el stream muere, el último valor queda congelado.

??? question "¿Por qué el panel cambia cada ~15 s y no cada segundo?"
    Prometheus scrapea el Pushgateway cada 15 s (`scrape_interval`).

## 4. Chuleta de una página

| Pregunta | Qué haces | Qué se ve |
|---|---|---|
| **P1** | Topic → puente (2 cambios) → sketch (2 nombres, 1 número, borrar, 2 pines) | `Publicado:` · `forwarded` · Key en Kafka UI |
| **P2** | Esquema → `read` earliest/latest → Parquet → `lead` → 80/20 → baseline → Pipeline LR → guardar | Conteo · Train/Test · tabla RMSE |
| **P3** | `readStream` latest → `transform` → `foreachBatch` → append | Una predicción por lectura |
| **P4** | stop → función PUT (job + 2 métricas) → `for` en el foreachBatch → start → Prometheus → Grafana | Dos líneas que se mueven con el slider |

**Las 3 lecciones:**

1. Mueve el slider **mientras** se junta el historial.
2. Si algo no llega, revisa la cadena **tramo por tramo**.
3. Wokwi **visible** y PC **liviana**.
