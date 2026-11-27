# P1 · Ingesta: Wokwi, MQTT y Kafka (5 ptos)

**Guías:** S07, pasos 3.3 (topic), 3.7 (puente MQTT → Kafka) y 3.8 (ESP32 en Wokwi).

| Ítem | Puntos |
|---|---|
| Circuito y sketch en Wokwi | 2 |
| Puente en Python y topic de Kafka | 3 |

## Conceptos en 1 minuto

| Pieza | Analogía | En mi examen |
|---|---|---|
| **Contenedor de Docker** | Una cajita con un programa ya instalado | `criptobd-kafka`, `criptobd-pyspark-jupyter`... |
| **Kafka** | Una bodega que guarda mensajes en orden | El servidor `kafka:9092` |
| **Topic** | Un estante con nombre dentro de la bodega | `renzojuli-temperatura-eventos` |
| **Partición** | Un carril dentro del estante; en un carril, el orden se respeta | 1 partición (un solo sensor) |
| **Offset** | El número de posición de cada mensaje: 0, 1, 2... | Lo muestran el puente y Kafka UI |
| **Key (llave)** | La etiqueta que decide a qué carril va el mensaje | `esp32-renzojuli` |
| **MQTT** | Un "cartero" liviano que hablan los microcontroladores | `test.mosquitto.org` |
| **Puente** | Recoge las cartas del buzón MQTT y las deja en Kafka | `bridge.py` |

**Por qué hace falta un puente:** el ESP32 de Wokwi corre en internet y habla **MQTT**. Mi Kafka está encerrado en mi PC y habla otro protocolo. Por eso los dos se conectan **hacia afuera**, al mismo broker público, y el puente lleva los mensajes de ahí a Kafka.

---

## Paso 1 · Crear el topic

**Objetivo:** crear `renzojuli-temperatura-eventos` con 1 partición.

**Dónde mirar:** S07, 3.3.

**Qué adaptar:** el contenedor (en mi proyecto es `criptobd-kafka`), el nombre del topic y las particiones.

??? success "Respuesta"
    En CMD, en **una sola línea**:
    ```bash
    docker exec -it criptobd-kafka /opt/kafka/bin/kafka-topics.sh --create --topic renzojuli-temperatura-eventos --bootstrap-server kafka:9092 --partitions 1 --replication-factor 1
    ```

    | Bloque | Qué es |
    |---|---|
    | `docker exec -it criptobd-kafka` | Entra al contenedor de Kafka. Todos mis contenedores empiezan con `criptobd-` |
    | `kafka-topics.sh --create` | La herramienta para crear topics |
    | `--topic renzojuli-temperatura-eventos` | **tunombre + variable + eventos** |
    | `--bootstrap-server kafka:9092` | Dentro de Docker, Kafka siempre es `kafka:9092` |
    | `--partitions 1` | Un solo sensor, así que un solo carril y las lecturas quedan en orden |

    **Esperado:** `Created topic renzojuli-temperatura-eventos.`
    **Verifica:** Kafka UI → Topics: aparece con 1 partición y 0 mensajes.

---

## Paso 2 · El puente MQTT → Kafka

Hay **dos formas** de correrlo. En una máquina limpia, la **Opción A** es la más fácil: no hay que editar el `compose.yml` ni crear archivos en Windows.

| | Opción A · dentro de Jupyter (recomendada) | Opción B · servicio de Docker |
|---|---|---|
| Dónde corre | Una terminal de JupyterLab | Un contenedor nuevo `criptobd-bridge-temperatura` |
| Qué editas | Un archivo `bridge.py` en Jupyter | `compose.yml` + 3 archivos nuevos con el Bloc de notas |
| Ventaja | Rápido, sin tocar Docker | Sigue vivo aunque cierres Jupyter |
| Riesgo | Si cierras esa terminal, el puente muere | Sangría del YAML y extensión `.txt` del Bloc de notas |

### Opción A · dentro de Jupyter

**Objetivo:** escuchar el topic MQTT y reenviar cada mensaje a Kafka, con `sensorId` como llave.

**Dónde mirar:** S07, 3.7 (`bridge_mqtt_kafka.py`).

**Qué adaptar:** `MQTT_TOPIC`, `KAFKA_TOPIC_ATMOS` y **dónde se corre**. Mi proyecto no tiene `uso-atmos`, así que lo corro dentro de Jupyter, que ya trae Python y la librería de Kafka.

??? success "Respuesta"
    **A) Crear el archivo.** En Jupyter, carpeta `work` → **File → New → Python File** → renombrar a `bridge.py`. Pegar el código de S07 3.7 y cambiar **solo 2 líneas** (⬅️):

    ```python
    import json
    import os
    import uuid

    import paho.mqtt.client as mqtt
    from kafka import KafkaProducer

    MQTT_HOST = os.getenv("MQTT_HOST", "test.mosquitto.org")
    MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
    MQTT_USERNAME = os.getenv("MQTT_USERNAME", "")
    MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")
    MQTT_TOPIC = os.getenv("MQTT_TOPIC", "lambda26/renzojuli/temperatura/lecturas")          # ⬅️ CAMBIO 1

    KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    KAFKA_TOPIC_ATMOS = os.getenv("KAFKA_TOPIC_ATMOS", "renzojuli-temperatura-eventos")     # ⬅️ CAMBIO 2

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: value,
    )


    def on_connect(client, userdata, flags, reason_code, properties=None):
        print(json.dumps({
            "service": "uso-atmos",
            "component": "bridge",
            "mqttHost": MQTT_HOST,
            "mqttTopic": MQTT_TOPIC,
            "status": "connected" if reason_code == 0 else f"connect_failed:{reason_code}",
        }))
        client.subscribe(MQTT_TOPIC)


    def on_message(client, userdata, msg):
        raw = msg.payload
        try:
            event = json.loads(raw.decode("utf-8"))
            sensor_id = event.get("sensorId") or "desconocido"
        except json.JSONDecodeError:
            sensor_id = "desconocido"

        metadata = producer.send(KAFKA_TOPIC_ATMOS, key=sensor_id, value=raw).get(timeout=10)

        print(json.dumps({
            "service": "uso-atmos",
            "component": "bridge",
            "mqttTopic": msg.topic,
            "kafkaTopic": metadata.topic,
            "partition": metadata.partition,
            "offset": metadata.offset,
            "sensorId": sensor_id,
            "status": "forwarded",
        }))


    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"uso-atmos-bridge-{uuid.uuid4().hex[:8]}")
    if MQTT_USERNAME and MQTT_PASSWORD:
        client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
    client.on_connect = on_connect
    client.on_message = on_message

    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_forever()
    ```

    **B) Correrlo.** **File → New → Terminal**, y una línea a la vez:
    ```bash
    pip install paho-mqtt
    cd work
    python bridge.py
    ```

    | Línea | Por qué |
    |---|---|
    | `pip install paho-mqtt` | Jupyter no trae la librería MQTT (Kafka sí) |
    | `cd work` | Ahí está `bridge.py` |
    | `python bridge.py` | Arranca el puente. **No cierres esa terminal** |

    **Esperado:** `"status": "connected"`.

    **Cómo recordarlo:** 2 cambios en el código y 3 comandos. `kafka:9092` **no se cambia**.

!!! note "Por qué el puente no valida nada"
    Su único trabajo es transportar: reenvía el mensaje tal cual llegó (`raw`). La validación de esquema y rango se hace en un solo lugar, en Spark.

### Opción B · como servicio de Docker (la que practiqué primero)

??? success "Respuesta"
    **1) Crear la carpeta y 3 archivos.** En la raíz del proyecto (al lado de `bridge\`), crea la carpeta **`bridge-temperatura`**. Adentro, con el **Bloc de notas**:

    !!! warning "Trampa del Bloc de notas"
        Al guardar, en **Tipo** elige **Todos los archivos (\*.\*)** y en **Codificación**, **UTF-8**. Si no, se guarda como `Dockerfile.txt` y Docker no lo encuentra.

    **`bridge-temperatura\Dockerfile`**
    ```dockerfile
    FROM python:3.11-slim
    ENV PYTHONUNBUFFERED=1
    WORKDIR /app
    COPY requirements.txt .
    RUN pip install --no-cache-dir -r requirements.txt
    COPY bridge_mqtt_kafka.py .
    CMD ["python", "-u", "bridge_mqtt_kafka.py"]
    ```

    **`bridge-temperatura\requirements.txt`**
    ```text
    kafka-python==2.0.2
    paho-mqtt==2.1.0
    ```

    **`bridge-temperatura\bridge_mqtt_kafka.py`**: el mismo código de la Opción A (S07 3.7 con los 2 cambios).

    **2) Agregar el servicio al `compose.yml`.** Ábrelo con el Bloc de notas y pega este bloque **justo encima** de la línea `  bridge-binance:`:
    ```yaml
      bridge-temperatura:
        build: ./bridge-temperatura
        container_name: criptobd-bridge-temperatura
        restart: unless-stopped
        environment:
          KAFKA_BOOTSTRAP_SERVERS: "kafka:9092"
          KAFKA_TOPIC_ATMOS: "renzojuli-temperatura-eventos"
          MQTT_TOPIC: "lambda26/renzojuli/temperatura/lecturas"
        depends_on:
          kafka:
            condition: service_healthy

    ```

    !!! warning "La sangría importa"
        `bridge-temperatura:` empieza con **2 espacios**, igual que `bridge-binance:`. Usa espacios, no tabulaciones.

    | Línea | Qué hace |
    |---|---|
    | `build: ./bridge-temperatura` | Arma la cajita con el Dockerfile de esa carpeta |
    | `environment:` | Configura el puente desde afuera (sobrescribe los `os.getenv` del código) |
    | `depends_on ... service_healthy` | No arranca hasta que Kafka esté sano |

    **3) Encender y mirar los logs** (en CMD, en la carpeta del proyecto):
    ```bash
    docker compose up -d --build bridge-temperatura
    docker logs -f criptobd-bridge-temperatura
    ```
    `--build` construye la cajita nueva. `logs -f` se queda mostrando en vivo; con **Ctrl + C** sales y el puente **sigue corriendo**.

    **Esperado:** `"status": "connected"` y, cuando Wokwi publique, `"status": "forwarded"`.

    Para ver solo las últimas líneas: `docker logs --tail 5 criptobd-bridge-temperatura`.

---

## Paso 3 · El sketch en Wokwi

**Objetivo:** el ESP32 publica **solo temperatura**, **1 vez por segundo**, con el contrato del examen.

**Dónde mirar:** S07, 3.8 (`sketch.ino` y `diagram.json`).

**Qué adaptar:** "2 nombres, 1 número, borrar lo que sobra, arreglar 2 pines".

| # | Qué | De → A |
|---|---|---|
| 1 | `MQTT_TOPIC` | `lambda26/atmos/equipo01/lecturas` → `lambda26/renzojuli/temperatura/lecturas` |
| 2 | `SENSOR_ID` | `esp32-wokwi-equipo01` → `esp32-renzojuli` |
| 3 | `INTERVALO_MS` | `5000` → `1000` |
| 4 | Borrar | potenciómetro, humedad y presión (código **y** diagrama) |
| 5 | Pines del monitor serie | `TX0`/`RX0` → `TX`/`RX` |

??? success "Respuesta: `sketch.ino`"
    ```cpp
    #include <WiFi.h>
    #include <PubSubClient.h>
    #include <DHT.h>
    #include <ArduinoJson.h>
    #include <time.h>

    const char *WIFI_SSID = "Wokwi-GUEST";
    const char *WIFI_PASSWORD = "";

    const char *MQTT_HOST = "test.mosquitto.org";
    const int MQTT_PORT = 1883;

    const char *MQTT_TOPIC = "lambda26/renzojuli/temperatura/lecturas";   // ⬅️ CAMBIO 1
    const char *SENSOR_ID = "esp32-renzojuli";                            // ⬅️ CAMBIO 2

    #define DHT_PIN 4
    #define DHT_TYPE DHT22

    DHT dht(DHT_PIN, DHT_TYPE);

    // ⬅️ CAMBIO 3: se BORRA lo del potenciómetro (PRESSURE_PIN y leerPresion)

    WiFiClient wifiClient;
    PubSubClient mqttClient(wifiClient);

    unsigned long ultimaLectura = 0;
    const unsigned long INTERVALO_MS = 1000;   // ⬅️ CAMBIO 4: era 5000

    void conectarWifi() {
      Serial.printf("Conectando a WiFi %s...\n", WIFI_SSID);
      WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
      while (WiFi.status() != WL_CONNECTED) {
        delay(500);
        Serial.print(".");
      }
      Serial.println();
      Serial.print("WiFi conectado, IP: ");
      Serial.println(WiFi.localIP());
    }

    void sincronizarReloj() {
      configTime(0, 0, "pool.ntp.org", "time.nist.gov");
      Serial.print("Sincronizando reloj por NTP");
      time_t ahora = time(nullptr);
      while (ahora < 1700000000) {
        delay(500);
        Serial.print(".");
        ahora = time(nullptr);
      }
      Serial.println(" listo");
    }

    void conectarMQTT() {
      while (!mqttClient.connected()) {
        Serial.printf("Conectando a MQTT %s:%d...\n", MQTT_HOST, MQTT_PORT);
        if (mqttClient.connect(SENSOR_ID)) {
          Serial.println("MQTT conectado");
        } else {
          Serial.printf("Fallo MQTT, rc=%d. Reintentando en 2s\n", mqttClient.state());
          delay(2000);
        }
      }
    }

    void setup() {
      Serial.begin(115200);
      dht.begin();
      conectarWifi();
      sincronizarReloj();
      mqttClient.setServer(MQTT_HOST, MQTT_PORT);
      conectarMQTT();
    }

    void loop() {
      if (!mqttClient.connected()) {
        conectarMQTT();
      }
      mqttClient.loop();

      unsigned long ahora = millis();
      if (ahora - ultimaLectura >= INTERVALO_MS) {
        ultimaLectura = ahora;

        float temperatura = dht.readTemperature();
        // ⬅️ CAMBIO 5: se BORRAN humedad y presion

        if (isnan(temperatura)) {                 // ⬅️ CAMBIO 6: solo temperatura
          Serial.println("Lectura invalida del DHT22, se omite esta ronda");
          return;
        }

        StaticJsonDocument<256> doc;
        doc["tipoEvento"] = "sensor.lectura";
        doc["sensorId"] = SENSOR_ID;
        doc["temperatura"] = temperatura;
        // ⬅️ CAMBIO 7: se BORRAN doc["humedad"] y doc["presion"]
        doc["origen"] = "wokwi";
        doc["timestamp"] = (unsigned long long)time(nullptr) * 1000ULL;

        char payload[256];
        serializeJson(doc, payload);

        if (mqttClient.publish(MQTT_TOPIC, payload)) {
          Serial.print("Publicado: ");
          Serial.println(payload);
        } else {
          Serial.println("Fallo al publicar en MQTT");
        }
      }
    }
    ```

??? success "Respuesta: `diagram.json`"
    ```json
    {
      "version": 1,
      "author": "renzojuli",
      "editor": "wokwi",
      "parts": [
        { "type": "board-esp32-devkit-c-v4", "id": "esp", "top": 0, "left": 0, "attrs": {} },
        { "type": "wokwi-dht22", "id": "dht1", "top": -110, "left": 180, "attrs": {} }
      ],
      "connections": [
        [ "esp:TX", "$serialMonitor:RX", "", [] ],
        [ "esp:RX", "$serialMonitor:TX", "", [] ],
        [ "dht1:VCC", "esp:3V3", "red", [] ],
        [ "dht1:GND", "esp:GND.1", "black", [] ],
        [ "dht1:SDA", "esp:4", "green", [] ]
      ]
    }
    ```

**Library Manager:** agregar una por una **PubSubClient** (Nick O'Leary), **DHT sensor library** y **ArduinoJson**. Revisa que aparezcan en *Installed Libraries*.

**Esperado en el monitor serie:**
```
WiFi conectado, IP: 10.10.0.2
Sincronizando reloj por NTP....... listo
MQTT conectado
Publicado: {"tipoEvento":"sensor.lectura","sensorId":"esp32-renzojuli","temperatura":21.3,"origen":"wokwi","timestamp":1795752246207}
```

**Si el monitor serie se queda trabado, ahí está el problema:**

| Se queda en... | Significa | Qué hacer |
|---|---|---|
| No aparece el monitor serie | `diagram.json` con `TX0`/`RX0` | Cambiar a `TX`/`RX`, ⏹ y ▶ |
| `Conectando a WiFi Wokwi-GUEST.....` sin fin | Red de Wokwi | ⏹ y ▶ otra vez |
| `Sincronizando reloj por NTP.....` sin fin | No consigue la hora | Esperar un poco o reiniciar |
| `Fallo MQTT, rc=-2` repetido | No llega al broker público | Revisar internet; reiniciar |
| `Publicado: {...}` cada segundo | ✅ El ESP32 funciona | Mirar el puente |
| `fatal error: DHT.h: No such file` | Falta una librería | Library Manager → agregarla |

!!! info "La velocidad de Wokwi (⚡ 100 %, 43 %...)"
    Al lado del cronómetro, Wokwi muestra a qué velocidad simula. Si baja del 100 %, publica menos de 1 lectura por segundo: cierra programas pesados y deja correr el historial más tiempo.

!!! warning "Error frecuente: Wokwi se pausa"
    Si la pestaña no está visible, Wokwi pausa la simulación. Arrastra la pestaña fuera del navegador y deja la **ventana a un lado** mientras trabajas en Jupyter.

!!! warning "Error frecuente: Chrome traduce el código"
    Si el código aparece como `#incluir` o `const sin firmar largo`, es el traductor de Chrome. Ícono de traducir → **No traducir nunca este sitio**.

!!! tip "Empieza a mover el slider desde ya"
    Clic en el DHT22 → slider **Temperature**. Cámbialo cada 30–60 s (21 → 30 → 15 → 35 → 25...). Si la temperatura no cambia, en P2 el R² sale `NaN`.

## Verificación de P1

- [x] Terminal del puente: líneas `"status": "forwarded"` con el `offset` subiendo.
- [x] Kafka UI → topic → **Messages**: **Key** = `esp32-renzojuli`, **Value** = el JSON.
- [x] Message Count = último offset + 1 (no se perdió nada).
