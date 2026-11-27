# 0 · Preparar la máquina desde cero

El docente entrega una máquina que **solo tiene Docker instalado**: sin Git, sin Python y sin VS Code. Esta página lleva desde ese punto hasta tener todos los servicios encendidos.

!!! danger "Haz esto en los primeros 5 minutos"
    La primera vez, Docker **descarga varias imágenes** (Kafka, Grafana, Prometheus...) y **construye** la imagen de Jupyter con PySpark. En una máquina limpia puede tardar **10 a 20 minutos**. Arráncalo apenas te sientes y, mientras descarga, avanza con Wokwi (P1, Paso 3).

## Qué necesitas

| Cosa | ¿Viene en la máquina? | Para qué |
|---|---|---|
| Docker Desktop | ✅ Sí | Corre Kafka, Jupyter, Prometheus, Grafana... |
| Navegador (Chrome o Edge) | ✅ Sí, viene con Windows | Kafka UI, Jupyter, Grafana, Wokwi, GitHub |
| Internet | ✅ Debe haber | Descargar imágenes, broker MQTT público, Wokwi |
| Git, Python, VS Code | ❌ No hacen falta | Todo se hace con Docker, el navegador y CMD |
| Cuenta de Wokwi | Inicias sesión con Google o GitHub | Guardar el proyecto del ESP32 |

---

## Paso 0.1 · Comprobar que Docker funciona

1. Abre **Docker Desktop** desde el menú Inicio y espera a que abajo a la izquierda diga **Engine running** (en verde).
2. Abre **CMD**: tecla Windows → escribe `cmd` → Enter.
3. Escribe:
   ```bash
   docker --version
   docker compose version
   ```

**Esperado:** dos líneas con versiones, por ejemplo `Docker version 27.x` y `Docker Compose version v2.x`.

!!! warning "Error: `error during connect` o `cannot find the file specified`"
    Docker Desktop no está encendido o todavía está arrancando. Ábrelo, espera el **Engine running** y repite.

---

## Paso 0.2 · Descargar el proyecto (sin Git)

1. Abre **https://github.com/YamilV18/BD-Criptoana-lisis** en el navegador.
2. Botón verde **`<> Code`** → **Download ZIP**.
3. En **Descargas**, clic derecho sobre el zip → **Extraer todo...** → elige una ruta corta, por ejemplo `C:\examen\`.
4. Queda una carpeta como `C:\examen\BD-Criptoana-lisis-main\`. Adentro deben estar **`compose.yml`**, `bridge\`, `notebooks\`, `obs\` y `pyspark\`.

??? info "Si la máquina sí tiene Git"
    ```bash
    cd C:\examen
    git clone https://github.com/YamilV18/BD-Criptoana-lisis.git
    ```

!!! tip "El nombre de la carpeta no importa"
    El `compose.yml` fija el nombre del proyecto (`name: criptoanalytics-proyectosello`) y los contenedores siempre se llaman `criptobd-*`, aunque la carpeta se llame `BD-Criptoana-lisis-main`.

!!! note "No hace falta crear el archivo `.env`"
    El `compose.yml` usa valores por defecto (`${VAR:-valor}`). Sin `.env`, el token de Jupyter es **`criptoanalytics`** y Grafana entra con **`admin` / `admin`**.

---

## Paso 0.3 · Abrir CMD dentro de la carpeta del proyecto

**Truco rápido:**

1. Abre la carpeta `C:\examen\BD-Criptoana-lisis-main\` en el Explorador de Windows.
2. Haz clic en la **barra de direcciones** (arriba, donde sale la ruta), borra lo que dice, escribe **`cmd`** y presiona **Enter**.
3. Se abre CMD **ya parado en esa carpeta**. Comprueba con:
   ```bash
   dir compose.yml
   ```
   Debe listar el archivo.

---

## Paso 0.4 · Encender solo lo que necesita el examen

```bash
docker compose up -d kafka kafka-ui pyspark-jupyter prometheus pushgateway grafana kafka-exporter
```

| Parte | Qué significa |
|---|---|
| `up` | Enciende los servicios |
| `-d` | En segundo plano: la terminal queda libre |
| La lista de nombres | Solo lo del examen. **No** se encienden `bridge-binance` ni `consumer-crypto` (los de Binance) |

La primera vez verás muchas líneas de `Pulling` y `Building`. Es normal: espera a que termine y vuelva a aparecer el prompt `C:\examen\...>`.

**Comprueba:**
```bash
docker compose ps
```

**Esperado:** 7 contenedores con **`Up`** (algunos con **`(healthy)`**):

```
NAME                       ...   STATUS
criptobd-grafana           ...   Up (healthy)    127.0.0.1:43000->3000/tcp
criptobd-kafka             ...   Up (healthy)    127.0.0.1:49092->9092/tcp
criptobd-kafka-exporter    ...   Up              127.0.0.1:9308->9308/tcp
criptobd-kafka-ui          ...   Up              127.0.0.1:48085->8080/tcp
criptobd-prometheus        ...   Up (healthy)    127.0.0.1:49090->9090/tcp
criptobd-pushgateway       ...   Up (healthy)    127.0.0.1:49091->9091/tcp
criptobd-pyspark-jupyter   ...   Up (healthy)    127.0.0.1:8888->8888/tcp
```

!!! warning "Si alguno dice `Restarting` o `Exited`"
    Mira por qué con `docker logs criptobd-NOMBRE` (por ejemplo `docker logs criptobd-kafka`). Lo más común: todavía está arrancando. Espera 30 s y vuelve a correr `docker compose ps`.

!!! warning "Error: `port is already allocated`"
    Otro programa usa ese puerto (por ejemplo, otro Jupyter en el 8888). Ciérralo, o avísale al docente.

---

## Paso 0.5 · Abrir las 5 ventanas de trabajo

Abre una **pestaña** por cada una y comprueba que cargan:

| Pestaña | URL | Qué debe verse |
|---|---|---|
| Kafka UI | http://localhost:48085 | Cluster `criptoanalytics`, menú Topics |
| Jupyter | http://localhost:8888 | Pide token: **`criptoanalytics`**. Luego, la carpeta **`work`** |
| Prometheus | http://localhost:49090 | Buscador de consultas. En *Status → Targets*, `pushgateway` en **UP** |
| Pushgateway | http://localhost:49091 | Página del Pushgateway (vacía al inicio) |
| Grafana | http://localhost:43000 | Login `admin` / `admin` (si pide cambiar la clave: **Skip**) |

**Wokwi** va en una **ventana aparte** (arrastra la pestaña fuera del navegador): **https://wokwi.com**, con sesión iniciada.

!!! info "`work` en Jupyter = la carpeta `notebooks` del proyecto"
    El `compose.yml` monta `./notebooks:/home/jovyan/work`: es la misma carpeta vista desde Windows y desde Jupyter. Todo lo que guardes en `work` aparece en `notebooks\`.

---

## Paso 0.6 · Ventanas acomodadas

Para no perder tiempo cambiando de ventana:

- **Izquierda:** Wokwi (siempre visible, porque si se oculta se pausa).
- **Derecha:** el navegador con Jupyter, Kafka UI y Grafana en pestañas.
- **Atrás:** CMD.

Usa **Windows + ←** y **Windows + →** para acomodarlas.

!!! tip "Desactiva el traductor de Chrome desde ya"
    En Wokwi: ícono de traducir en la barra de direcciones → ⋮ → **No traducir nunca este sitio**. Si no, el código aparece como `#incluir` y `const sin firmar largo`.

---

## Checklist antes de empezar P1

- [x] `docker compose ps` muestra los 7 servicios en `Up`.
- [x] Kafka UI, Jupyter (token `criptoanalytics`), Prometheus, Pushgateway y Grafana abren.
- [x] Wokwi abierto en su propia ventana, con sesión iniciada y el traductor desactivado.

Continúa en **[P1 · Ingesta](p1-ingesta.md)**.
