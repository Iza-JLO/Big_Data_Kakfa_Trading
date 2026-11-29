# Sistema de Trading Automatizado con Big Data

Sistema distribuido de procesamiento financiero en tiempo real que ingesta cotizaciones desde **Interactive Brokers (TWS)**, las procesa mediante **Apache Kafka** y **Apache Spark Structured Streaming**, evalúa cruces de medias móviles y ejecuta órdenes automatizadas bajo controles de riesgo exclusivamente en una cuenta **Demo (Paper Trading)**.

---

## Arquitectura del Sistema

```text
Interactive Brokers (TWS Demo)
        │
        ▼
  [Productor: main.py / simulador_ticks.py]
        │  Tópico Kafka: ticks
        ▼
  [Integrante 1: generador_velas.py (PySpark)]
        │  Tópico Kafka: velas
        ▼
  [Integrante 2: algoritmo_trading.py]
        │  Tópico Kafka: signals
        ▼
  [Integrante 3: ejecutor_ordenes.py (Docker)]
        │
        ▼
Interactive Brokers (Ejecución en Cuenta Demo)
```

---

## Prerrequisitos

1. **Docker y Docker Compose** instalados y en ejecución.
2. **Python 3.10 o 3.11** instalado en el sistema anfitrión.
3. **Java JDK 11 o 17** configurado (`JAVA_HOME`) para ejecutar **PySpark** localmente.
4. **Trader Workstation (TWS)** de Interactive Brokers instalado y con una cuenta **Paper Trading** activa (prefijo de cuenta `DU...`).

---

## Paso 1: Configurar el entorno virtual de Python (`.venv`)

Desde la raíz del repositorio (`Big_Data_Kakfa_Trading`), crea y activa el entorno virtual para ejecutar los módulos locales (Productor, Spark Streaming y Algoritmo):

* **En Windows (PowerShell):**
  ```powershell
  python -m venv .venv
  .\.venv\Scripts\Activate.ps1
  pip install --upgrade pip
  pip install -r requirements.txt
  ```

* **En Linux / macOS:**
  ```bash
  python3 -m venv .venv
  source .venv/bin/activate
  pip install --upgrade pip
  pip install -r requirements.txt
  ```

---

## Paso 2: Configurar Trader Workstation (TWS) en modo Demo

1. Inicia sesión en TWS seleccionando explícitamente **Paper Trading**.
2. Dirígete a **File → Global Configuration → API → Settings** y verifica los siguientes parámetros:
   * **Enable ActiveX and Socket Clients:** Activado.
   * **Read-Only API:** Desactivado (necesario para permitir envío de órdenes demo).
   * **Socket port:** `7497` *(puerto exclusivo para Paper Trading; nunca utilizar `7496`)*.
   * **Allow connections from localhost only:** Desactivado (permite que el contenedor Docker se conecte mediante `host.docker.internal`).
3. Haz clic en **Apply** y **OK**.

---

## Paso 3: Configurar variables de entorno del Módulo 3

Crea el archivo `.env` a partir de la plantilla `.env.example` dentro de `trading_plataforma/ejecucion/`:

* **En Windows (PowerShell):**
  ```powershell
  Copy-Item trading_plataforma\ejecucion\.env.example trading_plataforma\ejecucion\.env
  ```

* **En Linux / macOS:**
  ```bash
  cp trading_plataforma/ejecucion/.env.example trading_plataforma/ejecucion/.env
  ```

*(Opcional)* Edita `trading_plataforma/ejecucion/.env` si deseas ajustar los límites de riesgo (`DEFAULT_ORDER_QTY`, `MAX_ORDER_QTY`, `MAX_POSITION_QTY`, `COOLDOWN_SECONDS` o `ALLOWED_SYMBOLS`).

---

## Paso 4: Arrancar el sistema completo desde 0

Abre **4 terminales** ubicadas en la raíz del proyecto (`Big_Data_Kakfa_Trading`) y ejecuta cada módulo en el siguiente orden:

### Terminal 1: Levantar Apache Kafka y el Ejecutor de Órdenes (Docker)
```bash
docker compose up -d --build
docker logs -f ejecutor_ordenes
```
* **Verificación:** En la salida deben aparecer los eventos JSON `"estado": "IB_CONNECTED"` (mostrando tu cuenta `DU...`) y `"estado": "MODULE_STARTED"` escuchando el tópico `signals`.

### Terminal 2: Iniciar el Productor de cotizaciones
Activa tu entorno `.venv` y elige una de las dos fuentes de datos:

* **Opción A — Datos reales desde TWS (cuando el mercado FOREX está abierto):**
  ```bash
  python trading_plataforma/producer/main.py
  ```
* **Opción B — Datos simulados (útil en fines de semana o pruebas offline):**
  ```bash
  python trading_plataforma/producer/simulador_ticks.py
  ```
* **Verificación:** La consola imprimirá eventos JSON de `EURUSD` (`bid`, `ask`, `timestamp`) enviándose al tópico `ticks`.

### Terminal 3: Iniciar el Generador de Velas (PySpark Structured Streaming)
Activa tu entorno `.venv` y ejecuta:
```bash
python trading_plataforma/streaming/generador_velas.py
```
* **Verificación:** Spark comenzará a consumir `ticks` y publicará velas de 1 minuto en el tópico `velas`.

### Terminal 4: Iniciar el Algoritmo de Trading (Cruce de Medias Móviles)
Activa tu entorno `.venv` y ejecuta con `--solo-nuevas` para evitar disparar señales históricas atrasadas:
```bash
python trading_plataforma/algoritmos/algoritmo_trading.py --solo-nuevas
```
* **Verificación:** Aparecerá `cruce_sma_5_20 escuchando 'velas'...`. Al acumular 20 velas y detectarse un cruce entre la media rápida (5) y la lenta (20), publicará una señal `BUY` o `SELL` en el tópico `signals`.

---

## Paso 5: Pruebas independientes del Módulo 3 (Sin esperar cruces de Spark)

Si deseas validar de inmediato la gestión de riesgos, el bloqueo de duplicados y la ejecución en TWS sin esperar 20 minutos de velas en vivo, ejecuta el simulador de señales desde Docker:

```bash
docker compose run --rm ejecutor-ordenes python simulador_signals.py --modo suite
```

* **Resultados esperados:**
  * Las señales válidas (`BUY` y `SELL`) se ejecutan en TWS Paper Trading (`"estado": "EXECUTED"`).
  * Las señales duplicadas, en enfriamiento (*cooldown*), expiradas o de símbolos no autorizados son bloqueadas (`"estado": "REJECTED"`).
  * Todas las decisiones quedan auditadas en `trading_plataforma/ejecucion/logs/operaciones_audit.jsonl`.

---

## Paso 6: Apagado del sistema

1. Detén los procesos de Python en las **Terminales 2, 3 y 4** presionando `Ctrl + C`.
2. Detén los contenedores de Docker desde la raíz del repositorio:
   ```bash
   docker compose down
   ```