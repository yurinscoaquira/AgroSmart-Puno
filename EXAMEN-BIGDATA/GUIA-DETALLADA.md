# Guía del ensayo: examen práctico de temperatura

Proyecto: AgroSmart-Puno. Estudiante: Yurins Coaquira.

Esta guía documenta el ensayo realizado. El examen indica «Sin IA»: durante la evaluación respeta esa regla y consulta esta guía únicamente si el docente permite material de apoyo. No garantiza una nota; cada ítem debe funcionar en vivo.

## 1. Qué construiremos

Reutilizamos la infraestructura del proyecto, sin crear otro Kafka ni usar Open-Meteo:

Wokwi (ESP32 + DHT22) → MQTT → puente Python → Kafka → historial Parquet → modelo → inferencia con foreachBatch → Pushgateway → Prometheus → Grafana.

| Elemento | Valor exacto |
|---|---|
| Identificador | `yurinscoaquira` |
| Sensor | `esp32-yurinscoaquira` |
| Broker MQTT | `test.mosquitto.org:1883` |
| Topic MQTT | `lambda26/yurinscoaquira/temperatura/lecturas` |
| Topic Kafka | `yurinscoaquira-temperatura-eventos` |
| Key Kafka | `sensorId` |
| Job Pushgateway | `lambda26_yurinscoaquira_ml` |
| Métrica real | `lambda26_ml_temperatura_real` |
| Métrica predicha | `lambda26_ml_temperatura_prediccion_siguiente` |
| Frecuencia | Una publicación por segundo |
| Rango aceptado | −40 a 80 °C |

Contrato:

```json
{"tipoEvento":"sensor.lectura","sensorId":"esp32-yurinscoaquira","temperatura":24,"origen":"wokwi","timestamp":1795791764993}
```

`timestamp` está en milisegundos Unix. El label y la predicción corresponden a la **lectura siguiente**; no garantizamos que equivalga exactamente a un segundo si hay pausas o pérdidas.

## 2. Abrir el entorno del proyecto

Estos pasos suponen que ya existe la base del proyecto en `D:\Big-Data\lambda26`. No son instrucciones de instalación en una PC vacía. En otra máquina primero localiza la base que el docente permita utilizar y cambia la ruta.

Abre Docker Desktop y espera a que su motor funcione. Abre CMD y ejecuta:

```cmd
cd /d "D:\Big-Data\lambda26"
docker compose -f kafka/compose.yml up -d
docker compose -f kafka/compose.yml ps
```

Espera que Kafka muestre `healthy`. Después inicia PySpark con el archivo que lo conecta a la red de Kafka:

```cmd
docker compose -f pyspark/compose.yml -f pyspark/compose.kafka.yml up -d --build
docker compose -f uso-atmos/compose.yml up -d --build
docker compose -f obs/compose.yml up -d
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```

El `compose.kafka.yml` existente contiene:

```yaml
services:
  pyspark:
    networks:
      - default
      - lambda26-kafka-net

networks:
  lambda26-kafka-net:
    external: true
    name: lambda26-kafka-net
```

Si PySpark se recrea, se detienen su kernel y sus consultas; por eso estos comandos van **antes de trabajar en Jupyter**. `/opt` corresponde a la carpeta persistente `pyspark\sesiones` del proyecto.

| Servicio | Dirección en el navegador |
|---|---|
| Jupyter | http://localhost:4488 |
| Kafka UI | http://localhost:48085 |
| Prometheus | http://localhost:49090 |
| Pushgateway | http://localhost:49091 |
| Grafana | http://localhost:43000 |

Para Jupyter utiliza el token configurado en el proyecto; en nuestro ensayo era `sintoken`.

## 3. Pregunta 1: topic y puente MQTT (5 puntos con Wokwi)

### 3.1 Crear y verificar el topic

En CMD, desde la raíz del proyecto:

```cmd
docker compose -f kafka/compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic yurinscoaquira-temperatura-eventos --bootstrap-server kafka:9092 --partitions 1 --replication-factor 1
docker compose -f kafka/compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --describe --topic yurinscoaquira-temperatura-eventos --bootstrap-server kafka:9092
```

Usamos una partición para este sensor. El examen no exige tres. Si el topic ya existe, `--if-not-exists` no cambia su configuración ni elimina su historial.

### 3.2 Ejecutar el puente existente de S07

No reemplazamos el puente: configuramos sus variables de entorno.

```cmd
docker compose -f uso-atmos/compose.yml exec -e MQTT_TOPIC=lambda26/yurinscoaquira/temperatura/lecturas -e KAFKA_TOPIC_ATMOS=yurinscoaquira-temperatura-eventos uso-atmos python -u /app/bridge_mqtt_kafka.py
```

Primero debe mostrar `starting` y `connected`. Después de iniciar Wokwi mostrará `forwarded`, el topic personal, partición, offset y sensorId. El puente de S07 utiliza sensorId como key y reenvía el JSON sin transformarlo.

**Deja esta ventana abierta.** Utiliza otra CMD para comprobaciones. Evita ejecutar dos puentes para el mismo flujo, porque duplicarían los eventos.

### 3.3 Crear el circuito Wokwi

Abre https://wokwi.com/projects/new/esp32 y guarda el proyecto como `Yurins Coaquira - Temperatura`. Desactiva la traducción automática del navegador si está traduciendo el código.

En `diagram.json`, pega:

```json
{
  "version": 1,
  "author": "yurinscoaquira",
  "editor": "wokwi",
  "parts": [
    {"type":"board-esp32-devkit-c-v4","id":"esp","top":0,"left":0,"attrs":{}},
    {"type":"wokwi-dht22","id":"dht1","top":-110,"left":180,"attrs":{}},
    {"type":"wokwi-potentiometer","id":"pot1","top":40,"left":180,"attrs":{}}
  ],
  "connections": [
    ["esp:TX","$serialMonitor:RX","",[]],
    ["esp:RX","$serialMonitor:TX","",[]],
    ["dht1:VCC","esp:3V3","red",[]],
    ["dht1:GND","esp:GND.1","black",[]],
    ["dht1:SDA","esp:4","green",[]],
    ["pot1:VCC","esp:3V3","red",[]],
    ["pot1:GND","esp:GND.2","black",[]],
    ["pot1:SIG","esp:34","purple",[]]
  ],
  "serialMonitor":{"display":"always","collapse":false}
}
```

Se conserva el circuito S07. El potenciómetro no se utiliza en esta variante de temperatura. Para esta placa usamos `esp:TX` y `esp:RX` para ver el monitor serie.

En **Library Manager**, instala:

- PubSubClient, de Nick O’Leary.
- DHT sensor library, de Adafruit.
- ArduinoJson.

En `sketch.ino`, reemplaza **todo**, incluido `Hello, ESP32!`, por:

```cpp
#include <WiFi.h>
#include <PubSubClient.h>
#include <DHT.h>
#include <ArduinoJson.h>
#include <time.h>
#include <sys/time.h>

const char* WIFI_SSID = "Wokwi-GUEST";
const char* WIFI_PASSWORD = "";
const char* MQTT_HOST = "test.mosquitto.org";
const int MQTT_PORT = 1883;
const char* MQTT_TOPIC =
    "lambda26/yurinscoaquira/temperatura/lecturas";
const char* SENSOR_ID = "esp32-yurinscoaquira";

#define DHT_PIN 4
#define DHT_TYPE DHT22
DHT dht(DHT_PIN, DHT_TYPE);
WiFiClient wifiClient;
PubSubClient mqttClient(wifiClient);
unsigned long ultimaPublicacion = 0;
const unsigned long INTERVALO_MS = 1000;

void conectarWifi() {
  Serial.println("Conectando a WiFi Wokwi-GUEST...");
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD, 6);
  while (WiFi.status() != WL_CONNECTED) {
    delay(500);
    Serial.print(".");
  }
  Serial.println();
  Serial.print("WiFi conectado. IP: ");
  Serial.println(WiFi.localIP());
}

void sincronizarReloj() {
  configTime(0, 0, "pool.ntp.org", "time.nist.gov");
  Serial.print("Sincronizando reloj");
  while (time(nullptr) < 1700000000) {
    delay(500);
    Serial.print(".");
  }
  Serial.println("\nReloj sincronizado");
}

void conectarMQTT() {
  while (!mqttClient.connected()) {
    Serial.printf("Conectando a MQTT %s:%d...\n", MQTT_HOST, MQTT_PORT);
    if (mqttClient.connect(SENSOR_ID)) {
      Serial.println("MQTT conectado");
    } else {
      Serial.printf("Error MQTT: %d\n", mqttClient.state());
      delay(2000);
    }
  }
}

unsigned long long timestampMilisegundos() {
  struct timeval ahora;
  gettimeofday(&ahora, nullptr);
  return (unsigned long long)ahora.tv_sec * 1000ULL
       + ahora.tv_usec / 1000;
}

void setup() {
  Serial.begin(115200);
  dht.begin();
  conectarWifi();
  sincronizarReloj();
  mqttClient.setServer(MQTT_HOST, MQTT_PORT);
  mqttClient.setBufferSize(512);
  conectarMQTT();
}

void loop() {
  if (WiFi.status() != WL_CONNECTED) conectarWifi();
  if (!mqttClient.connected()) conectarMQTT();
  mqttClient.loop();
  unsigned long ahora = millis();
  if (ahora - ultimaPublicacion >= INTERVALO_MS) {
    ultimaPublicacion = ahora;
    float temperatura = dht.readTemperature();
    if (isnan(temperatura)) {
      Serial.println("Lectura invalida: no se publica");
      return;
    }
    StaticJsonDocument<256> doc;
    doc["tipoEvento"] = "sensor.lectura";
    doc["sensorId"] = SENSOR_ID;
    doc["temperatura"] = temperatura;
    doc["origen"] = "wokwi";
    doc["timestamp"] = timestampMilisegundos();
    char payload[256];
    serializeJson(doc, payload, sizeof(payload));
    if (mqttClient.publish(MQTT_TOPIC, payload)) {
      Serial.print("Publicado: ");
      Serial.println(payload);
    } else {
      Serial.println("Fallo al publicar en MQTT");
    }
  }
}
```

Guarda y pulsa ▶. Espera WiFi, NTP, MQTT y publicaciones. El DHT22 puede repetir valores entre publicaciones; publicar cada segundo no implica una medición física nueva cada segundo.

En Kafka UI: **Topics → yurinscoaquira-temperatura-eventos → Messages → Refresh → +**. Verifica el contrato y la key `esp32-yurinscoaquira`.

### 3.4 Acumular historial

Mantén Wokwi visible y el puente activo. Conserva la simulación durante unos 10 minutos; el examen acepta mínimo 5. Ajusta suavemente la temperatura durante la captura para obtener variación real del control, sin modificar ni fabricar los datos después.

La pestaña de Wokwi puede pausar o ralentizar la simulación cuando queda en segundo plano. La duración se verifica con los timestamps, no solo con el reloj de pared. En nuestro ensayo hubo 392 eventos en 7,75 minutos: no afirmamos haber capturado 600.

## 4. Pregunta 2: historial y modelo (6 puntos)

Abre Jupyter y crea `examen_temperatura_yurinscoaquira.ipynb`. Ejecuta las celdas en orden con Shift + Enter. Los bloques siguientes son **Python en Jupyter**, no comandos CMD.

### Celda 1: versión y Spark

El ensayo utilizó PySpark 4.2.0. Si otra máquina tiene otra versión, ajusta el conector a esa versión y a su versión binaria de Scala; no copies el número sin comprobarlo.

```python
import pyspark
print("Version de PySpark:", pyspark.__version__)

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("examen-temperatura-yurinscoaquira")
    .master("local[*]")
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "America/Lima")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark listo:", spark.version)
```

Declara el conector antes de crear la primera SparkSession del kernel. Si ya existía una sesión sin el conector, reinicia el kernel y ejecuta desde esta celda.

### Celda 2: leer el historial disponible en Kafka

```python
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType
)

TOPIC = "yurinscoaquira-temperatura-eventos"

if "historial" in globals():
    historial.unpersist()

esquema = StructType([
    StructField("tipoEvento", StringType()),
    StructField("sensorId", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("origen", StringType()),
    StructField("timestamp", LongType())
])

kafka_historial = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

historial = (
    kafka_historial.select(
        "partition", "offset",
        F.from_json(F.col("value").cast("string"), esquema).alias("evento")
    )
    .select("partition", "offset", "evento.*")
    .cache()
)

print("Lecturas disponibles:", historial.count())
historial.orderBy(F.desc("timestamp")).show(10, truncate=False)
historial.select(
    F.min("timestamp").alias("inicio_ms"),
    F.max("timestamp").alias("fin_ms"),
    ((F.max("timestamp") - F.min("timestamp")) / 60000)
        .alias("duracion_minutos"),
    F.min("temperatura").alias("temperatura_min"),
    F.max("temperatura").alias("temperatura_max")
).show(truncate=False)
```

Si no alcanzas 5 minutos, continúa capturando y vuelve a ejecutar **toda esta celda**. Ejecutar únicamente `import` o `unpersist()` no vuelve a leer los eventos. En un topic con historial de ensayos anteriores, delimita primero la captura de la corrida actual: la duración total no demuestra una captura continua nueva.

### Celda 3: guardar Parquet y leerlo de vuelta

```python
from pathlib import Path

BASE = Path("/opt/examen-temperatura-yurinscoaquira")
BASE.mkdir(parents=True, exist_ok=True)
RUTA_HISTORIAL = str(BASE / "artifacts" / "historial_temperatura")

historial_valido = (
    historial.filter(
        (F.col("tipoEvento") == "sensor.lectura")
        & (F.col("sensorId") == "esp32-yurinscoaquira")
        & (F.col("origen") == "wokwi")
        & F.col("temperatura").between(-40, 80)
        & (F.col("timestamp") > 0)
    )
    .dropDuplicates(["partition", "offset"])
    .cache()
)

filas_originales = historial.count()
filas_validas = historial_valido.count()
assert filas_validas > 0

historial_valido.write.mode("overwrite").parquet(RUTA_HISTORIAL)
df_historial = spark.read.parquet(RUTA_HISTORIAL)
assert df_historial.count() == filas_validas

print("Lecturas originales:", filas_originales)
print("Lecturas validas:", filas_validas)
print("Lecturas descartadas:", filas_originales - filas_validas)
print("Ruta Parquet:", RUTA_HISTORIAL)
print("Lecturas recuperadas:", df_historial.count())
```

`overwrite` reemplaza únicamente la salida de historial de este ensayo. No ejecutes esta celda sobre una salida que quieras conservar de otra corrida.

### Celda 4: label y división cronológica 80/20

```python
from pyspark.sql.window import Window

orden_temporal = Window.orderBy("timestamp", "partition", "offset")
dataset_ml = (
    df_historial
    .withColumn("label", F.lead("temperatura", 1).over(orden_temporal))
    .filter(F.col("label").isNotNull())
    .cache()
)

numerado = dataset_ml.withColumn(
    "numeroFila", F.row_number().over(orden_temporal)
)
total_filas = dataset_ml.count()
corte = int(total_filas * 0.80)
train = numerado.filter(F.col("numeroFila") <= corte).drop("numeroFila").cache()
test = numerado.filter(F.col("numeroFila") > corte).drop("numeroFila").cache()

n_train, n_test = train.count(), test.count()
max_train = train.agg(F.max("timestamp")).first()[0]
min_test = test.agg(F.min("timestamp")).first()[0]
assert n_train > 0 and n_test > 0
assert total_filas == df_historial.count() - 1
assert n_train + n_test == total_filas
assert max_train < min_test

print("Historial:", df_historial.count())
print("Dataset supervisado:", total_filas)
print("Entrenamiento:", n_train, "Prueba:", n_test)
print("Ultimo timestamp train:", max_train)
print("Primer timestamp test:", min_test)
print("Division cronologica verificada")
dataset_ml.orderBy("timestamp", "partition", "offset").select(
    "timestamp", "temperatura", "label"
).show(10, truncate=False)
```

La última lectura no tiene siguiente lectura y se elimina. No uses `randomSplit`. El objetivo es la lectura siguiente por posición, aunque haya intervalos irregulares. El aviso de Window sin partición es esperado para esta única serie pequeña.

### Celda 5: baseline primero

```python
from pyspark.ml.evaluation import RegressionEvaluator

evaluador_rmse = RegressionEvaluator(
    labelCol="label", predictionCol="prediction", metricName="rmse"
)
predicciones_baseline = test.withColumn("prediction", F.col("temperatura"))
rmse_baseline = evaluador_rmse.evaluate(predicciones_baseline)
print("Lecturas de prueba:", test.count())
print(f"RMSE baseline: {rmse_baseline:.6f} °C")
```

### Celda 6: entrenar regresión y comparar

```python
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression

assembler = VectorAssembler(inputCols=["temperatura"], outputCol="features")
regresion = LinearRegression(
    featuresCol="features", labelCol="label", predictionCol="prediction",
    maxIter=100, regParam=0.0, elasticNetParam=0.0
)
modelo_lr = Pipeline(stages=[assembler, regresion]).fit(train)
predicciones_lr = modelo_lr.transform(test)
rmse_lr = evaluador_rmse.evaluate(predicciones_lr)

spark.createDataFrame([
    ("Persistencia", float(rmse_baseline)),
    ("LinearRegression", float(rmse_lr))
], ["modelo", "RMSE_C"]).show(truncate=False)

if rmse_lr < rmse_baseline:
    print("LinearRegression obtuvo menor RMSE en esta prueba.")
elif rmse_lr > rmse_baseline:
    print("Persistencia obtuvo menor RMSE en esta prueba.")
else:
    print("Ambos obtuvieron el mismo RMSE.")
```

No se requiere Random Forest. No ajustes el modelo repetidamente para favorecer el resultado en test. El examen acepta que la regresión pierda: reporta lo que ocurra.

### Celda 7: guardar y recargar el pipeline completo

```python
from pyspark.ml import PipelineModel

RUTA_MODELO = str(BASE / "artifacts" / "models" / "modelo_temperatura_lr")
modelo_lr.write().overwrite().save(RUTA_MODELO)
modelo_cargado = PipelineModel.load(RUTA_MODELO)

antes = modelo_lr.transform(test).select(
    "partition", "offset", F.col("prediction").alias("prediccion_antes")
)
despues = modelo_cargado.transform(test).select(
    "partition", "offset", F.col("prediction").alias("prediccion_despues")
)
verificacion = antes.join(despues, ["partition", "offset"])
filas_verificadas = verificacion.count()
diferencia_maxima = verificacion.select(F.max(F.abs(
    F.col("prediccion_antes") - F.col("prediccion_despues")
))).first()[0]

assert filas_verificadas == test.count()
assert diferencia_maxima is not None and diferencia_maxima <= 1e-10
print("Modelo guardado en:", RUTA_MODELO)
print("Filas verificadas:", filas_verificadas)
print("Diferencia maxima:", diferencia_maxima)
```

## 5. Pregunta 3: inferencia en streaming (4 puntos)

### Celda 8: lectura y aplicación del modelo recargado

```python
modelo_cargado = PipelineModel.load(RUTA_MODELO)

RUTA_PREDICCIONES = str(BASE / "artifacts" / "predicciones_stream")
CHECKPOINT_PREDICCIONES = str(BASE / "artifacts" / "checkpoint_predicciones")

eventos_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", TOPIC)
    .option("startingOffsets", "latest")
    .load()
    .select("partition", "offset", F.from_json(
        F.col("value").cast("string"), esquema
    ).alias("evento"))
    .select("partition", "offset", "evento.*")
    .filter(
        (F.col("tipoEvento") == "sensor.lectura")
        & (F.col("sensorId") == "esp32-yurinscoaquira")
        & (F.col("origen") == "wokwi")
        & F.col("temperatura").between(-40, 80)
        & (F.col("timestamp") > 0)
    )
)
predicciones_stream = modelo_cargado.transform(eventos_stream)
```

### Celda 9: foreachBatch con salida visible y Parquet

```python
if "consulta_predicciones" in globals() and consulta_predicciones.isActive:
    consulta_predicciones.stop()

def guardar_predicciones(df_lote, id_lote):
    salida = df_lote.select(
        F.lit(id_lote).alias("batchId"),
        "partition", "offset", "sensorId", "timestamp",
        F.timestamp_millis("timestamp").alias("fechaHora"),
        "temperatura",
        F.col("prediction").alias("prediccionTemperaturaSiguiente")
    ).persist()
    try:
        filas = salida.count()
        if filas == 0:
            print(f"Micro-lote {id_lote}: sin lecturas nuevas")
            return
        salida.write.mode("append").parquet(RUTA_PREDICCIONES)
        print(f"Micro-lote {id_lote}: {filas} predicciones")
        salida.orderBy("timestamp", "partition", "offset").show(20, truncate=False)
    finally:
        salida.unpersist()

consulta_predicciones = (
    predicciones_stream.writeStream
    .foreachBatch(guardar_predicciones)
    .option("checkpointLocation", CHECKPOINT_PREDICCIONES)
    .trigger(processingTime="5 seconds")
    .start()
)
print("Consulta iniciada:", consulta_predicciones.id)
```

Espera micro-lotes con datos antes de dar por verificada esta pregunta. Cada evento genera una predicción, aunque se procesen varios eventos juntos cada 5 segundos. El primer micro-lote vacío y la advertencia de desactivación de adaptive execution no son fallos.

`latest` se aplica en el primer inicio sin checkpoint. Con un checkpoint existente, Spark reanuda desde su avance guardado. No borres checkpoints con consultas activas. Para un ensayo independiente utiliza rutas nuevas de salida y checkpoint.

## 6. Pregunta 4: publicación y Grafana (5 puntos)

### 6.1 Configuración requerida de observabilidad

El proyecto ya tenía estos servicios en `obs/compose.yml`:

- Prometheus: puerto host 49090, interno 9090.
- Pushgateway: puerto host 49091, interno 9091.
- Grafana: puerto host 43000, interno 3000.
- Todos conectados a `lambda26-kafka-net`.

En `obs/prometheus/prometheus.yml`, dentro de `scrape_configs`, debe existir:

```yaml
  - job_name: pushgateway
    honor_labels: true
    metrics_path: /metrics
    static_configs:
      - targets:
          - pushgateway:9091
```

El scrape_interval del ensayo era 15s. Conserva el resto de la configuración: no reemplaces todo el archivo por este fragmento.

En Jupyter verifica acceso:

```python
from urllib.request import urlopen
with urlopen("http://pushgateway:9091/-/ready", timeout=10) as respuesta:
    print("Pushgateway accesible. HTTP:", respuesta.status)
```

### Celda 10: detener la consulta anterior

Ejecuta esta celda y espera a que termine antes de iniciar la siguiente:

```python
if consulta_predicciones.isActive:
    consulta_predicciones.stop()
print("Consulta anterior detenida")
```

### Celda 11: guardar todas las predicciones y publicar las métricas

```python
import urllib.request

PUSHGATEWAY_URL = (
    "http://pushgateway:9091/metrics/job/"
    "lambda26_yurinscoaquira_ml/instance/esp32-yurinscoaquira"
)

def publicar_metricas(temperatura_real, prediccion):
    cuerpo = (
        "# TYPE lambda26_ml_temperatura_real gauge\n"
        f"lambda26_ml_temperatura_real {temperatura_real}\n"
        "# TYPE lambda26_ml_temperatura_prediccion_siguiente gauge\n"
        f"lambda26_ml_temperatura_prediccion_siguiente {prediccion}\n"
    )
    peticion = urllib.request.Request(
        PUSHGATEWAY_URL,
        data=cuerpo.encode("utf-8"),
        method="PUT",
        headers={"Content-Type": "text/plain; version=0.0.4"}
    )
    with urllib.request.urlopen(peticion, timeout=10) as respuesta:
        return respuesta.status

def guardar_y_publicar(df_lote, id_lote):
    salida = df_lote.select(
        F.lit(id_lote).alias("batchId"),
        "partition", "offset", "sensorId", "timestamp",
        F.timestamp_millis("timestamp").alias("fechaHora"),
        "temperatura",
        F.col("prediction").alias("prediccionTemperaturaSiguiente")
    ).persist()
    try:
        filas = salida.count()
        if filas == 0:
            print(f"Micro-lote {id_lote}: sin lecturas nuevas")
            return
        salida.write.mode("append").parquet(RUTA_PREDICCIONES)
        ultima = salida.orderBy(
            F.desc("timestamp"), F.desc("partition"), F.desc("offset")
        ).first()
        estado_http = publicar_metricas(
            float(ultima["temperatura"]),
            float(ultima["prediccionTemperaturaSiguiente"])
        )
        print(
            f"Micro-lote {id_lote}: {filas} predicciones | "
            f"real={ultima['temperatura']} | "
            f"prediccion={ultima['prediccionTemperaturaSiguiente']} | "
            f"Pushgateway HTTP={estado_http}"
        )
    finally:
        salida.unpersist()

consulta_predicciones = (
    predicciones_stream.writeStream
    .foreachBatch(guardar_y_publicar)
    .option("checkpointLocation", CHECKPOINT_PREDICCIONES)
    .trigger(processingTime="5 seconds")
    .start()
)
print("Streaming con publicacion de metricas iniciado")
```

Se guardan **todas** las predicciones en Parquet; se publica el par real/predicción de la lectura más reciente de cada micro-lote. Prometheus muestrea ese último par cada 15s: Grafana no es el historial de todos los eventos. La comparación predictiva real se evaluó offline contra `label`; las dos líneas del tablero muestran lectura actual y pronóstico siguiente publicados al mismo tiempo.

El callback con escritura append y push no es una transacción única: un reintento tras un fallo puede repetir filas de salida. No afirmes garantía exactamente-una-vez. Conservamos partition/offset para identificar los eventos.

### 6.2 Comprobar Prometheus

Abre http://localhost:49090. Ejecuta cada consulta:

```promql
lambda26_ml_temperatura_real{job="lambda26_yurinscoaquira_ml"}
```

```promql
lambda26_ml_temperatura_prediccion_siguiente{job="lambda26_yurinscoaquira_ml"}
```

El valor aparece al extremo derecho de la fila. El nombre y las etiquetas no son el valor. Espera al menos un scrape de 15s después del push si aún no aparecen.

### 6.3 Crear el panel Grafana

1. Abre http://localhost:43000 e inicia sesión con las credenciales del proyecto.
2. Entra en **Dashboards / Paneles de control → New → New dashboard**.
3. **Add visualization / Añadir visualización → Prometheus** (puede mostrarse como «Prometeo» por traducción).
4. Selecciona visualización **Time series / Series temporales**.
5. En consulta A selecciona **Code / Código** y pega la consulta real de arriba.
6. Pulsa **Add query / Agregar consulta**. En B, modo Código, pega la consulta de predicción.
7. Pulsa **Run queries / Ejecutar consultas**.
8. Título: `Temperatura real y predicción siguiente`.
9. Rango: **Last 5 minutes / Últimos 5 minutos**.
10. Refresh: **5s**. Prometheus sigue obteniendo muestras cada 15s; refrescar a 5s no crea datos nuevos.
11. Opcionalmente cambia las leyendas de A y B a `Temperatura real` y `Predicción siguiente`.
12. Guarda el tablero como `Temperatura - Yurins Coaquira`.

Si la fuente Prometheus no existe, agrégala en **Connections → Data sources** con URL interna `http://prometheus:9090`, y utiliza **Save & test**. `localhost` desde Grafana apuntaría al propio contenedor de Grafana.

### 6.4 Demostración final en vivo

No detengas los programas antes de la revisión:

1. Mueve el control de temperatura del DHT22 en Wokwi.
2. Muestra el nuevo valor en `Publicado:`.
3. Muestra el mensaje nuevo en Kafka UI, key correcta y JSON expandido.
4. Muestra un micro-lote con la nueva temperatura, predicción y HTTP 200.
5. Espera el scrape y muestra el cambio de las dos líneas en Grafana.

Las dos líneas pueden superponerse porque la regresión aprendió un comportamiento cercano a persistencia. No es un error por sí solo. Tampoco una línea plana demuestra que el streaming siga vivo: Pushgateway conserva el último valor aunque el productor se detenga.

## 7. Resultados reales del ensayo

Estos valores documentan nuestra corrida, **no son resultados que debas fabricar o esperar idénticos en otra captura**:

| Comprobación | Resultado |
|---|---|
| Historial válido y Parquet releído | 392 filas, 0 descartadas |
| Duración del historial | 7,7493 minutos |
| Temperaturas histórica mínima y máxima | 24 y 38,4 °C |
| Dataset supervisado | 391 filas |
| Train / test cronológico | 312 / 79 |
| RMSE persistencia | 1,7158236019 °C |
| RMSE LinearRegression | 1,7137848017 °C |
| Diferencia al recargar modelo | 0,0 en 79 filas |
| Ejemplo streaming | 26 → 25,9989467135 °C |
| Cambio posterior | 36 → 35,9750849070 °C |
| Publicación de métricas | HTTP 200 |
| Grafana | Ambas series y cambio visible de unos 26 a 36 °C |

La mejora de RMSE fue aproximadamente 0,12 %: pequeña y específica de esta prueba. El examen no exige que gane la regresión, exige una comparación honesta.

## 8. Lista de revisión del examen

| Pregunta | Qué mostrar | Puntos |
|---|---|---:|
| 1 | Wokwi, contrato, publicaciones cada segundo | 2 |
| 1 | Puente, topic personal, key sensorId y Kafka UI | 3 |
| 2 | Parquet, conteo y 5–10 minutos de historial | 2 |
| 2 | lead y división temporal 80/20 | 2 |
| 2 | Baseline primero, RMSE LR y modelo guardado | 2 |
| 3 | Modelo recargado y foreachBatch con predicciones | 4 |
| 4 | Dos métricas con job exacto publicadas por micro-lote | 2 |
| 4 | Prometheus devuelve las dos métricas | 1 |
| 4 | Panel Time series con ambas líneas en vivo | 1 |
| 4 | Cambio de Wokwi seguido hasta Grafana | 1 |
| Total posible | La calificación la determina el docente en vivo | 20 |

El examen compartido no pide informe PDF adicional. Guarda el cuaderno y el tablero y mantén disponibles las salidas. Las capturas son apoyo para estudiar; no reemplazan la demostración en vivo.

Tiempo orientativo de la tabla del examen: ingesta 35 min (idealmente cerrada en los primeros 25), historial/modelo 35, inferencia 20, Grafana 20 y revisión 10.

## 9. Errores encontrados y solución

### Docker no conecta con dockerDesktopLinuxEngine

Abre Docker Desktop, espera a que arranque y repite `docker ps`.

### Archivo vacío o Python termina sin imprimir

Guardar con Ctrl + S. En CMD usa `type "ruta\archivo"` para comprobar el contenido. Compilar un Python vacío no produce error, por eso no basta `py_compile`.

### Wokwi muestra Hello, ESP32!

Sigue cargado el programa de ejemplo. Reemplaza todo **sketch.ino**, no diagram.json, guarda, detén y reinicia la simulación.

### Monitor serie vacío

Para `board-esp32-devkit-c-v4` verifica las conexiones `esp:TX` y `esp:RX`, y que el monitor no esté plegado. No traduzcas las claves JSON.

### Wokwi queda conectando WiFi

En la corrida usamos `WiFi.begin(WIFI_SSID, WIFI_PASSWORD, 6)`. Mantén visible la pestaña; no introduzcas la contraseña de tu red doméstica en Wokwi-GUEST. Si persiste, revisa conectividad del navegador/gateway en vez de cambiar de código indefinidamente.

### Spark no resuelve kafka:9092

En nuestro ensayo PySpark solo estaba en su red default. Revisa en CMD:

```cmd
docker inspect lambda26-pyspark --format "{{json .NetworkSettings.Networks}}"
docker inspect lambda26-kafka --format "{{json .NetworkSettings.Networks}}"
```

Si falta la red en PySpark, conecta el contenedor existente:

```cmd
docker network connect lambda26-kafka-net lambda26-pyspark
```

Si ya pertenece a esa red, no repitas el comando. En Jupyter prueba:

```python
import socket
with socket.create_connection(("kafka", 9092), timeout=10):
    print("Conexion con Kafka correcta")
```

Después vuelve a ejecutar la celda de lectura. No cambies el bootstrap a localhost dentro de PySpark. Para futuros arranques utiliza ambos compose de PySpark como se indica al inicio.

### Solo aparece Micro-lote 0 vacío

Es normal al inicio. Comprueba que Wokwi publica, el puente reenvía y llega un offset nuevo a Kafka. En otra celda:

```python
print("Activa:", consulta_predicciones.isActive)
print("Estado:", consulta_predicciones.status)
print("Error:", consulta_predicciones.exception())
print("Ultimo progreso:", consulta_predicciones.lastProgress)
```

No inicies varias consultas iguales para intentar arreglarlo.

### Advertencias de Spark

- WindowExec sin partición: esperado al ordenar esta única serie pequeña.
- Adaptive execution desactivado en streaming: esperado.
- regParam cero y bibliotecas BLAS/LAPACK nativas ausentes: en esta corrida el entrenamiento terminó y devolvió métricas. Si aparece un error real, revisa su traceback; una advertencia no prueba que todo terminó bien.

### Prometheus muestra solo nombre y etiquetas

Mira el extremo derecho de la fila para ver el número. Usa Execute y espera un scrape. Si consultas la temperatura real siempre verás el valor actual del sensor; para la predicción debes usar el otro nombre de métrica.

### Grafana parece vacío o muestra un punto

Selecciona últimos 5 minutos y refresh 5s. Comprueba antes el HTTP 200 del callback y los valores en Prometheus. Las series casi iguales pueden ocultarse una detrás de otra.

### Olvidé la contraseña de Grafana

Solo en tu entorno autorizado, restablece la del administrador desde CMD. Sustituye el texto entre comillas por una contraseña temporal elegida por ti; no guardes contraseñas reales en esta guía ni en GitHub:

```cmd
docker exec lambda26-grafana grafana cli --homepath /usr/share/grafana admin reset-admin-password "TU_CLAVE_TEMPORAL"
```

Debe indicar `Admin password changed successfully`. Usa el nombre de administrador configurado por el proyecto.

## 10. Guardar, reiniciar y cerrar

### Antes de la demostración

- Guarda Jupyter con Ctrl + S y el tablero en Grafana.
- Mantén Wokwi visible, puente abierto y consulta activa.
- No borres Parquet, modelo ni checkpoint.
- Si reinicias el kernel pierdes las variables: reejecuta las celdas necesarias en orden. No reentrenes ni sobrescribas el historial por accidente si quieres conservar la corrida evaluada.

### Después de la revisión

Detén Wokwi, deja que termine el procesamiento pendiente y luego detén la consulta en una celda aparte:

```python
consulta_predicciones.stop()
print("Streaming detenido")
```

En una celda posterior puedes revisar el Parquet de predicciones:

```python
spark.read.parquet(RUTA_PREDICCIONES).orderBy(
    F.desc("timestamp"), F.desc("offset")
).show(20, truncate=False)
```

Detén el puente con Ctrl + C. Si deseas retirar los últimos valores congelados de Pushgateway **después de la demostración**, ejecuta:

```python
peticion = urllib.request.Request(PUSHGATEWAY_URL, method="DELETE")
with urllib.request.urlopen(peticion, timeout=10) as respuesta:
    print("Grupo de metricas eliminado:", respuesta.status)
```

No uses `docker compose down -v`: elimina volúmenes y no es necesario para cerrar el ensayo. Conserva los archivos del proyecto y exporta/descarga el cuaderno si necesitas una copia de seguridad.

## Referencias utilizadas

- Examen final práctico, variante 4: temperatura, texto proporcionado por el usuario.
- S07: pasos 3.7 y 3.8, puente MQTT y circuito Wokwi.
- S03: escritura Parquet y conteo de ida y vuelta.
- S10: pasos 3.3–3.7, lead, división temporal, baseline, modelo y streaming.
- S11: publicación en Pushgateway, consultas Prometheus y Grafana.

Esta guía se centra en la rúbrica del examen: no añade Open-Meteo, Random Forest, microservicios ni paneles batch.
