# EXAMEN BIGDATA
## Máquina nueva: Docker y navegador

AgroSmart-Puno · Yurins Coaquira · Ensayo de temperatura

Versión: 27 de noviembre de 2026.

Esta guía usa el paquete EXAMEN-BIGDATA de la rama codex/examen-bigdata.
Es material de preparación. El examen indica «Sin IA»: respeta esa regla y
consulta apuntes o archivos durante la evaluación solo si el docente los permite.

La base y los códigos se probaron en el ensayo del proyecto. El paquete Compose
que los reúne pasó revisión de configuración y sintaxis; todavía necesita una
prueba completa de arranque en un clon nuevo. No afirmamos que esa prueba ya se hizo.

## Cómo usar esta guía

- CMD: comandos en una ventana del símbolo del sistema de Windows.
- JUPYTER: cada bloque Python va en una celda nueva. Ejecuta con Shift + Enter.
- WOKWI: JSON en diagram.json y C++ en sketch.ino.
- PROMETHEUS: las consultas PromQL van en su campo de consulta, no en CMD.
- GRAFANA: sigue los pasos de la interfaz.
- Copia únicamente el contenido de los bloques; no copies los delimitadores.
- No uses «Ejecutar todo» en el cuaderno: hay que esperar el historial y comprobar resultados.
- Si un bloque ocupa varias páginas en el PDF, continúa copiándolo hasta su final.
  El archivo GUIA-MAQUINA-NUEVA.md de GitHub facilita copiar cada bloque completo.

## Nombres que debes conservar

| Elemento | Valor |
|---|---|
| Sensor | esp32-yurinscoaquira |
| MQTT | lambda26/yurinscoaquira/temperatura/lecturas |
| Kafka | yurinscoaquira-temperatura-eventos |
| Job | lambda26_yurinscoaquira_ml |
| Real | lambda26_ml_temperatura_real |
| Predicción | lambda26_ml_temperatura_prediccion_siguiente |

El flujo es Wokwi → MQTT → puente → Kafka → Parquet y modelo → foreachBatch
→ Pushgateway → Prometheus → Grafana. No usamos Open-Meteo en este examen.

# 1. Máquina nueva: solo Docker Desktop y navegador

## 1.1 Antes de comenzar

Esta ruta está pensada para Windows con Docker Desktop ya instalado y funcionando.
No necesitas instalar Python, Java, Jupyter, Kafka ni Grafana en Windows:
Docker los ejecuta dentro de contenedores. Sí necesitas internet, un navegador,
acceso a GitHub y acceso a Wokwi para crear y guardar la simulación.

No necesitas Git instalado para seguir la ruta de descarga ZIP. Si el docente
permite clonar y Git ya está disponible, hay una alternativa al final de este paso.
No se incluyen instrucciones para ocultar archivos, herramientas o ayuda.

Comprueba Docker en CMD, abierto con Windows + R, escribir cmd y Enter:

```cmd
docker --version
docker compose version
docker info
```

Si docker info no conecta, abre Docker Desktop y espera que termine de iniciar.
No continúes hasta que el motor esté disponible. Si Windows exige permisos o la
red bloquea las descargas, se debe resolver con el responsable de la máquina.

## 1.2 NAVEGADOR: descargar la rama correcta de tu proyecto

1. Abre esta dirección en el navegador:
   https://github.com/yurinscoaquira/AgroSmart-Puno/tree/codex/examen-bigdata
2. Comprueba que la rama seleccionada sea codex/examen-bigdata, no main.
3. Pulsa el botón verde Code / Código y selecciona Download ZIP.
4. En Descargas, haz clic derecho al ZIP → Extraer todo.
5. Abre el resultado. Localiza la carpeta raíz que contiene EXAMEN-BIGDATA y Unidad-01.
6. Renombra ESA carpeta raíz como AgroSmart-EXAMEN-BIGDATA. No renombres la carpeta
   interior EXAMEN-BIGDATA ni muevas archivos individuales fuera de ella.

El nombre original de la carpeta extraída puede variar. Lo importante es que
AgroSmart-EXAMEN-BIGDATA contenga directamente EXAMEN-BIGDATA después de renombrar.
No trabajes dentro del ZIP: primero debes extraerlo.

## 1.3 CMD y Explorador: colocar la carpeta en una ruta conocida

En CMD crea la carpeta base:

```cmd
if not exist "%USERPROFILE%\BigData-Practica" mkdir "%USERPROFILE%\BigData-Practica"
```

Abre el Explorador con Windows + E. En su barra de dirección pega:

%USERPROFILE%\BigData-Practica

Mueve allí la carpeta AgroSmart-EXAMEN-BIGDATA que acabas de extraer y renombrar.
La ruta final del paquete debe ser:

%USERPROFILE%\BigData-Practica\AgroSmart-EXAMEN-BIGDATA\EXAMEN-BIGDATA

Si el usuario es ROG, corresponde a:

C:\Users\ROG\BigData-Practica\AgroSmart-EXAMEN-BIGDATA\EXAMEN-BIGDATA

No necesitas un disco D:. En CMD entra y comprueba el contenido:

```cmd
cd /d "%USERPROFILE%\BigData-Practica\AgroSmart-EXAMEN-BIGDATA\EXAMEN-BIGDATA"
dir /b
```

Debe aparecer compose.yml, README.md y las carpetas notebooks, wokwi, sensor,
pyspark, prometheus y grafana. Si no aparece compose.yml, corrige la ubicación.
Si el Explorador creó una carpeta doble, entra un nivel más hasta hallar la raíz
correcta y mueve esa raíz. No intentes iniciar Docker desde la carpeta Descargas
o C:\Users\ROG sin haber entrado al paquete.

## Alternativa: clonar si Git ya está instalado y está permitido

La ruta ZIP anterior es suficiente. Ejecuta esta alternativa en lugar de descargar
el ZIP, no además de ella. No ejecutes git clone sobre una carpeta ya existente:

```cmd
cd /d "%USERPROFILE%\BigData-Practica"
git clone --branch codex/examen-bigdata --single-branch ^
  https://github.com/yurinscoaquira/AgroSmart-Puno.git AgroSmart-EXAMEN-BIGDATA
cd AgroSmart-EXAMEN-BIGDATA\EXAMEN-BIGDATA
```

El símbolo ^ continúa el comando en CMD. No añadas espacios después de él.
Si git no se reconoce, usa la descarga ZIP del paso 1.2; no hace falta instalar Git.

## 1.4 CMD: crear las credenciales locales

Desde la carpeta que contiene compose.yml ejecuta:

```cmd
copy .env.example .env
notepad .env
```

En .env cambia JUPYTER_TOKEN y GRAFANA_ADMIN_PASSWORD por valores propios que puedas
recordar. Conserva los nombres de las variables. Guarda con Ctrl + S y cierra
Bloc de notas. No publiques .env. Si ya tienes un .env válido, no lo sobrescribas.

## 1.5 CMD: levantar el entorno completo

Ejecuta cada línea y revisa su resultado antes de pasar a la siguiente:

```cmd
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
docker compose logs --tail 20 puente
```

La primera línea debe terminar sin mensajes de error. El build descarga imágenes,
instala las dependencias dentro de Docker y puede tardar varios minutos. Su duración
depende de la red y de la máquina; no está incluida en el tiempo de captura del sensor.

- Kafka debe quedar healthy.
- crear-topic debe terminar con código 0: es un inicializador, no un fallo por apagarse.
- PySpark, puente, Prometheus, Pushgateway, Kafka UI y Grafana deben estar en ejecución.
- El puente debe mostrar connected. Aún no habrá forwarded hasta que inicies Wokwi.
- Todos estos servicios comparten red: no hay que conectar PySpark manualmente.

Si aparece un error, no sigas copiando el resto de la guía como si funcionara.
Consulta el diagnóstico del capítulo 8 y conserva el texto del error.

## 1.6 Qué abrir en el navegador

| Herramienta | URL por defecto |
|---|---|
| Jupyter | http://localhost:4488 |
| Kafka UI | http://localhost:48085 |
| Prometheus | http://localhost:49090 |
| Pushgateway | http://localhost:49091 |
| Grafana | http://localhost:43000 |

En Jupyter usa el token que elegiste en .env. En Grafana usa admin y la contraseña
que elegiste, salvo que cambiaste también el usuario en .env.

Si un puerto está ocupado por otros servicios, detente y comprueba qué lo usa;
no borres contenedores ajenos. Cambiar los puertos host en .env requiere usar las
URL nuevas correspondientes. Las direcciones internas del notebook no cambian.

## 1.7 Dónde está cada archivo y qué haces con él

| Archivo o carpeta | Acción |
|---|---|
| compose.yml | Ejecuta Docker Compose desde esta carpeta |
| .env | Conserva tus credenciales locales |
| wokwi/diagram.json | Copia todo en la pestaña diagram.json de Wokwi |
| wokwi/sketch.ino | Copia todo en la pestaña sketch.ino de Wokwi |
| wokwi/libraries.txt | Instala sus tres librerías desde Library Manager |
| notebooks/examen_temperatura_yurinscoaquira.ipynb | Ábrelo desde la página de Jupyter |
| sensor/app/bridge_mqtt_kafka.py | Docker lo inicia automáticamente |
| grafana/ | Docker carga la fuente Prometheus y el tablero |

En Jupyter, notebooks/ del equipo aparece como /opt. El cuaderno está en la raíz
de su explorador de archivos. No necesitas instalar Python ni abrir el ipynb
con doble clic en Windows. Parquet y el modelo quedarán dentro de:

notebooks/examen-temperatura-yurinscoaquira/artifacts/

## 1.8 Lo que no arranca automáticamente

Docker prepara la base del proyecto, el topic, el puente y el tablero. Todavía
debes crear/abrir Wokwi, instalar sus librerías, iniciar la simulación y ejecutar
las celdas del notebook por orden. No se entregan datos ni un modelo preentrenado
para fingir una captura nueva: obtendrás tus propias lecturas y tus propios RMSE.

Continúa con el capítulo 2. Primero confirma Wokwi y Kafka; después espera el
historial, entrena, inicia la inferencia y comprueba el tablero.

# 2. Wokwi y el puente · Pregunta 1

## 2.1 WOKWI: abrir proyecto

Abre https://wokwi.com/projects/new/esp32. Guarda como
«Yurins Coaquira - Temperatura». Desactiva la traducción automática del navegador
si traduce nombres o código. En Library Manager instala:

- PubSubClient, de Nick O’Leary.
- DHT sensor library, de Adafruit.
- ArduinoJson.

## 2.2 WOKWI: diagram.json completo

Borra el contenido de diagram.json y pega este bloque. Se conserva el circuito
de S07; el potenciómetro permanece conectado, pero no se usa en esta variante.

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

## 2.3 WOKWI: sketch.ino completo

Abre sketch.ino, borra el programa de ejemplo y pega todo este bloque.
Publica cada segundo y solo incluye los cinco campos del contrato del examen.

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

Guarda y pulsa Iniciar simulación. Espera WiFi conectado, reloj sincronizado, MQTT conectado y
Publicado: {...}. El DHT22 puede repetir valores entre publicaciones.

## 2.4 CMD: comprobar el puente

```cmd
docker compose logs --tail 20 puente
```

Debe mostrar forwarded con kafkaTopic igual a
yurinscoaquira-temperatura-eventos y sensorId igual a esp32-yurinscoaquira.
El paquete inicia un solo puente; no ejecutes otro para la misma suscripción.

## 2.5 NAVEGADOR: comprobar Kafka

Abre Kafka UI → Topics → yurinscoaquira-temperatura-eventos → Messages → Refresh.
Expande un mensaje con +. Verifica key esp32-yurinscoaquira y el contrato:

```json
{"tipoEvento":"sensor.lectura","sensorId":"esp32-yurinscoaquira","temperatura":24,"origen":"wokwi","timestamp":1795791764993}
```

El timestamp del ejemplo no se pega ni se fija en el firmware: el programa lo
calcula con el reloj sincronizado. El topic, el sensor y el job deben llevar tu nombre.

Mantén Wokwi visible y acumula unos 10 minutos; el examen acepta mínimo 5.
Ajusta suavemente la temperatura con el control DHT22 mientras captura.
La temperatura debe variar para que la comparación del modelo sea informativa.
No modifiques los datos después para favorecer el RMSE.

# 3. Historial, baseline y modelo · Pregunta 2

Abre Jupyter con el token elegido en .env. Abre el cuaderno
examen_temperatura_yurinscoaquira.ipynb incluido en notebooks/.
Puedes ejecutar sus celdas o copiar las siguientes en otro cuaderno, pero no
ejecutes simultáneamente ambos cuadernos sobre la misma salida/checkpoint.

Este paquete fija PySpark 4.2.0. El código utiliza su conector Kafka correspondiente.
Si usas otro entorno, comprueba su versión antes de copiar la configuración.

## 3.1 JUPYTER · Crear Spark

Pega y ejecuta. La primera vez puede descargar el conector. Esperado: Spark listo: 4.2.0.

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

## 3.2 JUPYTER · Leer Kafka y comprobar historial

Debe mostrar conteo, duración y temperaturas mínima/máxima. Si faltan 5 minutos, sigue capturando y vuelve a ejecutar esta celda completa. Si el topic contiene ensayos anteriores, delimita la captura actual: no uses datos viejos como si se acabaran de capturar.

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

## 3.3 JUPYTER · Guardar y verificar Parquet

Este bloque sobrescribe solo la carpeta de historial del ensayo. Comprueba que el conteo de ida y vuelta coincida. No lo ejecutes si quieres conservar un historial anterior sin reemplazarlo.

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

## 3.4 JUPYTER · Crear label y dividir cronológicamente

lead trae la temperatura de la fila siguiente. La última fila pierde su label y se elimina. El primer 80 % entrena y el último 20 % prueba: no hay randomSplit.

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

## 3.5 JUPYTER · Baseline de persistencia primero

Predice que la siguiente temperatura será igual a la actual. Anota el RMSE real de tu corrida antes de entrenar la regresión.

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

## 3.6 JUPYTER · Entrenar LinearRegression y comparar

Usa train para entrenar y el mismo test del baseline para evaluar. El examen no exige que gane la regresión; reporta honestamente el resultado. No se necesita Random Forest.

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

## 3.7 JUPYTER · Guardar y recargar el modelo

Se guarda el PipelineModel completo, incluyendo VectorAssembler. La verificación compara todas las predicciones antes y después de recargar.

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

El label es la lectura siguiente por posición. Si existen pausas o huecos, no
afirmes que cada pronóstico corresponde exactamente a un segundo futuro.
Antes de seguir, deben estar visibles el conteo Parquet, el corte temporal,
los dos RMSE y la confirmación del modelo recargado.

# 4. Inferencia en streaming · Pregunta 3

Mantén Wokwi y el puente activos. El modelo no se reentrena en streaming.
Se transforma cada lectura nueva con el modelo que acabas de recargar.

## 4.1 JUPYTER · Definir lectura del stream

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

## 4.2 JUPYTER · Iniciar foreachBatch

El intervalo de 5 segundos es el procesamiento por micro-lotes. Wokwi sigue
publicando cada segundo y cada evento produce su propia predicción.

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

No vuelvas a ejecutar el inicio si ya está activo. El primer micro-lote vacío es
normal; espera los siguientes. Deben aparecer filas con temperatura y
prediccionTemperaturaSiguiente. También se guardan en Parquet.

startingOffsets=latest aplica solo cuando no hay checkpoint previo. Con checkpoint,
Spark reanuda desde su avance. No borres checkpoints mientras la consulta esté activa.

# 5. Pushgateway y Prometheus · Pregunta 4

El Compose ya contiene Pushgateway, Prometheus y el scrape con honor_labels: true.
No necesitas editar YAML para agregar estos servicios.

## 5.1 JUPYTER · Comprobar acceso

```python
from urllib.request import urlopen
with urlopen("http://pushgateway:9091/-/ready", timeout=10) as respuesta:
    print("Pushgateway accesible. HTTP:", respuesta.status)
```

Esperado: HTTP 200. Este resultado solo prueba conectividad; todavía no publica
las dos métricas del modelo.

## 5.2 JUPYTER · Detener la consulta anterior

Ejecuta esta celda y espera a que termine antes de pasar a la siguiente.

```python
if consulta_predicciones.isActive:
    consulta_predicciones.stop()
print("Consulta anterior detenida")
```

## 5.3 JUPYTER · Iniciar streaming con publicación

Guarda todas las predicciones del micro-lote y publica el par real/predicción de
la última lectura. Reutiliza el checkpoint del paso anterior.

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

Espera un micro-lote con real=..., prediccion=... y Pushgateway HTTP=200.
El push usa los dos valores de una misma lectura. Grafana muestra ese último par,
no todos los eventos del micro-lote. Si un callback falla después de escribir y se
reintenta, append puede duplicar filas: no afirmes garantía exactamente-una-vez.

## 5.4 PROMETHEUS · Consultar ambas métricas

Abre http://localhost:49090. Copia una consulta por vez y pulsa Execute.

```promql
lambda26_ml_temperatura_real{job="lambda26_yurinscoaquira_ml"}
```

```promql
lambda26_ml_temperatura_prediccion_siguiente{job="lambda26_yurinscoaquira_ml"}
```

El número aparece al extremo derecho de la fila; las etiquetas instance y job
no son el valor. Si aún no aparecen, espera al menos 15 segundos: es el intervalo
de scrape configurado. Confirma que los valores cambian al mover Wokwi.

# 6. Grafana y demostración en vivo

## 6.1 GRAFANA · Abrir el tablero incluido

Abre http://localhost:43000 e inicia sesión con el usuario y contraseña de .env.
Ve a Dashboards → carpeta EXAMEN BIGDATA → EXAMEN BIGDATA - Yurins Coaquira.
El paquete ya provisiona Prometheus y el panel de dos series.

El tablero inicialmente estará vacío. Solo tendrá datos después de que el
notebook publique métricas. No se incluyen predicciones falsas ni resultados antiguos.

## 6.2 GRAFANA · Si quieres practicar creándolo manualmente

1. Dashboards → New → New dashboard → Add visualization.
2. Selecciona Prometheus (puede verse traducido como Prometeo).
3. Elige Time series / Series temporales.
4. Consulta A en Code / Código: temperatura real del paso anterior.
5. Add query / Agregar consulta. Consulta B en Código: predicción del paso anterior.
6. Run queries / Ejecutar consultas.
7. Título: Temperatura real y predicción siguiente.
8. Rango: Last 5 minutes / Últimos 5 minutos. Refresh: 5s.
9. Leyendas opcionales: Temperatura real y Predicción siguiente.
10. Guarda como Temperatura - Yurins Coaquira.

No necesitas dos paneles: el examen pide un panel con las dos series.
Las dos líneas pueden quedar casi superpuestas: el modelo es cercano a persistencia.

## 6.3 Prueba final del recorrido

1. Mantén el puente y la consulta Spark activos.
2. Cambia la temperatura del DHT22, por ejemplo de 26 a 30 °C.
3. Confirma el nuevo valor en el monitor serie de Wokwi.
4. En Kafka UI, pulsa Refresh y expande el nuevo mensaje con el mismo valor.
5. En Jupyter, muestra un micro-lote con esa lectura, predicción y HTTP 200.
6. Espera el scrape de Prometheus y muestra cómo se mueven ambas líneas en Grafana.
7. Guarda Jupyter con Ctrl + S y el tablero si hiciste cambios manuales.

No detengas los procesos antes de que el docente revise. Un gráfico plano no
demuestra que el pipeline esté vivo: Pushgateway conserva el último valor aunque
el productor se detenga. Por eso se exige mover Wokwi.

# 7. Qué resultados mostrar

| Pregunta | Evidencia en vivo | Puntos |
|---|---|---:|
| 1 | Wokwi publica cada segundo el contrato de temperatura | 2 |
| 1 | Puente, topic personal, key sensorId y mensajes Kafka | 3 |
| 2 | Parquet, conteo y duración mínima de captura | 2 |
| 2 | lead y división cronológica 80/20 | 2 |
| 2 | Baseline primero, RMSE regresión y modelo guardado | 2 |
| 3 | Modelo recargado e inferencia con foreachBatch | 4 |
| 4 | Publicación de ambas métricas por micro-lote | 2 |
| 4 | Prometheus devuelve valores de ambas métricas | 1 |
| 4 | Panel Time series con ambas series | 1 |
| 4 | Cambio en vivo desde Wokwi hasta Grafana | 1 |

El total posible es 20; la calificación depende de lo demostrado. El examen
compartido no exige otro PDF de informe. Esta guía es material de práctica.

## Resultados reales que obtuvimos en el ensayo anterior

- Historial: 392 lecturas válidas, 7,7493 minutos; Parquet releído con igual conteo.
- Temperatura histórica: mínimo 24 °C y máximo 38,4 °C.
- Supervisado: 391 filas. Entrenamiento: 312. Prueba: 79.
- RMSE persistencia: 1,7158236019 °C.
- RMSE LinearRegression: 1,7137848017 °C.
- Recarga del modelo: diferencia máxima 0,0 sobre 79 filas.
- Streaming: real 26 °C, predicción 25,9989467135 °C.
- Cambio: real 36 °C, predicción 35,9750849070 °C y HTTP 200.
- Prometheus y Grafana mostraron ambas series y el cambio.

Estos números son evidencia histórica del ensayo, no valores para copiar como
resultados de una captura nueva. La mejora de RMSE fue aproximadamente 0,12 %:
pequeña y limitada a este historial. No debe presentarse como una gran ventaja.

# 8. Soluciones rápidas

## Docker no conecta

Abre Docker Desktop y espera el motor. Después:

```cmd
docker ps
```

## Archivo vacío o programa termina sin imprimir

Guarda con Ctrl + S. Para comprobar un archivo en CMD usa type seguido de su ruta
entre comillas. Un archivo Python vacío puede compilar sin errores.

## Wokwi dice Hello, ESP32!

Reemplaza todo sketch.ino con el programa de esta guía. diagram.json contiene
el circuito, no el programa. Guarda y reinicia la simulación.

## Wokwi no conecta o deja de publicar

Se configuró Wokwi-GUEST sin contraseña y canal 6. Mantén la simulación visible.
Comprueba WiFi, NTP y MQTT en ese orden. Si la red o el broker público fallan,
identifica la etapa; no cambies contratos o nombres al azar.

## No se encuentra una librería .h

Verifica que las tres librerías estén instaladas en Library Manager. Que exista
libraries.txt no demuestra que la instalación se haya completado.

## Spark no resuelve kafka:9092

En este paquete todos los servicios comparten red. Revisa que Jupyter pertenezca
a este Compose y no al entorno lambda26 anterior abierto en otra pestaña.
Comprueba la conexión en Jupyter:

```python
import socket
with socket.create_connection(("kafka", 9092), timeout=10):
    print("Conexion con Kafka correcta")
```

No cambies kafka:9092 por localhost dentro de PySpark. En el ensayo original,
que usaba Compose separados, hizo falta conectar PySpark a lambda26-kafka-net;
esa corrección está explicada en GUIA-DETALLADA.md. No la apliques a ciegas aquí.

## Streaming no muestra nuevos datos

Comprueba Wokwi, puente y offsets nuevos en Kafka. En otra celda:

```python
print("Activa:", consulta_predicciones.isActive)
print("Estado:", consulta_predicciones.status)
print("Error:", consulta_predicciones.exception())
print("Ultimo progreso:", consulta_predicciones.lastProgress)
```

Un primer micro-lote vacío es normal. No ejecutes dos consultas simultáneas
sobre el mismo checkpoint. Detén la anterior antes de reemplazar su callback.

## Advertencias que vimos sin impedir el resultado

- WindowExec sin partición: orden global de una serie pequeña.
- Adaptive execution desactivado en streaming: esperado.
- regParam cero y bibliotecas nativas BLAS/LAPACK: el ajuste de esta corrida terminó
  y devolvió métricas. Si hay un traceback real, revísalo en lugar de ignorarlo.

## Grafana no tiene datos

Primero comprueba HTTP 200 del push y valores en Prometheus. Después selecciona
últimos 5 minutos y refresh 5s. La actualización del navegador no genera lecturas.

## Olvidé la contraseña de Grafana

En un volumen nuevo se usa la contraseña de .env. Si reutilizas un volumen con
otro administrador, cambiar .env no cambia la contraseña existente. Para restablecer
la del administrador de tu entorno, reemplaza la clave temporal de este ejemplo:

```cmd
docker compose exec grafana grafana cli --homepath /usr/share/grafana ^
  admin reset-admin-password "TU_CLAVE_TEMPORAL"
```

No publiques contraseñas reales en la guía ni en GitHub.

# 9. Cerrar después de la revisión

No cierres antes de demostrar el cambio en vivo. Después:

1. Guarda el cuaderno y el tablero.
2. Detén la simulación de Wokwi y deja terminar los mensajes pendientes.
3. En una celda nueva de Jupyter ejecuta:

```python
consulta_predicciones.stop()
print("Streaming detenido")
```

4. Si deseas comprobar la salida, ejecuta en otra celda después del cierre:

```python
spark.read.parquet(RUTA_PREDICCIONES).orderBy(
    F.desc("timestamp"), F.desc("offset")
).show(20, truncate=False)
```

5. Para evitar que Pushgateway conserve el último valor como si fuera fresco,
puedes retirar el grupo después de la demostración:

```python
peticion = urllib.request.Request(PUSHGATEWAY_URL, method="DELETE")
with urllib.request.urlopen(peticion, timeout=10) as respuesta:
    print("Grupo retirado:", respuesta.status)
```

6. En CMD, desde EXAMEN-BIGDATA:

```cmd
docker compose stop
```

Para reanudar servicios usa docker compose up -d. No uses down -v si quieres
conservar Kafka, Prometheus y Grafana. Los cuadernos, Parquet y modelos quedan en
notebooks/ del host y los datos generados están excluidos de Git.

Si reinicias el kernel debes recuperar las variables necesarias antes de inferir.
No vuelvas a guardar el historial ni a entrenar si tu intención es conservar la
corrida anterior; recarga el modelo existente y reconstruye las definiciones del
stream. Para otra captura independiente usa nuevas rutas de salida y checkpoint.

## Referencias de la práctica

Examen final práctico, variante 4: temperatura, y guías S03, S07, S10 y S11,
proporcionados por el estudiante. Se aplica la rúbrica del examen: sin añadir
Random Forest, APIs meteorológicas, microservicios ni paneles batch.

Repositorio: https://github.com/yurinscoaquira/AgroSmart-Puno
Rama: codex/examen-bigdata. Carpeta: EXAMEN-BIGDATA.
