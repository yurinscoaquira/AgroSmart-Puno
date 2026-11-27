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
