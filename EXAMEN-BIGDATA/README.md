# EXAMEN BIGDATA — AgroSmart-Puno

## Guías listas para usar

- [Máquina nueva con Docker y navegador](GUIA-MAQUINA-NUEVA.md): descarga ZIP sin instalar Git, carpetas y ejecución paso a paso.
- [PDF para máquina nueva](GUIA-MAQUINA-NUEVA.pdf): instrucciones y códigos completos.
- [Guía para copiar y pegar](GUIA-COPIAR-PEGAR.md): pasos completos de CMD, Wokwi, Jupyter, Prometheus y Grafana.
- [Descargar la guía en PDF](GUIA-COPIAR-PEGAR.pdf): la misma guía, con texto seleccionable.
- [Guía detallada del ensayo original](GUIA-DETALLADA.md): referencia de la corrida en lambda26 y sus resultados.

Paquete de práctica del flujo de temperatura, dentro de la rama del proyecto
AgroSmart-Puno. Material de ensayo previo: el examen compartido prohíbe IA;
utiliza archivos y apuntes durante la evaluación solo si el docente lo permite.

## Qué contiene

- Los mismos componentes del ensayo reunidos en un Compose para facilitar el arranque.
- Topic personal y puente MQTT iniciados automáticamente.
- Cuaderno limpio con las celdas comprobadas, sin resultados antiguos ni errores acumulados.
- Circuito, firmware y librerías Wokwi.
- Prometheus y tablero Grafana provisionados con los nombres del examen.
- GUIA-DETALLADA.md: explicación, resultados reales del ensayo y diagnóstico.

## Arranque desde un clon nuevo (CMD)

Necesitas Git, Docker Desktop con contenedores Linux, internet y acceso a Wokwi.
El primer arranque descarga imágenes y construye PySpark: no es instantáneo.

```cmd
git clone --branch codex/examen-bigdata --single-branch https://github.com/yurinscoaquira/AgroSmart-Puno.git AgroSmart-EXAMEN-BIGDATA
cd AgroSmart-EXAMEN-BIGDATA\EXAMEN-BIGDATA
copy .env.example .env
notepad .env
```

Elige tu token y contraseña en `.env`, guarda y continúa:

```cmd
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
docker compose logs --tail 20 puente
```

`crear-topic` debe terminar con código 0; es un inicializador, no un servicio
permanente. El puente espera conexión MQTT. Todos los contenedores están en la
misma red Compose; no hace falta `docker network connect`.

**No ejecutes este paquete al mismo tiempo que el entorno lambda26 original con
los mismos puertos.** En esta laptop conviene seguir con el entorno original
durante la demostración; el paquete sirve para reproducirlo después. Para probar
ambos simultáneamente, cambia TODOS los puertos host de `.env` a puertos libres
y utiliza esos nuevos números al abrir el navegador. No borres contenedores o
volúmenes del proyecto original.

## Lo que todavía debes hacer manualmente

1. En Wokwi crea un ESP32 y copia los tres archivos de `wokwi/`.
2. Agrega las librerías en Library Manager, guarda e inicia la simulación.
3. Mantén Wokwi visible. Mueve suavemente la temperatura durante la captura.
4. Verifica mensajes y key en Kafka UI: http://localhost:48085.
5. Abre http://localhost:4488 con tu token y el cuaderno de `notebooks/`.
6. Ejecuta las celdas EN ORDEN y por separado: no uses Ejecutar todo.
7. Acumula y verifica 5–10 minutos antes de guardar el historial.
8. Entrena, evalúa, guarda y recarga el modelo; después inicia el streaming.
9. Comprueba Prometheus en http://localhost:49090 y Grafana en
   http://localhost:43000 con tu usuario y contraseña de `.env`.
10. En Grafana abre la carpeta EXAMEN BIGDATA y el tablero de temperatura.
11. Mueve Wokwi y confirma el cambio en Kafka, Jupyter y Grafana.

El tablero NO tiene datos al desplegar: necesita las publicaciones del notebook.
No se incluyen Parquet ni modelos entrenados antiguos. El ensayo debe capturar
sus propias lecturas y obtener sus propios RMSE.

## Diferencia entre las dos instrucciones de arranque

Este README es para el paquete autónomo de la rama: `docker compose ...` desde
EXAMEN-BIGDATA. La GUIA-DETALLADA documenta el ensayo original en lambda26:
`docker compose -f kafka/compose.yml ...`, etc. No mezcles ambos entornos.
Las celdas, contratos, topic y métricas son los mismos.

## Persistencia y cierre

Cuaderno, Parquet y modelo quedan en `notebooks/` del host. Kafka, Prometheus y
Grafana usan volúmenes Docker. Los archivos de datos están excluidos de Git.
Detén la consulta Spark y Wokwi al terminar la revisión y luego:

```cmd
docker compose stop
```

Para reanudar: `docker compose up -d`. No uses `down -v` si quieres conservar
datos. Al reiniciar el kernel tendrás que restablecer variables y cargar el
modelo; no sobrescribas el historial sin intención.

## Límites de la preparación

Los componentes y celdas se comprobaron en el ensayo original. Este nuevo
empaquetado necesita una comprobación de arranque en un entorno con puertos
libres antes de considerarlo validado de punta a punta. Docker no inicia Wokwi
ni ejecuta automáticamente las celdas y la demostración del examen.
