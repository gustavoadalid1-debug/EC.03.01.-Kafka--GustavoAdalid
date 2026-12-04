# EC.03.01 – Kafka

**Alumno:** Gustavo Adalid Catalán Carmen · **Matrícula:** 125052712
**Repositorio:** https://github.com/gustavoadalid1-debug/EC.03.01.-Kafka--GustavoAdalid

Solución de las tres actividades de Apache Kafka: enriquecimiento de datos en vuelo, pipeline de dos topics y análisis en tiempo real con Spark Structured Streaming. Todo corre en local con Kafka en modo KRaft (Docker), MongoDB y scripts en Python.

## Estructura

```
.
├── docker-compose.yml        # Kafka (KRaft) + MongoDB + Mongo Express
├── crear_topics.sh           # Crea los 3 topics usados en las actividades
├── requirements.txt          # kafka-python-ng, pymongo, pyspark
├── actividad1/
│   ├── productor_iot.py
│   └── consumidor_iot.py
├── actividad2/
│   ├── productor_sensor.py
│   ├── filtro_alertas.py
│   └── consumidor_mongodb.py
├── actividad3/
│   ├── spark_conteo.py
│   └── spark_ventana.py
└── capturas/                 # Evidencias para el PDF
```

## Qué hace cada script

### Actividad 1 – Enriquecimiento de Datos en Vuelo

| Script | Descripción |
|---|---|
| `productor_iot.py` | Simula 4 sensores de invernadero. Cada 2 segundos publica en el topic `telemetria-iot` un JSON mínimo con `sensor_id` (aleatorio entre S-01 y S-04) y `temperatura` (float aleatorio entre 15 y 38 °C). |
| `consumidor_iot.py` | Lee `telemetria-iot`, busca los metadatos del sensor en el diccionario `sensores_info` y agrega `ubicacion`, `responsable` y `timestamp` (momento de recepción, `datetime.now().isoformat()`). Guarda el documento enriquecido en MongoDB, base `kafka_iot`, colección `telemetria_enriquecida`. |

### Actividad 2 – Pipeline de Dos Topics

```
[productor_sensor.py] → telemetria-bruta → [filtro_alertas.py] → alertas-criticas (temp > 30 °C) → [consumidor_mongodb.py] → MongoDB: alertas_temperatura
```

| Script | Descripción |
|---|---|
| `productor_sensor.py` | Cada segundo publica en `telemetria-bruta` un JSON con `sensor_id`, `temperatura` (15–38 °C) y `timestamp`. Usa el `sensor_id` como key para conservar el orden por sensor. |
| `filtro_alertas.py` | Es consumidor y productor a la vez (`KafkaConsumer` + `KafkaProducer`). Lee `telemetria-bruta`; si `temperatura > 30` re-publica el mensaje en `alertas-criticas`, si no lo descarta sin guardarlo. |
| `consumidor_mongodb.py` | Lee únicamente `alertas-criticas` e inserta cada alerta en MongoDB, base `kafka_iot`, colección `alertas_temperatura`. |

### Actividad 3 – Análisis con Spark Structured Streaming

Requiere el pipeline de la Actividad 2 corriendo (al menos `productor_sensor.py` y `filtro_alertas.py`).

| Script | Descripción |
|---|---|
| `spark_conteo.py` | Se conecta a `alertas-criticas` con `format("kafka")`, deserializa `value` con `CAST(value AS STRING)` + `from_json` y calcula `groupBy("sensor_id").count()`. Imprime la tabla en consola cada 5 segundos con `outputMode("complete")`. |
| `spark_ventana.py` | Se conecta al mismo topic, convierte el `timestamp` del mensaje con `to_timestamp()` (tiempo del evento), aplica `withWatermark("30 seconds")` y una ventana deslizante `window(event_time, "30 seconds", "10 seconds")` para calcular la temperatura media (`temp_media`) por sensor. Imprime en consola cada 10 segundos con `outputMode("update")`. |

Los scripts de Spark descargan solos el conector `spark-sql-kafka-0-10_2.12` con la misma versión de PySpark instalada (equivalente a `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:<versión>`).

## Puesta en marcha (Fedora + VS Code)

### 1. Requisitos

```bash
sudo dnf install -y java-21-openjdk python3-pip git
sudo systemctl start docker
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk
export PATH=$JAVA_HOME/bin:$PATH
java -version
```

> Spark 3.5 no funciona con Java 24 o superior (Fedora trae Java 25 por defecto), por eso se fija `JAVA_HOME` a Java 21 en cada terminal donde corra Spark.

### 2. Entorno Python

```bash
git clone https://github.com/gustavoadalid1-debug/EC.03.01.-Kafka--GustavoAdalid.git
cd EC.03.01.-Kafka--GustavoAdalid
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 3. Levantar Kafka y MongoDB, y crear los topics

```bash
docker compose up -d
docker ps
./crear_topics.sh
```

Mongo Express queda en http://localhost:8081 para ver las colecciones desde el navegador.

### 4. Ejecutar cada actividad

En VS Code abre varias terminales (botón **Split Terminal**) y activa el venv en cada una con `source venv/bin/activate`.

**Actividad 1** (2 terminales)
```bash
python actividad1/consumidor_iot.py
python actividad1/productor_iot.py
```
Deja correr al menos 30 segundos (≈15 mensajes) y detén con `Ctrl+C`.

**Actividad 2** (3 terminales, en este orden)
```bash
python actividad2/consumidor_mongodb.py
python actividad2/filtro_alertas.py
python actividad2/productor_sensor.py
```

**Actividad 3** (con la Actividad 2 corriendo, 2 terminales más)
```bash
python actividad3/spark_conteo.py
python actividad3/spark_ventana.py
```
La primera vez tarda un poco porque descarga el conector de Kafka. `spark_ventana.py` empieza a mostrar resultados unos 10–20 segundos después de arrancar.

### 5. Verificar en MongoDB desde terminal

```bash
docker exec -it mongodb mongosh kafka_iot
```
```javascript
db.telemetria_enriquecida.countDocuments()
db.telemetria_enriquecida.find().limit(10)

db.alertas_temperatura.countDocuments()
db.alertas_temperatura.countDocuments({ temperatura: { $lte: 30 } })
db.alertas_temperatura.aggregate([{ $group: { _id: null, minima: { $min: "$temperatura" }, maxima: { $max: "$temperatura" } } }])
db.alertas_temperatura.find().limit(10)
```

### 6. Apagar

```bash
docker compose down        # conserva los datos
docker compose down -v     # borra también los volúmenes
```

## Capturas de evidencia

Guárdalas en `capturas/` con estos nombres y júntalas en un solo PDF con el link del repositorio al inicio.

| # | Archivo | Qué capturar | Dónde |
|---|---|---|---|
| 1 | `01_contenedores.png` | Salida de `docker ps` con `kafka-broker-1`, `mongodb` y `mongo-express` en estado *Up*, junto con la lista de topics de `./crear_topics.sh` | Terminal de VS Code |
| 2 | `02_act1_terminales.png` | Las 2 terminales lado a lado: productor enviando y consumidor imprimiendo "Guardado en MongoDB" con ubicación y responsable | VS Code con terminal dividida |
| 3 | `03_act1_mongodb.png` | **Entrega obligatoria.** Colección `telemetria_enriquecida` con al menos 10 documentos mostrando los 5 campos | Mongo Express (http://localhost:8081 → `kafka_iot` → `telemetria_enriquecida`) o `mongosh` con `countDocuments()` y `find().limit(10)` |
| 4 | `04_act2_terminales.png` | Las 3 terminales: productor, filtro (mostrando "ALERTA reenviada" y "Descartado") y consumidor MongoDB | VS Code con terminal dividida en 3 |
| 5 | `05_act2_mongodb.png` | **Entrega obligatoria.** Prueba de que solo hay registros > 30 °C: `countDocuments({temperatura: {$lte: 30}})` devolviendo `0`, el `aggregate` con la mínima > 30 y un `find().limit(10)` | `mongosh` (`docker exec -it mongodb mongosh kafka_iot`) |
| 6 | `06_act3_spark_conteo.png` | **Entrega obligatoria.** Dos batches seguidos (ej. `Batch: 3` y `Batch: 4`) de la tabla `sensor_id | count` con los conteos aumentando | Terminal donde corre `spark_conteo.py` |
| 7 | `07_act3_spark_ventana.png` | **Entrega obligatoria.** Tabla `window | sensor_id | temp_media` con ventanas de 30 s desplazadas cada 10 s | Terminal donde corre `spark_ventana.py` |

> En Fedora puedes capturar una zona con `Shift + Impr Pant` (GNOME). Para las capturas 6 y 7 conviene ampliar la terminal para que la tabla no se corte.
