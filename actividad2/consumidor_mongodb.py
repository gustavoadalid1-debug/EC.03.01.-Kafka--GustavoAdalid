from kafka import KafkaConsumer
from pymongo import MongoClient
import json

# Conexiones
consumer = KafkaConsumer(
    "alertas-criticas",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-mongodb",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)
coleccion = MongoClient("mongodb://localhost:27017/")["kafka_iot"]["alertas_temperatura"]

# Persistencia de alertas
print("Consumidor MongoDB iniciado. Esperando alertas criticas...")
try:
    for mensaje in consumer:
        datos = mensaje.value
        coleccion.insert_one(datos.copy())
        print(f"Alerta guardada: {datos}")
except KeyboardInterrupt:
    print("Consumidor detenido.")
finally:
    consumer.close()
