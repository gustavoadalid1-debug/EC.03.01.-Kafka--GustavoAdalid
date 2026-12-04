from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import json

# Metadatos de los sensores
sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

# Conexiones
consumer = KafkaConsumer(
    "telemetria-iot",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-enriquecimiento",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)
coleccion = MongoClient("mongodb://localhost:27017/")["kafka_iot"]["telemetria_enriquecida"]

# Enriquecimiento y persistencia
print("Consumidor IoT iniciado. Esperando mensajes...")
try:
    for mensaje in consumer:
        datos = mensaje.value
        info = sensores_info.get(datos["sensor_id"])
        if info is None:
            print(f"Sensor desconocido, descartado: {datos}")
            continue
        documento = {
            "sensor_id": datos["sensor_id"],
            "temperatura": datos["temperatura"],
            "ubicacion": info["ubicacion"],
            "responsable": info["responsable"],
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }
        coleccion.insert_one(documento.copy())
        print(f"Guardado en MongoDB: {documento}")
except KeyboardInterrupt:
    print("Consumidor detenido.")
finally:
    consumer.close()
