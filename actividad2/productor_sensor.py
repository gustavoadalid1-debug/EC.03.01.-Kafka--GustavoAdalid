from kafka import KafkaProducer
from datetime import datetime
import json
import random
import time

# Configuracion
producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)
TOPIC = "telemetria-bruta"
SENSORES = ["S-01", "S-02", "S-03", "S-04"]

# Envio de telemetria
print("Productor de sensores iniciado. Enviando a 'telemetria-bruta'...")
try:
    while True:
        sensor = random.choice(SENSORES)
        mensaje = {
            "sensor_id": sensor,
            "temperatura": round(random.uniform(15, 38), 1),
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }
        producer.send(TOPIC, key=sensor, value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(1)
except KeyboardInterrupt:
    print("Productor detenido.")
finally:
    producer.flush()
    producer.close()
