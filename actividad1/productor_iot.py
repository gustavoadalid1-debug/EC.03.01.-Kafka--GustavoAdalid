from kafka import KafkaProducer
import json
import random
import time

# Configuracion
producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)
TOPIC = "telemetria-iot"
SENSORES = ["S-01", "S-02", "S-03", "S-04"]

# Envio de telemetria
print("Productor IoT iniciado. Enviando a 'telemetria-iot'...")
try:
    while True:
        mensaje = {
            "sensor_id": random.choice(SENSORES),
            "temperatura": round(random.uniform(15, 38), 1),
        }
        producer.send(TOPIC, value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(2)
except KeyboardInterrupt:
    print("Productor detenido.")
finally:
    producer.flush()
    producer.close()
