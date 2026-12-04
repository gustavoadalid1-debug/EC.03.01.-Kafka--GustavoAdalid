from kafka import KafkaConsumer, KafkaProducer
import json

# Configuracion
UMBRAL = 30
consumer = KafkaConsumer(
    "telemetria-bruta",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-filtro",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
)
producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8") if k else None,
)

# Filtrado
print(f"Filtro iniciado. Reenviando a 'alertas-criticas' si temperatura > {UMBRAL}°C...")
try:
    for mensaje in consumer:
        datos = mensaje.value
        if datos["temperatura"] > UMBRAL:
            producer.send("alertas-criticas", key=mensaje.key, value=datos)
            print(f"ALERTA reenviada: {datos}")
        else:
            print(f"Descartado: {datos}")
except KeyboardInterrupt:
    print("Filtro detenido.")
finally:
    producer.flush()
    producer.close()
    consumer.close()
