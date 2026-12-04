#!/usr/bin/env bash
for topic in telemetria-iot telemetria-bruta alertas-criticas; do
  docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --if-not-exists --topic "$topic"
done
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --list
