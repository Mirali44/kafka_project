#!/bin/bash

# Wait for Kafka to be ready
echo "Waiting for Kafka to be ready..."
sleep 30

# Create the topic with 3 partitions and replication factor 3
docker exec -it kafka1 kafka-topics \
    --create \
    --topic iot-sensor-data \
    --bootstrap-server kafka1:29092,kafka2:29093,kafka3:29094 \
    --partitions 3 \
    --replication-factor 3

# Verify the topic was created
echo "Verifying topic creation..."
docker exec -it kafka1 kafka-topics \
    --list \
    --bootstrap-server kafka1:29092,kafka2:29093,kafka3:29094

# Show topic details
echo "Topic details:"
docker exec -it kafka1 kafka-topics \
    --describe \
    --topic iot-sensor-data \
    --bootstrap-server kafka1:29092,kafka2:29093,kafka3:29094