# Kafka IoT Sensor Data Pipeline

A complete end-to-end Kafka pipeline that simulates IoT sensor data collection and processing using Docker, Python, and Kafka UI for monitoring.

## 🎯 Project Overview

This project demonstrates a real-world IoT data streaming scenario where multiple sensor types (temperature, humidity, motion, air quality, light) send data to a Kafka cluster for real-time processing.

### Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   IoT Sensors   │───▶│  Kafka Cluster  │───▶│   Consumers     │
│   (Producer)    │    │  3 Brokers      │    │   (Processor)   │
│                 │    │  3 Partitions   │    │                 │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                              │
                       ┌─────────────────┐
                       │   Kafka UI      │
                       │  (Monitoring)   │
                       └─────────────────┘
```

## 🚀 Quick Start

### 1. Clone and Setup

```bash
git clone <your-repo-url>
cd kafka-iot-pipeline
```

### 2. Start Kafka Cluster

```bash
# Start Kafka cluster with 3 brokers
docker-compose up -d

# Verify all services are running
docker-compose ps
```

### 3. Create Kafka Topic

```bash
# Create topic with 3 partitions and replication factor 3
docker exec kafka1 kafka-topics \
  --bootstrap-server kafka1:19092 \
  --create \
  --topic iot-sensor-data \
  --partitions 3 \
  --replication-factor 3

# Verify topic creation
docker exec kafka1 kafka-topics \
  --bootstrap-server kafka1:19092 \
  --describe \
  --topic iot-sensor-data
```

### 4. Install Python Dependencies

```bash
pip install kafka-python-ng==2.2.2 faker==21.0.0
```

### 5. Start Producer (IoT Data Generator)

```bash
# Generate 200 sensor messages
python producer.py --messages 200

# Or run continuously
python producer.py --continuous --interval 1
```

### 6. Start Consumer

```bash
# Fast processing mode
python consumer.py --group iot-consumer-group

# Verbose mode with detailed output
python consumer.py --verbose --group iot-consumer-group

# Custom batch size for better performance
python consumer.py --batch-size 100 --group iot-consumer-group
```

### 7. Monitor with Kafka UI

Open your browser and go to: **http://localhost:8080**

- View topics and partitions
- Monitor message flow
- Check consumer lag
- Browse message content

## 📋 Prerequisites

- **Docker & Docker Compose**: Latest version
- **Python 3.8+**: With pip installed
- **Available Ports**: 9092, 9093, 9094 (Kafka), 8080 (Kafka UI)

## 🏗️ Project Structure

```
kafka-iot-pipeline/
├── docker-compose.yml          # Kafka cluster setup
├── producer.py                 # IoT sensor data generator
├── consumer.py                 # Optimized message consumer
├── requirements.txt            # Python dependencies
├── README.md                   # This file
└── logs/                       # Kafka logs (auto-created)
```

## 🔧 Configuration

### Docker Compose Services

- **kafka1, kafka2, kafka3**: Kafka brokers (ports 9092-9094)
- **zookeeper**: Coordination service
- **kafka-ui**: Web interface for monitoring (port 8080)

### Topic Configuration

- **Name**: `iot-sensor-data`
- **Partitions**: 3
- **Replication Factor**: 3
- **Serialization**: JSON

### Sensor Data Types

The producer generates realistic data for 5 sensor types:

1. **Temperature Sensors**
   - Temperature (Celsius/Fahrenheit)
   - Heat Index
   - Battery Level

2. **Humidity Sensors**
   - Humidity Percentage
   - Dew Point
   - Battery Level

3. **Motion Sensors**
   - Motion Detection (Boolean)
   - Confidence Score
   - Movement Intensity

4. **Air Quality Sensors**
   - PM2.5, PM10 levels
   - CO2 concentration (ppm)
   - TVOC levels (ppb)

5. **Light Sensors**
   - Illuminance (lux)
   - UV Index
   - Daylight Detection

## 📊 Usage Examples

### Producer Options

```bash
# Send specific number of messages
python producer.py --messages 500

# Continuous mode with custom interval
python producer.py --continuous --interval 2

# Custom topic
python producer.py --topic my-sensors --messages 100
```

### Consumer Options

```bash
# Basic consumption
python consumer.py

# Verbose mode with detailed formatting
python consumer.py --verbose

# Custom consumer group and batch size
python consumer.py --group my-group --batch-size 50

# Different topic
python consumer.py --topic my-sensors
```

### Performance Testing

```bash
# Generate 1000 messages quickly
python producer.py --messages 1000

# Consume with high throughput
python consumer.py --batch-size 100 --group perf-test
```

## 🔍 Monitoring and Verification

### 1. Kafka UI Dashboard

Access **http://localhost:8080** to:
- View real-time message flow
- Check partition distribution
- Monitor consumer groups
- Browse message content

### 2. Command Line Tools

```bash
# List all topics
docker exec kafka1 kafka-topics --bootstrap-server kafka1:19092 --list

# Check consumer groups
docker exec kafka1 kafka-consumer-groups \
  --bootstrap-server kafka1:19092 \
  --list

# View consumer group details
docker exec kafka1 kafka-consumer-groups \
  --bootstrap-server kafka1:19092 \
  --describe \
  --group iot-consumer-group

# Check topic details
docker exec kafka1 kafka-topics \
  --bootstrap-server kafka1:19092 \
  --describe \
  --topic iot-sensor-data
```

### 3. Message Verification

```bash
# Consume messages from beginning (one-time check)
docker exec kafka1 kafka-console-consumer \
  --bootstrap-server kafka1:19092 \
  --topic iot-sensor-data \
  --from-beginning \
  --max-messages 10
```

## ⚡ Performance Optimization

### Consumer Performance

The optimized consumer includes:
- **Batch Processing**: Processes messages in configurable batches
- **Compact Output**: Fast mode with single-line summaries
- **Efficient Polling**: Optimized Kafka settings for throughput
- **Progress Tracking**: Real-time processing statistics

### Expected Performance

- **Small Dataset (200 messages)**: 2-5 seconds
- **Medium Dataset (1000 messages)**: 8-15 seconds  
- **Large Dataset (10000+ messages)**: 1-2 minutes

## 🛠️ Troubleshooting

### Common Issues

1. **Consumer not receiving messages**
   ```bash
   # Use different consumer group
   python consumer.py --group new-group-name
   ```

2. **Port conflicts**
   ```bash
   # Check if ports are in use
   netstat -an | grep 9092
   
   # Stop conflicting services
   docker-compose down
   ```

3. **Slow consumer performance**
   ```bash
   # Use larger batch size
   python consumer.py --batch-size 100
   
   # Use fast mode (default)
   python consumer.py  # instead of --verbose
   ```

4. **Topic doesn't exist**
   ```bash
   # Recreate topic
   docker exec kafka1 kafka-topics \
     --bootstrap-server kafka1:19092 \
     --create \
     --topic iot-sensor-data \
     --partitions 3 \
     --replication-factor 3
   ```

### Verification Steps

```bash
# 1. Check Docker services
docker-compose ps

# 2. Verify Kafka brokers
docker exec kafka1 kafka-broker-api-versions --bootstrap-server kafka1:19092

# 3. List topics
docker exec kafka1 kafka-topics --bootstrap-server kafka1:19092 --list

# 4. Check topic configuration
docker exec kafka1 kafka-topics \
  --bootstrap-server kafka1:19092 \
  --describe \
  --topic iot-sensor-data
```

## 📈 Scaling Considerations

### Horizontal Scaling

- **Add more partitions**: For higher throughput
- **Multiple consumer instances**: Same group for load balancing
- **Additional brokers**: Increase cluster size

### Vertical Scaling

- **Increase batch size**: Better throughput
- **Tune JVM settings**: For Kafka brokers
- **Optimize serialization**: Consider Avro for large datasets

## 🔒 Security Notes

This setup is for **development/testing only**. For production:

- Enable SSL/TLS encryption
- Configure SASL authentication  
- Set up proper network security
- Use secrets management
- Enable audit logging

## 📝 Dependencies

```txt
kafka-python-ng==2.2.2
faker==21.0.0
```

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🆘 Support

If you encounter issues:

1. Check the [Troubleshooting](#troubleshooting) section
2. Verify all prerequisites are installed
3. Check Docker container logs: `docker-compose logs kafka1`
4. Open an issue with detailed error messages

---

**Happy Streaming! 🚀**