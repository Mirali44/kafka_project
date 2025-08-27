#!/usr/bin/env python3

import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer
from faker import Faker

class IoTSensorProducer:
    def __init__(self, bootstrap_servers=['localhost:9092', 'localhost:9093', 'localhost:9094']):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda x: json.dumps(x).encode('utf-8'),
            key_serializer=lambda x: str(x).encode('utf-8') if x else None,
            acks='all',  # Wait for all replicas to acknowledge
            retries=3,
            max_in_flight_requests_per_connection=1
        )
        self.fake = Faker()
        self.sensor_locations = [
            "Building-A-Floor-1", "Building-A-Floor-2", "Building-A-Floor-3",
            "Building-B-Floor-1", "Building-B-Floor-2", "Building-C-Floor-1",
            "Parking-Lot", "Main-Entrance", "Server-Room"
        ]
        
    def generate_sensor_data(self):
        """Generate realistic IoT sensor data"""
        sensor_id = f"sensor_{random.randint(1, 20):03d}"
        location = random.choice(self.sensor_locations)
        
        # Generate different types of sensor readings
        sensor_types = ['temperature', 'humidity', 'motion', 'air_quality', 'light']
        sensor_type = random.choice(sensor_types)
        
        base_data = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "sensor_id": sensor_id,
            "location": location,
            "sensor_type": sensor_type,
            "device_model": f"IOT-{random.choice(['TEMP', 'HUM', 'MOT', 'AIR', 'LUX'])}-{random.randint(100, 999)}",
            "battery_level": round(random.uniform(20, 100), 1),
            "signal_strength": random.randint(-90, -30)  # dBm
        }
        
        # Add sensor-specific readings
        if sensor_type == 'temperature':
            base_data.update({
                "temperature_celsius": round(random.uniform(18, 28), 2),
                "temperature_fahrenheit": round(random.uniform(64, 82), 2),
                "heat_index": round(random.uniform(65, 85), 2)
            })
        elif sensor_type == 'humidity':
            base_data.update({
                "humidity_percent": round(random.uniform(30, 70), 2),
                "dew_point": round(random.uniform(10, 20), 2)
            })
        elif sensor_type == 'motion':
            base_data.update({
                "motion_detected": random.choice([True, False]),
                "confidence": round(random.uniform(0.7, 1.0), 3),
                "movement_intensity": random.choice(['low', 'medium', 'high'])
            })
        elif sensor_type == 'air_quality':
            base_data.update({
                "pm25": round(random.uniform(5, 50), 2),  # PM2.5 in µg/m³
                "pm10": round(random.uniform(10, 80), 2),  # PM10 in µg/m³
                "co2_ppm": random.randint(400, 1200),
                "tvoc_ppb": random.randint(50, 500)  # Total Volatile Organic Compounds
            })
        elif sensor_type == 'light':
            base_data.update({
                "lux": random.randint(50, 2000),
                "uv_index": round(random.uniform(0, 10), 1),
                "is_daylight": random.choice([True, False])
            })
            
        return base_data
    
    def send_data(self, topic='iot-sensor-data', num_messages=100, delay=1):
        """Send sensor data to Kafka topic"""
        print(f"Starting to send {num_messages} messages to topic '{topic}'...")
        
        try:
            for i in range(num_messages):
                # Generate sensor data
                sensor_data = self.generate_sensor_data()
                
                # Use sensor_id as key for partitioning
                key = sensor_data['sensor_id']
                
                # Send to Kafka
                future = self.producer.send(topic, key=key, value=sensor_data)
                
                # Optional: Wait for the send to complete and print result
                try:
                    record_metadata = future.get(timeout=10)
                    print(f"Message {i+1}: Sent to topic={record_metadata.topic}, "
                          f"partition={record_metadata.partition}, offset={record_metadata.offset}")
                    print(f"  Data: {sensor_data['sensor_type']} from {sensor_data['location']}")
                except Exception as e:
                    print(f"Failed to send message {i+1}: {e}")
                
                time.sleep(delay)
                
        except KeyboardInterrupt:
            print("\nStopping producer...")
        finally:
            self.producer.flush()
            self.producer.close()
            print("Producer closed.")

def main():
    producer = IoTSensorProducer()
    
    # Send messages continuously (you can adjust parameters)
    try:
        # Send messages in a continuous loop without recreating producer
        message_count = 1
        while True:
            # Generate sensor data
            sensor_data = producer.generate_sensor_data()
            
            # Use sensor_id as key for partitioning
            key = sensor_data['sensor_id']
            
            # Send to Kafka
            future = producer.producer.send('iot-sensor-data', key=key, value=sensor_data)
            
            # Wait for the send to complete and print result
            try:
                record_metadata = future.get(timeout=10)
                print(f"Message {message_count}: Sent to topic={record_metadata.topic}, "
                      f"partition={record_metadata.partition}, offset={record_metadata.offset}")
                print(f"  Data: {sensor_data['sensor_type']} from {sensor_data['location']}")
            except Exception as e:
                print(f"Failed to send message {message_count}: {e}")
            
            message_count += 1
            time.sleep(2)  # Send every 2 seconds
            
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.producer.flush()
        producer.producer.close()
        print("Producer closed.")

if __name__ == "__main__":
    main()