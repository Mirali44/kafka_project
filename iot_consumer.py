#!/usr/bin/env python3

import json
import signal
import sys
try:
    from kafka import KafkaConsumer
except ImportError:
    from kafka_python_ng import KafkaConsumer
import time

class IoTSensorConsumer:
    def __init__(self, topic='iot-sensor-data', 
                 bootstrap_servers=['localhost:9092', 'localhost:9093', 'localhost:9094'],
                 consumer_group='iot-consumer-group',
                 verbose=False,
                 batch_size=50):
        self.topic = topic
        self.running = True
        self.verbose = verbose
        self.batch_size = batch_size
        
        # Set up signal handler for graceful shutdown
        signal.signal(signal.SIGINT, self.signal_handler)
        
        # Optimize for kafka-python-ng
        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=consumer_group,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            auto_commit_interval_ms=5000,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda m: m.decode('utf-8') if m else None,
            consumer_timeout_ms=5000,
            max_poll_records=batch_size,
            session_timeout_ms=30000,  # kafka-python-ng specific
            heartbeat_interval_ms=3000,  # kafka-python-ng specific
            request_timeout_ms=305000    # kafka-python-ng specific
        )
        
        print(f"Consumer initialized for topic: {topic}")
        print(f"Consumer group: {consumer_group}")
        print(f"Bootstrap servers: {bootstrap_servers}")
        print(f"Batch size: {batch_size}")
        print(f"Verbose mode: {verbose}")
        
    def signal_handler(self, signum, frame):
        print("\nReceived interrupt signal. Shutting down gracefully...")
        self.running = False
        
    def format_sensor_data_compact(self, data):
        """Compact format for faster processing"""
        timestamp = data.get('timestamp', 'N/A')
        sensor_id = data.get('sensor_id', 'N/A')
        location = data.get('location', 'N/A')
        sensor_type = data.get('sensor_type', 'N/A')
        battery = data.get('battery_level', 'N/A')
        
        # Create a compact single-line format
        parts = [
            f"[{timestamp}]",
            f"ID:{sensor_id}",
            f"LOC:{location}",
            f"TYPE:{sensor_type}",
            f"BAT:{battery}%"
        ]
        
        # Add sensor-specific data compactly
        if sensor_type == 'temperature':
            temp_c = data.get('temperature_celsius', 'N/A')
            temp_f = data.get('temperature_fahrenheit', 'N/A')
            parts.append(f"TEMP:{temp_c}°C({temp_f}°F)")
        elif sensor_type == 'humidity':
            humidity = data.get('humidity_percent', 'N/A')
            parts.append(f"HUM:{humidity}%")
        elif sensor_type == 'motion':
            motion = data.get('motion_detected', 'N/A')
            confidence = data.get('confidence', 'N/A')
            parts.append(f"MOTION:{'Y' if motion else 'N'}({confidence})")
        elif sensor_type == 'air_quality':
            pm25 = data.get('pm25', 'N/A')
            co2 = data.get('co2_ppm', 'N/A')
            parts.append(f"PM2.5:{pm25} CO2:{co2}")
        elif sensor_type == 'light':
            lux = data.get('lux', 'N/A')
            uv = data.get('uv_index', 'N/A')
            parts.append(f"LUX:{lux} UV:{uv}")
        
        return " | ".join(parts)
    
    def format_sensor_data_detailed(self, data):
        """Detailed format (original) for verbose mode"""
        timestamp = data.get('timestamp', 'N/A')
        sensor_id = data.get('sensor_id', 'N/A')
        location = data.get('location', 'N/A')
        sensor_type = data.get('sensor_type', 'N/A')
        battery = data.get('battery_level', 'N/A')
        
        output = [
            f"┌─ Sensor Reading ─────────────────────────────",
            f"│ Timestamp: {timestamp}",
            f"│ Sensor ID: {sensor_id}",
            f"│ Location:  {location}",
            f"│ Type:      {sensor_type}",
            f"│ Battery:   {battery}%",
        ]
        
        # Add sensor-specific data
        if sensor_type == 'temperature':
            temp_c = data.get('temperature_celsius', 'N/A')
            temp_f = data.get('temperature_fahrenheit', 'N/A')
            heat_idx = data.get('heat_index', 'N/A')
            output.extend([
                f"│ Temperature: {temp_c}°C ({temp_f}°F)",
                f"│ Heat Index:  {heat_idx}°F"
            ])
        elif sensor_type == 'humidity':
            humidity = data.get('humidity_percent', 'N/A')
            dew_point = data.get('dew_point', 'N/A')
            output.extend([
                f"│ Humidity:   {humidity}%",
                f"│ Dew Point:  {dew_point}°C"
            ])
        elif sensor_type == 'motion':
            motion = data.get('motion_detected', 'N/A')
            confidence = data.get('confidence', 'N/A')
            intensity = data.get('movement_intensity', 'N/A')
            output.extend([
                f"│ Motion:     {'DETECTED' if motion else 'NONE'}",
                f"│ Confidence: {confidence}",
                f"│ Intensity:  {intensity}"
            ])
        elif sensor_type == 'air_quality':
            pm25 = data.get('pm25', 'N/A')
            pm10 = data.get('pm10', 'N/A')
            co2 = data.get('co2_ppm', 'N/A')
            tvoc = data.get('tvoc_ppb', 'N/A')
            output.extend([
                f"│ PM2.5:      {pm25} µg/m³",
                f"│ PM10:       {pm10} µg/m³",
                f"│ CO2:        {co2} ppm",
                f"│ TVOC:       {tvoc} ppb"
            ])
        elif sensor_type == 'light':
            lux = data.get('lux', 'N/A')
            uv = data.get('uv_index', 'N/A')
            daylight = data.get('is_daylight', 'N/A')
            output.extend([
                f"│ Illuminance: {lux} lux",
                f"│ UV Index:    {uv}",
                f"│ Daylight:    {'YES' if daylight else 'NO'}"
            ])
        
        signal_strength = data.get('signal_strength', 'N/A')
        output.append(f"│ Signal:    {signal_strength} dBm")
        output.append("└──────────────────────────────────────────────")
        
        return "\n".join(output)
    
    def process_batch(self, messages, batch_num):
        """Process a batch of messages efficiently"""
        batch_start = time.time()
        
        for i, message in enumerate(messages):
            try:
                if self.verbose:
                    # Detailed output for verbose mode
                    print(f"\n📡 Message #{message.offset} (Batch {batch_num}, Item {i+1})")
                    print(f"Partition: {message.partition}, Key: {message.key}")
                    formatted_data = self.format_sensor_data_detailed(message.value)
                    print(formatted_data)
                else:
                    # Compact output for fast processing
                    formatted_data = self.format_sensor_data_compact(message.value)
                    print(f"MSG#{message.offset}: {formatted_data}")
                    
            except Exception as e:
                print(f"Error processing message {message.offset}: {e}")
                if self.verbose:
                    print(f"Raw message: {message.value}")
        
        batch_time = time.time() - batch_start
        print(f"📊 Batch {batch_num}: {len(messages)} messages processed in {batch_time:.2f}s")
        return len(messages)
    
    def consume_messages(self):
        """Start consuming messages from Kafka with batch processing"""
        print("Starting to consume messages. Press Ctrl+C to stop.")
        if not self.verbose:
            print("Running in fast mode (use --verbose for detailed output)")
        print("─" * 80)
        
        message_count = 0
        batch_count = 0
        start_time = time.time()
        
        try:
            while self.running:
                # Poll for messages with longer timeout for batch processing
                message_batch = self.consumer.poll(timeout_ms=2000)
                
                if message_batch:
                    # Process all partitions in this poll
                    all_messages = []
                    for topic_partition, messages in message_batch.items():
                        all_messages.extend(messages)
                    
                    if all_messages:
                        batch_count += 1
                        batch_size = self.process_batch(all_messages, batch_count)
                        message_count += batch_size
                        
                        # Show progress every few batches
                        if batch_count % 5 == 0 or not self.verbose:
                            elapsed = time.time() - start_time
                            rate = message_count / elapsed if elapsed > 0 else 0
                            print(f"🚀 Progress: {message_count} messages, {rate:.1f} msg/sec")
                            
                else:
                    # No messages available, check if we should continue
                    if message_count > 0:
                        print("⏳ No more messages available, waiting...")
                        time.sleep(1)
                    
        except KeyboardInterrupt:
            print("\n⏹️  Stopped by user")
        except Exception as e:
            print(f"❌ Error consuming messages: {e}")
        finally:
            elapsed = time.time() - start_time
            rate = message_count / elapsed if elapsed > 0 else 0
            print(f"\n📈 Final Stats:")
            print(f"   Messages processed: {message_count}")
            print(f"   Time elapsed: {elapsed:.2f} seconds")
            print(f"   Average rate: {rate:.1f} messages/second")
            print(f"   Batches processed: {batch_count}")
            
            self.consumer.close()
            print("✅ Consumer closed.")

def main():
    import argparse
    
    parser = argparse.ArgumentParser(description='IoT Sensor Data Consumer')
    parser.add_argument('--topic', default='iot-sensor-data', help='Kafka topic name')
    parser.add_argument('--group', default='iot-consumer-group', help='Consumer group ID')
    parser.add_argument('--verbose', action='store_true', help='Enable verbose output')
    parser.add_argument('--batch-size', type=int, default=50, help='Batch size for processing')
    
    args = parser.parse_args()
    
    print("🚀 Starting Optimized IoT Sensor Data Consumer")
    print(f"Topic: {args.topic}")
    print(f"Consumer Group: {args.group}")
    print(f"Batch Size: {args.batch_size}")
    print(f"Mode: {'Verbose' if args.verbose else 'Fast'}")
    print("─" * 80)
    
    consumer = IoTSensorConsumer(
        topic=args.topic, 
        consumer_group=args.group,
        verbose=args.verbose,
        batch_size=args.batch_size
    )
    consumer.consume_messages()

if __name__ == "__main__":
    main()