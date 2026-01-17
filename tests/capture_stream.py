
import os
import json
from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

def capture_stream():
    
    # Configuration
    conf = {
        'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
        'group.id': 'capture-stream-group',
        'auto.offset.reset': 'earliest'
    }
    
    topic = os.getenv('KAFKA_TOPIC', 'payment-transactions')
    output_file = 'data/streamed_samples.txt'
    
    # Create directory if not exists
    os.makedirs('data', exist_ok=True)
    
    consumer = Consumer(conf)
    consumer.subscribe([topic])
    
    print(f"Listening to topic '{topic}'...")
    print(f"Saving samples to '{output_file}'...")
    
    try:
        with open(output_file, 'w') as f:
            count = 0
            while count < 20:  # Capture 20 samples
                msg = consumer.poll(1.0)
                
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        print(msg.error())
                        break
                
                # Decode message
                data = msg.value().decode('utf-8')
                formatted_data = json.dumps(json.loads(data), indent=2)
                
                # Write to file and print
                f.write(f"--- Sample {count + 1} ---\n")
                f.write(formatted_data + "\n\n")
                print(f"Captured sample {count + 1}")
                
                count += 1
                
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        print("Done.")

if __name__ == "__main__":
    capture_stream()
