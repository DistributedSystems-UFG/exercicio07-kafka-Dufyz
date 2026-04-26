from kafka import KafkaConsumer, KafkaProducer
from const import *
import sys
import json
from datetime import datetime

consumer = KafkaConsumer(
    bootstrap_servers=[BROKER_ADDR + ':' + BROKER_PORT],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='consumer-producer-group',
    value_deserializer=lambda m: m.decode('utf-8')
)

producer = KafkaProducer(
    bootstrap_servers=[BROKER_ADDR + ':' + BROKER_PORT],
    value_serializer=lambda v: v.encode('utf-8')
)

try:
    topic1 = sys.argv[1]
    topic2 = sys.argv[2]
except:
    print('Usage: python3 consumer_producer.py <input_topic> <output_topic>')
    exit(1)

print(f'Starting consumer/producer bridge: {topic1} -> {topic2}')
print('Waiting for messages...\n')

consumer.subscribe([topic1])

message_count = 0
for msg in consumer:
    message_count += 1
    original_message = msg.value
    
    print(f'[RECEIVED from {topic1}] {original_message}')
    
    processed_message = {
        'original': original_message,
        'processed_at': datetime.now().isoformat(),
        'message_number': message_count,
        'transformation': original_message.upper(),
        'length': len(original_message)
    }
    
    processed_json = json.dumps(processed_message)
    
    print(f'[SENDING to {topic2}] {processed_json}')
    print('-' * 80)
    
    producer.send(topic2, value=processed_json)
    producer.flush()
