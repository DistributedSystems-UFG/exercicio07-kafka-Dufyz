from kafka import KafkaConsumer
from const import *
import sys
import json

consumer = KafkaConsumer(
    bootstrap_servers=[BROKER_ADDR + ':' + BROKER_PORT],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='consumer2-group',
    value_deserializer=lambda m: m.decode('utf-8')
)

try:
    topic = sys.argv[1]
except:
    print('Usage: python3 consumer2.py <topic_name>')
    exit(1)

print(f'Consumer listening on topic: {topic}')
print('Waiting for processed messages...\n')

consumer.subscribe([topic])

message_count = 0
for msg in consumer:
    message_count += 1
    try:
        data = json.loads(msg.value)
        print(f'=== Message #{message_count} ===')
        print(f'Original message: {data.get("original")}')
        print(f'Processed at: {data.get("processed_at")}')
        print(f'Transformation: {data.get("transformation")}')
        print(f'Message length: {data.get("length")}')
        print(f'Message number: {data.get("message_number")}')
        print('-' * 80)
    except json.JSONDecodeError:
        print(f'Raw message: {msg.value}')
        print('-' * 80)
