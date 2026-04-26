#!/usr/bin/env python3
from kafka import KafkaConsumer
from const import *
import sys

print(f'Connecting to Kafka at {BROKER_ADDR}:{BROKER_PORT}')
print('Creating consumer...')

consumer = KafkaConsumer(
    'topic1',
    bootstrap_servers=[BROKER_ADDR + ':' + BROKER_PORT],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='test-group',
    value_deserializer=lambda m: m.decode('utf-8'),
    consumer_timeout_ms=5000
)

print('Subscribed to topic1, waiting for messages...\n')

count = 0
for msg in consumer:
    count += 1
    print(f'Message {count}: {msg.value}')
    if count >= 5:
        break

print(f'\n✓ Received {count} messages successfully!')
consumer.close()
