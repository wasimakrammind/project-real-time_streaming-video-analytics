"""Kafka producer: healthy 60s, impaired 90s, recovery 90s; repeat."""
import json
import os
import random
import time
from kafka import KafkaProducer
from streamscope.telemetry import Generator


def main():
    producer = KafkaProducer(bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP','localhost:9092'),
                             value_serializer=lambda e:json.dumps(e).encode(),acks='all',retries=10)
    generator = Generator(random.SystemRandom().randrange(2**32))
    start = time.monotonic()
    try:
        while True:
            now = time.time()
            incident = 60 <= (time.monotonic()-start)%240 < 150
            for _ in range(int(os.getenv('EVENT_RATE','60'))):
                event = generator.event(now,incident)
                producer.send('playback',key=event['session_id'].encode(),value=event)
            producer.flush(timeout=30)
            time.sleep(1)
    finally:
        producer.close(timeout=30)


if __name__ == '__main__':
    main()
