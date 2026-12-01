"""Генератор повідомлень від одного датчика."""

import json
import logging
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

from config import (
    BOOTSTRAP_SERVERS,
    CLIENT_ID,
    PRODUCER_INTERVAL_MAX,
    PRODUCER_INTERVAL_MIN,
    SENSOR_TOPIC,
)


def main() -> None:
    if PRODUCER_INTERVAL_MIN <= 0 or PRODUCER_INTERVAL_MAX < PRODUCER_INTERVAL_MIN:
        raise ValueError("Інтервал надсилання має бути додатним, а максимум не меншим за мінімум.")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
    logging.getLogger("kafka").setLevel(logging.CRITICAL)
    sensor_id = random.randint(100_000, 999_999)
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        client_id=f"{CLIENT_ID}-sensor-{sensor_id}",
        key_serializer=lambda key: str(key).encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=5,
    )

    logging.info("Датчик %s запущено. Для зупинки натисніть Ctrl+C.", sensor_id)
    try:
        while True:
            reading = {
                "sensor_id": sensor_id,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "temperature": round(random.uniform(25, 45), 2),
                "humidity": round(random.uniform(15, 85), 2),
            }
            producer.send(SENSOR_TOPIC, key=sensor_id, value=reading).get(timeout=10)
            logging.info("Надіслано показник: %s", json.dumps(reading, ensure_ascii=False))
            time.sleep(random.uniform(PRODUCER_INTERVAL_MIN, PRODUCER_INTERVAL_MAX))
    except KeyboardInterrupt:
        logging.info("Датчик %s зупиняється.", sensor_id)
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        logging.basicConfig(level=logging.ERROR, format="%(asctime)s %(levelname)s: %(message)s")
        logging.error("Помилка роботи датчика: %s", error)
        raise SystemExit(1) from error