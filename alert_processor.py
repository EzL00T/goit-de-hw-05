"""Оброблення показників і надсилання попереджень у відповідні топіки."""

import json
import logging
from typing import Any

from kafka import KafkaConsumer, KafkaProducer

from config import (
    BOOTSTRAP_SERVERS,
    CLIENT_ID,
    HUMIDITY_ALERT_TOPIC,
    SENSOR_GROUP_ID,
    SENSOR_TOPIC,
    TEMPERATURE_ALERT_TOPIC,
)


def create_alert(reading: dict[str, Any], alert_text: str) -> dict[str, Any]:
    return {
        "sensor_id": reading["sensor_id"],
        "temperature": reading["temperature"],
        "humidity": reading["humidity"],
        "timestamp": reading["timestamp"],
        "alert": alert_text,
    }


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
    logging.getLogger("kafka").setLevel(logging.CRITICAL)
    consumer = KafkaConsumer(
        SENSOR_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        client_id=f"{CLIENT_ID}-processor",
        group_id=SENSOR_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        client_id=f"{CLIENT_ID}-alert-producer",
        key_serializer=lambda key: str(key).encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=5,
    )

    logging.info("Обробник слухає топік %s. Для зупинки натисніть Ctrl+C.", SENSOR_TOPIC)
    try:
        for message in consumer:
            try:
                reading = json.loads(message.value.decode("utf-8"))
                sensor_id = int(reading["sensor_id"])
                temperature = float(reading["temperature"])
                humidity = float(reading["humidity"])
                timestamp = str(reading["timestamp"])
            except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
                logging.error("Некоректне повідомлення у %s: %s", SENSOR_TOPIC, error)
                consumer.commit()
                continue

            logging.info("Отримано показник: %s", json.dumps(reading, ensure_ascii=False))
            alerts: list[tuple[str, dict[str, Any]]] = []

            if temperature > 40:
                alerts.append(
                    (
                        TEMPERATURE_ALERT_TOPIC,
                        create_alert(
                            {"sensor_id": sensor_id, "temperature": temperature, "humidity": humidity, "timestamp": timestamp},
                            "Перевищено поріг температури 40°C.",
                        ),
                    )
                )
            if humidity < 20 or humidity > 80:
                alerts.append(
                    (
                        HUMIDITY_ALERT_TOPIC,
                        create_alert(
                            {"sensor_id": sensor_id, "temperature": temperature, "humidity": humidity, "timestamp": timestamp},
                            "Вологість вийшла за допустимі рамки 20–80%.",
                        ),
                    )
                )

            for topic, alert in alerts:
                producer.send(topic, key=sensor_id, value=alert).get(timeout=10)
                logging.warning("Надіслано сповіщення у %s: %s", topic, json.dumps(alert, ensure_ascii=False))

            producer.flush(timeout=10)
            consumer.commit()
    except KeyboardInterrupt:
        logging.info("Обробник зупиняється.")
    finally:
        consumer.close()
        producer.close(timeout=10)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        logging.basicConfig(level=logging.ERROR, format="%(asctime)s %(levelname)s: %(message)s")
        logging.error("Помилка оброблення потоку: %s", error)
        raise SystemExit(1) from error