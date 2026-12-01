"""Відображення температурних і вологісних сповіщень у реальному часі."""

import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any

from kafka import KafkaConsumer

from config import (
    ALERTS_GROUP_ID,
    BOOTSTRAP_SERVERS,
    CLIENT_ID,
    HUMIDITY_ALERT_TOPIC,
    TEMPERATURE_ALERT_TOPIC,
)


def format_alert(topic: str, alert: dict[str, Any]) -> str:
    received_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    return (
        f"\n{'=' * 58}\n"
        f"Топік: {topic}\n"
        f"Час отримання (UTC): {received_at}\n"
        f"Час показника: {alert.get('timestamp', 'невідомо')}\n"
        f"Датчик: {alert.get('sensor_id', 'невідомо')}\n"
        f"Температура: {alert.get('temperature', 'невідомо')} °C\n"
        f"Вологість: {alert.get('humidity', 'невідомо')}%\n"
        f"Попередження: {alert.get('alert', 'текст відсутній')}\n"
        f"{'=' * 58}"
    )


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s: %(message)s",
        stream=sys.stdout,
        force=True,
    )
    logging.getLogger("kafka").setLevel(logging.CRITICAL)
    topics = (TEMPERATURE_ALERT_TOPIC, HUMIDITY_ALERT_TOPIC)
    consumer_group_id = f"{ALERTS_GROUP_ID}-console-reader"
    consumer = KafkaConsumer(
        *topics,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        client_id=f"{CLIENT_ID}-alerts-viewer",
        group_id=consumer_group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )

    logging.info(
        "Консюмер слухає топіки: %s (група %s). Для зупинки натисніть Ctrl+C.",
        ", ".join(topics),
        consumer_group_id,
    )
    try:
        for message in consumer:
            try:
                alert = json.loads(message.value.decode("utf-8"))
                if not isinstance(alert, dict):
                    raise ValueError("Очікувався JSON-об'єкт.")
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
                logging.error("Некоректне сповіщення у %s: %s", message.topic, error)
                continue

            print(format_alert(message.topic, alert), flush=True)
    except KeyboardInterrupt:
        logging.info("Консюмер сповіщень зупиняється.")
    finally:
        consumer.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        logging.basicConfig(level=logging.ERROR, format="%(asctime)s %(levelname)s: %(message)s")
        logging.error("Помилка читання сповіщень: %s", error)
        raise SystemExit(1) from error