"""Спільні налаштування Kafka для скриптів домашнього завдання."""

import os

from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
CLIENT_ID = os.getenv("KAFKA_CLIENT_ID", "goit-de-hw-05-yurii-kroitor")
SENSOR_TOPIC = "building_sensors_yurii_kroitor"
TEMPERATURE_ALERT_TOPIC = "temperature_alerts_yurii_kroitor"
HUMIDITY_ALERT_TOPIC = "humidity_alerts_yurii_kroitor"
TOPICS = (SENSOR_TOPIC, TEMPERATURE_ALERT_TOPIC, HUMIDITY_ALERT_TOPIC)

PARTITIONS = int(os.getenv("KAFKA_TOPIC_PARTITIONS", "1"))
REPLICATION_FACTOR = int(os.getenv("KAFKA_REPLICATION_FACTOR", "1"))
SENSOR_GROUP_ID = os.getenv("SENSOR_GROUP_ID", "sensor-alert-processor-yurii-kroitor")
ALERTS_GROUP_ID = os.getenv("ALERTS_GROUP_ID", "sensor-alerts-viewer-yurii-kroitor")
PRODUCER_INTERVAL_MIN = float(os.getenv("PRODUCER_INTERVAL_MIN", "1"))
PRODUCER_INTERVAL_MAX = float(os.getenv("PRODUCER_INTERVAL_MAX", "3"))