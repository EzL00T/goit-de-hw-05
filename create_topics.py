"""Створення топіків для даних датчиків і сповіщень."""

import logging

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from config import BOOTSTRAP_SERVERS, CLIENT_ID, PARTITIONS, REPLICATION_FACTOR, TOPICS


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
    logging.getLogger("kafka").setLevel(logging.CRITICAL)
    admin = KafkaAdminClient(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        client_id=CLIENT_ID,
    )

    try:
        existing_topics = set(admin.list_topics())
        topics_to_create = [
            NewTopic(
                name=topic,
                num_partitions=PARTITIONS,
                replication_factor=REPLICATION_FACTOR,
            )
            for topic in TOPICS
            if topic not in existing_topics
        ]

        if topics_to_create:
            try:
                admin.create_topics(new_topics=topics_to_create, validate_only=False)
            except TopicAlreadyExistsError:
                logging.info("Топік уже створюється іншим процесом; перевіряю його наявність.")

            created_topics = set(admin.list_topics())
            missing_topics = set(TOPICS) - created_topics
            if missing_topics:
                raise RuntimeError(f"Не створено топіки: {', '.join(sorted(missing_topics))}")
            for topic in topics_to_create:
                logging.info("Топік готовий: %s", topic)
        else:
            logging.info("Усі потрібні топіки вже існують.")

        print("Топіки домашнього завдання:")
        [print(topic) for topic in sorted(admin.list_topics()) if "yurii_kroitor" in topic]
    finally:
        admin.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        logging.error("Не вдалося створити топіки: %s", error)
        raise SystemExit(1) from error