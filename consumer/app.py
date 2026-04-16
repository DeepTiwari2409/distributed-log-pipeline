from consumer.kafka_consumer import consumer
from consumer.processor import process_message
from shared.init_db import init_db
from shared.logging import get_logger

logger = get_logger("consumer")


def main() -> None:
    logger.info("Initializing database")
    init_db()

    logger.info("Consumer service started")

    for message in consumer:
        try:
            logger.info(
                "Received message topic=%s partition=%s offset=%s key=%s",
                message.topic,
                message.partition,
                message.offset,
                message.key,
            )

            process_message(message.value)

            consumer.commit()
            logger.info(
                "Committed offset topic=%s partition=%s offset=%s",
                message.topic,
                message.partition,
                message.offset,
            )
        except Exception as exc:
            logger.exception(
                "Unexpected processing error for offset=%s: %s",
                message.offset,
                exc,
            )


if __name__ == "__main__":
    main()