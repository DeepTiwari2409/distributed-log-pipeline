from pydantic import ValidationError

from alerting.aggregator import AlertAggregator
from alerting.repository import persist_alert
from alerting.rules import validate_alert_signal
from shared.config import Config
from shared.init_db import init_db
from shared.kafka import build_kafka_consumer
from shared.logging import get_logger

logger = get_logger("alerting")

consumer = build_kafka_consumer(
    topic=Config.KAFKA_ALERT_TOPIC,
    group_id="log-pipeline-alerting-group",
)

aggregator = AlertAggregator()


def main() -> None:
    logger.info("Initializing database")
    init_db()

    logger.info(
        "Alerting service started window=%s threshold=%s cooldown=%s",
        Config.ALERT_WINDOW_SECONDS,
        Config.ALERT_THRESHOLD_COUNT,
        Config.ALERT_COOLDOWN_SECONDS,
    )

    for message in consumer:
        try:
            logger.info(
                "Received alert signal topic=%s partition=%s offset=%s key=%s",
                message.topic,
                message.partition,
                message.offset,
                message.key,
            )

            try:
                event = validate_alert_signal(message.value)
            except ValidationError as exc:
                logger.warning("Invalid alert signal ignored: %s payload=%s", exc, message.value)
                consumer.commit()
                continue

            alert = aggregator.record(event)

            if alert is None:
                logger.info(
                    "No alert triggered source_service=%s anomaly_type=%s",
                    event.source_service,
                    event.anomaly_type,
                )
            else:
                alert_id = persist_alert(**alert)
                logger.warning(
                    "ALERT TRIGGERED alert_id=%s source_service=%s anomaly_type=%s observed_count=%s threshold=%s",
                    alert_id,
                    alert["source_service"],
                    alert["anomaly_type"],
                    alert["observed_count"],
                    alert["threshold"],
                )

            consumer.commit()
            logger.info(
                "Committed alerting offset topic=%s partition=%s offset=%s",
                message.topic,
                message.partition,
                message.offset,
            )
        except Exception as exc:
            logger.exception(
                "Unexpected alerting error for offset=%s: %s",
                message.offset,
                exc,
            )


if __name__ == "__main__":
    main()