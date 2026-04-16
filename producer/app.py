import random
import time
from collections import deque

from pydantic import ValidationError

from producer.generator import build_valid_event, build_malformed_event
from producer.kafka_producer import publish_raw_event
from shared.config import Config
from shared.logging import get_logger
from shared.schemas import RawLogEvent

logger = get_logger("producer")

RECENT_EVENTS = deque(maxlen=20)


def choose_event() -> dict:
    if random.random() < Config.PRODUCER_MALFORMED_PROBABILITY:
        return build_malformed_event()
    return build_valid_event()


def maybe_duplicate(event: dict) -> dict:
    if RECENT_EVENTS and random.random() < Config.PRODUCER_DUPLICATE_PROBABILITY:
        duplicated = random.choice(list(RECENT_EVENTS))
        logger.info("Publishing duplicate event event_id=%s", duplicated.get("event_id"))
        return duplicated
    return event


def publish_one_event() -> None:
    event = choose_event()
    event = maybe_duplicate(event)

    try:
        validated = RawLogEvent.model_validate(event)
        payload = validated.model_dump(mode="json")
        publish_raw_event(payload)
        RECENT_EVENTS.append(payload)
    except ValidationError as exc:
        logger.warning("Generated malformed event rejected by schema validation: %s | payload=%s", exc, event)


def main() -> None:
    logger.info("Producer service started with rate=%s events/sec", Config.PRODUCER_EVENT_RATE_PER_SEC)

    sleep_interval = 1 / max(Config.PRODUCER_EVENT_RATE_PER_SEC, 1)

    while True:
        events_to_send = 1

        if random.random() < Config.PRODUCER_BURST_PROBABILITY:
            events_to_send = Config.PRODUCER_BURST_SIZE
            logger.info("Burst mode activated count=%s", events_to_send)

        for _ in range(events_to_send):
            publish_one_event()

        time.sleep(sleep_interval)


if __name__ == "__main__":
    main()