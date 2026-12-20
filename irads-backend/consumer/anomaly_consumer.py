import asyncio
import base64
import json
import logging
import os

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from dotenv import load_dotenv
from pydantic import ValidationError
from backend.models.anomaly import AnomalyCreate

from consumer.db_writer import create_pool, insert_anomaly
from backend.services.anomaly_confirmation import process_raw_anomaly

load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092",
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "raw_anomaly_events",
)

KAFKA_GROUP_ID = os.getenv(
    "KAFKA_GROUP_ID",
    "irads-anomaly-consumer",
)

KAFKA_DLQ_TOPIC = os.getenv(
    "KAFKA_DLQ_TOPIC",
    f"{KAFKA_TOPIC}_dlq",
)

MAX_DB_RETRIES = 5
INITIAL_RETRY_DELAY_SECONDS = 1


async def write_with_retry(pool, event: dict) -> bool:
    """Retry transient database failures with exponential backoff."""

    for attempt in range(MAX_DB_RETRIES):
        try:
            return await insert_anomaly(pool, event)

        except Exception:
            if attempt == MAX_DB_RETRIES - 1:
                logger.exception(
                    "Database write failed after %s attempts. Event ID: %s",
                    MAX_DB_RETRIES,
                    event.get("id"),
                )
                raise

            delay = INITIAL_RETRY_DELAY_SECONDS * (2**attempt)

            logger.warning(
                "Database write failed. Attempt %s/%s; retrying in %s seconds.",
                attempt + 1,
                MAX_DB_RETRIES,
                delay,
                exc_info=True,
            )

            await asyncio.sleep(delay)

    raise RuntimeError("Unexpected retry-loop termination")


def decode_event(payload):
    """Decode and validate Kafka data using the API schema."""

    if not isinstance(payload, bytes):
        raise ValueError("Kafka payload must contain bytes")

    event = json.loads(payload.decode("utf-8"))

    if not isinstance(event, dict):
        raise ValueError("Kafka message must contain a JSON object")

    validated = AnomalyCreate.model_validate(event)

    return validated.model_dump(mode="json")


async def commit_message(consumer, message):
    await consumer.commit(
        {
            TopicPartition(message.topic, message.partition):
                message.offset + 1
        }
    )


async def publish_dead_letter(producer, message, error):
    """Preserve malformed data before advancing its offset."""

    payload = message.value

    record = {
        "source_topic": message.topic,
        "source_partition": message.partition,
        "source_offset": message.offset,
        "source_timestamp": message.timestamp,
        "error_type": type(error).__name__,
        "payload_base64": (
            base64.b64encode(payload).decode("ascii")
            if payload is not None
            else None
        ),
    }

    key = (
        f"{message.topic}:"
        f"{message.partition}:"
        f"{message.offset}"
    ).encode("utf-8")

    await producer.send_and_wait(
        KAFKA_DLQ_TOPIC,
        value=json.dumps(record).encode("utf-8"),
        key=key,
    )


async def process_message(consumer, producer, pool, message):
    """Process one event without skipping infrastructure failures."""

    try:
        event = decode_event(message.value)

    except (UnicodeDecodeError, ValueError, ValidationError) as exc:

        await publish_dead_letter(
            producer, message, exc
        )

        await commit_message(consumer, message)

        logger.warning(
            "Invalid event quarantined. Partition=%s Offset=%s Error=%s",
            message.partition,
            message.offset,
            type(exc).__name__,
        )

        return "dead_letter"

    event_id = event["id"]

    await write_with_retry(pool, event)

    await process_raw_anomaly(pool, event_id)

    await commit_message(consumer, message)

    logger.info(
        "Event processed. Event ID=%s Partition=%s Offset=%s",
        event_id,
        message.partition,
        message.offset,
    )

    return "processed"


async def consume():

    if KAFKA_DLQ_TOPIC == KAFKA_TOPIC:
        raise RuntimeError("DLQ and source topic must differ")

    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )

    producer = None
    pool = None

    try:
        pool = await create_pool()

        producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            acks="all",
            enable_idempotence=True,
        )

        await producer.start()

        await consumer.start()

        logger.info(
            "Kafka consumer started. Topic=%s Group=%s DLQ=%s",
            KAFKA_TOPIC,
            KAFKA_GROUP_ID,
            KAFKA_DLQ_TOPIC,
        )

        async for message in consumer:

            await process_message(
                consumer,
                producer,
                pool,
                message,
            )

    except asyncio.CancelledError:
        logger.info("Consumer cancellation requested.")
        raise

    except Exception:
        logger.exception(
            "Kafka consumer stopped because of an error."
        )
        raise

    finally:
        try:
            await consumer.stop()
        finally:
            try:
                if producer is not None:
                    await producer.stop()
            finally:
                if pool is not None:
                    await pool.close()

        logger.info("Kafka consumer resources closed.")


if __name__ == "__main__":
    try:
        asyncio.run(consume())
    except KeyboardInterrupt:
        logger.info("Consumer stopped by user.")