import base64
import json

from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from aiokafka import TopicPartition
from consumer import anomaly_consumer as ac


@pytest.fixture
def valid_event():
    return {
        "id": str(uuid4()),
        "type": "POTHOLE",
        "confidence": 0.95,
        "latitude": 0.12345,
        "longitude": 0.12345,
        "gps_accuracy_m": 5.0,
        "speed_kmh": 30.0,
        "raw_z_peak": 4.5,
        "device_id_hash": "a" * 64,
        "detected_at_ms": 1756700000000,
    }


def make_message(payload):
    return SimpleNamespace(
        topic="raw_anomaly_events",
        partition=1,
        offset=42,
        timestamp=1756700000000,
        value=payload,
    )


def test_valid_event_decoding(valid_event):
    payload = json.dumps(valid_event).encode("utf-8")

    assert ac.decode_event(payload) == valid_event


@pytest.mark.parametrize(
    "payload",
    [
        b"{invalid-json",
        b"\xff\xfe",
        b"[]",
        b"null",
        b"{}",
        b"",
        None,
    ],
)
def test_malformed_payload_rejected(payload):
    with pytest.raises(ValueError):
        ac.decode_event(payload)


@pytest.mark.parametrize(
    "field,value",
    [
        ("id", "invalid-uuid"),
        ("confidence", 1.5),
        ("confidence", True),
        ("confidence", "0.95"),
        ("latitude", 95),
        ("longitude", 190),
        ("gps_accuracy_m", -1),
        ("speed_kmh", 250),
        ("raw_z_peak", 25),
        ("device_id_hash", "g" * 64),
        ("detected_at_ms", -1),
        ("detected_at_ms", True),
        ("type", "UNKNOWN"),
    ],
)
def test_invalid_schema_rejected(
    valid_event, field, value
):
    valid_event[field] = value

    payload = json.dumps(valid_event).encode("utf-8")

    with pytest.raises(ValueError):
        ac.decode_event(payload)


@pytest.mark.asyncio
async def test_valid_event_processing(
    monkeypatch, valid_event
):
    order = []

    async def write(pool, event):
        order.append("database")
        return True

    async def confirm(pool, event_id):
        order.append("confirmation")

    async def commit(offsets):
        order.append("commit")

    monkeypatch.setattr(ac, "write_with_retry", write)

    monkeypatch.setattr(
        ac, "process_raw_anomaly", confirm
    )

    consumer = SimpleNamespace(
        commit=AsyncMock(side_effect=commit)
    )

    producer = SimpleNamespace(
        send_and_wait=AsyncMock()
    )

    message = make_message(
        json.dumps(valid_event).encode("utf-8")
    )

    result = await ac.process_message(
        consumer, producer, object(), message
    )

    assert result == "processed"

    assert order == [
        "database", "confirmation", "commit"
    ]

    producer.send_and_wait.assert_not_awaited()

    consumer.commit.assert_awaited_once_with(
        {
            TopicPartition(
                message.topic, message.partition
            ): 43
        }
    )


@pytest.mark.asyncio
async def test_malformed_event_quarantined(
    monkeypatch
):
    order = []

    async def publish(*args, **kwargs):
        order.append("dlq")

    async def commit(offsets):
        order.append("commit")

    write = AsyncMock()
    confirm = AsyncMock()

    monkeypatch.setattr(ac, "write_with_retry", write)

    monkeypatch.setattr(
        ac, "process_raw_anomaly", confirm
    )

    producer = SimpleNamespace(
        send_and_wait=AsyncMock(side_effect=publish)
    )

    consumer = SimpleNamespace(
        commit=AsyncMock(side_effect=commit)
    )

    payload = b"\xff\xfe"

    message = make_message(payload)

    result = await ac.process_message(
        consumer, producer, object(), message
    )

    assert result == "dead_letter"
    assert order == ["dlq", "commit"]

    write.assert_not_awaited()
    confirm.assert_not_awaited()

    args = producer.send_and_wait.call_args.args
    kwargs = producer.send_and_wait.call_args.kwargs

    assert args[0] == ac.KAFKA_DLQ_TOPIC

    record = json.loads(kwargs["value"])

    assert record["source_topic"] == message.topic
    assert record["source_partition"] == 1
    assert record["source_offset"] == 42
    assert record["error_type"] == "UnicodeDecodeError"

    assert base64.b64decode(
        record["payload_base64"]
    ) == payload

    assert kwargs["key"] == b"raw_anomaly_events:1:42"

    consumer.commit.assert_awaited_once_with(
        {TopicPartition(message.topic, 1): 43}
    )


@pytest.mark.asyncio
async def test_dlq_failure_prevents_commit(
    monkeypatch
):
    write = AsyncMock()

    monkeypatch.setattr(
        ac, "write_with_retry", write
    )

    consumer = SimpleNamespace(commit=AsyncMock())

    producer = SimpleNamespace(
        send_and_wait=AsyncMock(
            side_effect=RuntimeError("Kafka unavailable")
        )
    )

    with pytest.raises(RuntimeError):
        await ac.process_message(
            consumer,
            producer,
            object(),
            make_message(b"{invalid"),
        )

    consumer.commit.assert_not_awaited()
    write.assert_not_awaited()


@pytest.mark.asyncio
async def test_database_failure_prevents_commit(
    monkeypatch, valid_event
):
    write = AsyncMock(
        side_effect=RuntimeError("Database unavailable")
    )

    confirm = AsyncMock()

    monkeypatch.setattr(ac, "write_with_retry", write)

    monkeypatch.setattr(
        ac, "process_raw_anomaly", confirm
    )

    consumer = SimpleNamespace(commit=AsyncMock())

    producer = SimpleNamespace(
        send_and_wait=AsyncMock()
    )

    message = make_message(
        json.dumps(valid_event).encode("utf-8")
    )

    with pytest.raises(RuntimeError):
        await ac.process_message(
            consumer, producer, object(), message
        )

    consumer.commit.assert_not_awaited()
    producer.send_and_wait.assert_not_awaited()
    confirm.assert_not_awaited()


@pytest.mark.asyncio
async def test_confirmation_failure_prevents_commit(
    monkeypatch, valid_event
):
    monkeypatch.setattr(
        ac, "write_with_retry",
        AsyncMock(return_value=True)
    )

    monkeypatch.setattr(
        ac, "process_raw_anomaly",
        AsyncMock(
            side_effect=RuntimeError("Confirmation failed")
        )
    )

    consumer = SimpleNamespace(commit=AsyncMock())

    producer = SimpleNamespace(
        send_and_wait=AsyncMock()
    )

    message = make_message(
        json.dumps(valid_event).encode("utf-8")
    )

    with pytest.raises(RuntimeError):
        await ac.process_message(
            consumer, producer, object(), message
        )

    consumer.commit.assert_not_awaited()
    producer.send_and_wait.assert_not_awaited()


@pytest.mark.asyncio
async def test_database_retry_recovers(
    monkeypatch, valid_event
):
    insert = AsyncMock(
        side_effect=[
            RuntimeError("Temporary failure"),
            True,
        ]
    )

    sleep = AsyncMock()

    monkeypatch.setattr(ac, "insert_anomaly", insert)
    monkeypatch.setattr(ac.asyncio, "sleep", sleep)

    assert await ac.write_with_retry(
        object(), valid_event
    ) is True

    assert insert.await_count == 2

    sleep.assert_awaited_once_with(1)


@pytest.mark.asyncio
async def test_database_retry_exhaustion(
    monkeypatch, valid_event
):
    insert = AsyncMock(
        side_effect=RuntimeError("Database unavailable")
    )

    sleep = AsyncMock()

    monkeypatch.setattr(ac, "insert_anomaly", insert)
    monkeypatch.setattr(ac.asyncio, "sleep", sleep)

    with pytest.raises(RuntimeError):
        await ac.write_with_retry(
            object(), valid_event
        )

    assert insert.await_count == 5

    assert [
        call.args[0]
        for call in sleep.await_args_list
    ] == [1, 2, 4, 8]
