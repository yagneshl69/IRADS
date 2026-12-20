import time
import uuid

import pytest
from pydantic import ValidationError

from backend.models.anomaly import AnomalyCreate


@pytest.fixture
def valid_event():
    return {
        "id": str(uuid.uuid4()),
        "type": "POTHOLE",
        "confidence": 0.95,
        "latitude": 0.12345,
        "longitude": 0.12345,
        "gps_accuracy_m": 5.0,
        "speed_kmh": 30.0,
        "raw_z_peak": 4.5,
        "device_id_hash": "a" * 64,
        "detected_at_ms": int(time.time() * 1000)
    }


def test_valid_event(valid_event):
    model = AnomalyCreate.model_validate(valid_event)
    assert model.id == valid_event["id"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("id", "invalid-id"),
        ("id", str(uuid.uuid1())),
        ("device_id_hash", "abc"),
        ("device_id_hash", "z" * 64),
        ("device_id_hash", "+" + "a" * 63),
        ("device_id_hash", " " + "a" * 63),
        ("device_id_hash", "a" * 31 + "_" + "a" * 32),
        ("confidence", 1.5),
        ("latitude", 95),
        ("longitude", 190),
        ("gps_accuracy_m", -1),
        ("gps_accuracy_m", float("inf")),
        ("gps_accuracy_m", float("nan")),
        ("speed_kmh", 250),
        ("raw_z_peak", 25),
        ("type", "UNKNOWN"),
        ("detected_at_ms", -1),
        ("confidence", True),
        ("detected_at_ms", True),
        ("latitude", True),
        ("longitude", False),
        ("gps_accuracy_m", True),
        ("speed_kmh", True),
        ("raw_z_peak", False),
        ("detected_at_ms", 1.5),
    ]
)
def test_invalid_event(valid_event, field, value):
    valid_event[field] = value

    with pytest.raises(ValidationError):
        AnomalyCreate.model_validate(valid_event)


def test_integer_sensor_values(valid_event):
    valid_event["speed_kmh"] = 30
    valid_event["gps_accuracy_m"] = 5

    model = AnomalyCreate.model_validate(valid_event)

    assert model.speed_kmh == 30.0
    assert model.gps_accuracy_m == 5.0


def test_confidence_boundary(valid_event):
    for confidence in (0.0, 1.0):
        valid_event["confidence"] = confidence
        model = AnomalyCreate.model_validate(valid_event)
        assert model.confidence == confidence
