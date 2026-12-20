from __future__ import annotations

import re
from enum import Enum
from uuid import UUID

from pydantic import BaseModel, Field, ConfigDict, field_validator


class AnomalyType(str, Enum):
    POTHOLE = "POTHOLE"
    SPEED_BREAKER = "SPEED_BREAKER"


class AnomalyCreate(BaseModel):
    model_config = ConfigDict(allow_inf_nan=False)

    id: str
    type: AnomalyType
    confidence: float = Field(..., ge=0.0, le=1.0, strict=True)
    latitude: float = Field(..., ge=-90.0, le=90.0, strict=True)
    longitude: float = Field(..., ge=-180.0, le=180.0, strict=True)
    gps_accuracy_m: float = Field(..., ge=0.0, strict=True)
    speed_kmh: float = Field(..., ge=0.0, le=200.0, strict=True)
    raw_z_peak: float = Field(..., ge=-20.0, le=20.0, strict=True)
    device_id_hash: str = Field(
        ...,
        min_length=64,
        max_length=64
    )
    detected_at_ms: int = Field(..., ge=0, strict=True)

    @field_validator("id")
    @classmethod
    def validate_uuid_v4(cls, value: str) -> str:
        try:
            parsed = UUID(value)
        except ValueError as exc:
            raise ValueError("id must be a valid UUID string") from exc

        if parsed.version != 4:
            raise ValueError("id must be a UUID v4 string")

        return value

    @field_validator("device_id_hash")
    @classmethod
    def validate_device_id_hash(cls, value: str) -> str:
        if re.fullmatch(r"[0-9a-fA-F]{64}", value) is None:
            raise ValueError(
                "device_id_hash must be a 64-character hexadecimal SHA-256 hash"
            )

        return value


class AnomalyReceived(BaseModel):
    id: str
    status: str = "received"


class HealthStatus(BaseModel):
    postgres: str
    kafka: str
    redis: str


class ErrorResponse(BaseModel):
    detail: str
