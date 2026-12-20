import os
import secrets

import pytest

from dotenv import load_dotenv
from fastapi import HTTPException

load_dotenv(".env", override=True)

expected = {
    "DB_HOST": "127.0.0.1",
    "DB_PORT": "15433",
    "DB_NAME": "irads_portfolio",
    "DB_USER": "irads_local",
    "KAFKA_BOOTSTRAP_SERVERS": "127.0.0.1:19092",
    "REDIS_HOST": "127.0.0.1",
    "REDIS_PORT": "16379"
}

for key, value in expected.items():
    if os.environ.get(key) != value:
        raise RuntimeError(f"Isolation check failed: {key}")

from backend.auth.jwt import get_jwt_secret
from backend.routers.dev_auth import jwt_secret


INVALID_SECRETS = [
    pytest.param(None, id="missing"),
    pytest.param("", id="empty"),
    pytest.param("x" * 8, id="short-8"),
    pytest.param("x" * 31, id="short-31")
]


@pytest.mark.parametrize("value", INVALID_SECRETS)
def test_verification_rejects_invalid_secret(
    monkeypatch, value
):
    if value is None:
        monkeypatch.delenv(
            "JWT_SECRET", raising=False
        )
    else:
        monkeypatch.setenv("JWT_SECRET", value)

    with pytest.raises(RuntimeError):
        get_jwt_secret()


@pytest.mark.parametrize("value", INVALID_SECRETS)
def test_issuance_rejects_invalid_secret(
    monkeypatch, value
):
    if value is None:
        monkeypatch.delenv(
            "JWT_SECRET", raising=False
        )
    else:
        monkeypatch.setenv("JWT_SECRET", value)

    with pytest.raises(HTTPException) as error:
        jwt_secret()

    assert error.value.status_code in (500, 503), (
        f"Unexpected HTTP status: "
        f"{error.value.status_code}"
    )


@pytest.mark.parametrize("length", [32, 64])
@pytest.mark.parametrize(
    "function",
    [get_jwt_secret, jwt_secret],
    ids=["verification", "issuance"]
)
def test_valid_length_secret(
    monkeypatch, length, function
):
    value = secrets.token_hex(length // 2)

    monkeypatch.setenv("JWT_SECRET", value)

    assert function() == value
