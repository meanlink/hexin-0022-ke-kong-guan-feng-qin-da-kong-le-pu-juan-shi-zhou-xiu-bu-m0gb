import os

os.environ.setdefault(
    "DATABASE_URL", "postgresql://hexin@/hexin?host=/tmp&port=55432"
)
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")
os.environ.setdefault("PROJECT_ID", "hexin-test")
os.environ.setdefault("JWT_SECRET", "local-test-jwt-secret-at-least-32-chars")
os.environ["SEED_DEMO"] = "false"

import pytest
from fastapi.testclient import TestClient

from core.bootstrap import migrate
from core.db import transaction
from core.passwords import encode_password


@pytest.fixture(scope="session")
def client():
    migrate()
    from main import app

    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture()
def db(client):
    with transaction() as conn:
        conn.execute(
            "TRUNCATE punch_positions, punch_orders, warp_knots, calibration_anchor_snapshots, "
            "roll_calibrations, jobs, tear_masks, timing_anchors, rolls, audit_events, users RESTART IDENTITY"
        )
        for role in ("admin", "operator", "viewer"):
            conn.execute(
                "INSERT INTO users(username,password,role) VALUES (%s,%s,%s)",
                (role, encode_password(f"{role}-pw"), role),
            )


def token(client, role):
    response = client.post(
        "/auth/login", json={"username": role, "password": f"{role}-pw"}
    )
    assert response.status_code == 200
    return response.json()["access_token"]


@pytest.fixture()
def roles(client, db):
    return {
        role: {"Authorization": f"Bearer {token(client, role)}"}
        for role in ("admin", "operator", "viewer")
    }


def make_roll(client, headers, accession="OR-TEST-01"):
    response = client.post(
        "/rolls",
        headers=headers,
        json={
            "accession": accession,
            "score_name": "测试卷材",
            "stock_length_mm": 520,
            "tracks": 12,
            "duration_ms": 6000,
            "hole_mm": 2,
        },
    )
    assert response.status_code == 201, response.text
    return response.json()["id"]


def add_anchors(client, headers, roll_id, anchors):
    for beat, scan, source in anchors:
        response = client.post(
            f"/rolls/{roll_id}/anchors",
            headers=headers,
            json={"beat_ms": beat, "scan_mm": scan, "source": source},
        )
        assert response.status_code == 201, response.text


USABLE_ANCHORS = [
    (500, 41, "pin"),
    (1500, 120, "scan"),
    (2500, 205, "scan"),
    (3500, 290, "scan"),
    (4500, 375, "scan"),
    (5500, 455, "pin"),
]
