from datetime import datetime, timezone

import pytest

from app.config import Settings
from app.db import Database


@pytest.fixture
def settings(tmp_path):
    return Settings(tmp_path, {
        "ALLOWED_TS_USERS": "owner@example.test",
        "PWA_ACCESS_TOKEN": "dashboard-token",
        "INGEST_BEARER_TOKEN": "ingestion-token",
        "MEMORY_VECTOR_ENABLED": "false",
    })


@pytest.fixture
def db(settings):
    database = Database(settings.data / "radar.db")
    database.initialize()
    return database


@pytest.fixture
def item():
    return {
        "source": "manual", "channel_id": "testing", "channel_name": "验收",
        "message_id": "item-1", "timestamp": datetime.now(timezone.utc).isoformat(),
        "content": "Mac mini 本地部署信息雷达",
    }
