"""Connection configuration shared by MongoDB ingestion tools."""

from __future__ import annotations

import os
from urllib.parse import quote_plus


def mongo_uri() -> str:
    configured_uri = os.getenv("MONGO_URI")
    if configured_uri:
        return configured_uri

    host = os.getenv("MONGO_HOST", "localhost")
    port = os.getenv("MONGO_PORT", "27017")
    username = os.getenv("MONGO_USER")
    password = os.getenv("MONGO_PASSWORD")
    if username and password:
        return (
            f"mongodb://{quote_plus(username)}:{quote_plus(password)}@{host}:{port}/"
            "?authSource=admin"
        )
    return f"mongodb://{host}:{port}"


def mongo_database() -> str:
    return os.getenv("MONGO_DB", "hospital_raw")
