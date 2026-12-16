import importlib.util
from pathlib import Path
from unittest.mock import Mock

import pytest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("kafka_tools", ROOT / "scripts/lib/kafka_tools.py")
kafka_tools = importlib.util.module_from_spec(spec)
spec.loader.exec_module(kafka_tools)


def test_success_message_without_offsets_is_failure(monkeypatch):
    monkeypatch.setattr(kafka_tools, "end_offsets", lambda *args: {0: 0})
    monkeypatch.setattr(kafka_tools.subprocess, "run", Mock(return_value=Mock(returncode=0)))
    with pytest.raises(RuntimeError, match="Delivery not confirmed"):
        kafka_tools.publish("127.0.0.1:9092", 0, [kafka_tools.TOPICS[0]])


def test_invalid_rate_fails():
    with pytest.raises(ValueError):
        kafka_tools.publish("unused", float("nan"), [])
