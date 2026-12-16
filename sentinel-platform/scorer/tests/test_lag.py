import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("lag", ROOT / "scripts/lib/lag.py")
lag = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lag)


def test_empty_groups_are_not_zero_lag(monkeypatch):
    monkeypatch.setattr(lag, "kafka", lambda *args, **kwargs: "")
    assert lag.main([]) == 1
    assert lag.main(["--allow-empty"]) == 0


def test_lag_and_unknown_offset(monkeypatch):
    output = """GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG CONSUMER-ID HOST CLIENT-ID
chk test 0 2 5 3 - - -
"""
    monkeypatch.setattr(lag, "kafka", lambda *args, **kwargs: output)
    assert lag.lag_for_group("chk") == 3
    monkeypatch.setattr(lag, "kafka", lambda *args, **kwargs: output.replace("5 3", "5 -"))
    with pytest.raises(RuntimeError, match="unknown lag"):
        lag.lag_for_group("chk")
