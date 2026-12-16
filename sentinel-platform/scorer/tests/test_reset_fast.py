import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("reset_fast", ROOT / "scripts/lib/reset_fast.py")
reset = importlib.util.module_from_spec(spec)
spec.loader.exec_module(reset)


@pytest.mark.parametrize("path", [".", "out", "../outside", "out/../outside"])
def test_archive_rejects_outside_or_root(path):
    with pytest.raises(ValueError):
        reset.archive_path(path)


def test_archive_accepts_subdirectory():
    assert reset.archive_path("out/archive") == (ROOT / "out/archive").resolve()


def test_refuses_without_confirmation(monkeypatch):
    monkeypatch.setattr(reset, "command", lambda *args, **kwargs: pytest.fail("Docker must not run"))
    with pytest.raises(SystemExit) as exc:
        reset.main([])
    assert exc.value.code == 2


def test_refuses_live_pidfile(tmp_path, monkeypatch):
    monkeypatch.setattr(reset, "ROOT", tmp_path)
    run = tmp_path / "out" / "run"
    run.mkdir(parents=True)
    (run / "feed.pid").write_text("12345", encoding="utf-8")
    monkeypatch.setattr(reset.psutil, "pid_exists", lambda pid: pid == 12345)
    with pytest.raises(RuntimeError, match="Running process"):
        reset.check_pidfiles(False)
    reset.check_pidfiles(True)


def test_refuses_out_symlink(tmp_path, monkeypatch):
    monkeypatch.setattr(reset, "ROOT", tmp_path)
    outside = tmp_path / "target"
    outside.mkdir()
    try:
        (tmp_path / "out").symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("Directory symlinks are unavailable")
    with pytest.raises(ValueError, match="symbolic link"):
        reset.archive_path("out/archive")


def test_deletion_waits_for_topics(monkeypatch):
    seen = []
    listings = iter(["sentinel.feed.sign", "sentinel.feed.sign", ""])

    def fake(args, **kwargs):
        seen.append(args)
        if "--list" in args:
            return next(listings)
        return ""

    monkeypatch.setattr(reset, "command", fake)
    monkeypatch.setattr(reset.time, "sleep", lambda _: None)
    reset.reset_topics(["sentinel.feed.sign"], 3)
    first_create = next(i for i, args in enumerate(seen) if "--create" in args)
    assert sum("--list" in args for args in seen[:first_create]) == 3
