import asyncio
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

import session_outbox as so
from session_outbox import SessionOutbox, folder_sink


def report(tmp_path, key="AJ_1", transcript=True, audio=True, audio_file=True):
    source = tmp_path / "sdk_tmp" / f"{abs(hash(key))}.ogg"
    if audio_file:
        source.parent.mkdir(exist_ok=True)
        source.write_bytes(b"OggS" + key.encode())

    def to_dict(*, include_chat_history=True, include_events=True):
        out = {"job_id": key}
        if include_chat_history:
            out["chat_history"] = ["my card is lost"]
        if include_events:
            out["events"] = ["my card is lost"]
        return out

    return SimpleNamespace(job_id=key, to_dict=to_dict, audio_recording_path=source,
                           options=SimpleNamespace(recording_options={"transcript": transcript, "audio": audio}))


@pytest.fixture
def box(tmp_path):
    return SessionOutbox(tmp_path / "box")


def names(box, state):
    return sorted(p.name for p in (box.root / state).iterdir())


def broken(entry):
    raise ConnectionError("500")


def test_session_survives_the_sdk_deleting_its_folder(box, tmp_path):
    r = report(tmp_path)
    box.save(r)
    r.audio_recording_path.unlink()
    [e] = box.waiting()
    assert (e.path / "audio.ogg").read_bytes() == b"OggSAJ_1"
    assert "my card is lost" in (e.path / "report.json").read_text(encoding="utf-8")
    assert e.missing == ()


def test_failed_sink_keeps_everything_and_blocks_nobody(box, tmp_path):
    for k in ("a", "b", "c"):
        box.save(report(tmp_path, k))

    def picky(entry):
        if entry.key == "b":
            raise ConnectionError("500")

    d = box.deliver(picky)
    assert sorted(d.sent) == ["a", "c"] and d.failed == {"b": "ConnectionError: 500"}
    assert names(box, "waiting") == ["b"] and names(box, "sent") == ["a", "c"]


def test_delivered_once(box, tmp_path):
    box.save(report(tmp_path))
    seen = []
    box.deliver(lambda e: seen.append(e.key))
    box.deliver(lambda e: seen.append(e.key))
    box.save(report(tmp_path))  # the hook runs again for the same job
    box.deliver(lambda e: seen.append(e.key))
    assert seen == ["AJ_1"]


def test_saving_twice_keeps_the_first_copy(box, tmp_path):
    first = box.save(report(tmp_path))
    stamp = (first / "manifest.json").read_text()
    assert box.save(report(tmp_path)) == first and (first / "manifest.json").read_text() == stamp


def test_new_process_finds_old_sessions(box, tmp_path):
    box.save(report(tmp_path))
    assert [e.key for e in SessionOutbox(box.root).waiting()] == ["AJ_1"]


@pytest.mark.parametrize("transcript, audio, files", [
    (True, True, {"report.json", "audio.ogg"}),
    (True, False, {"report.json"}),
    (False, True, {"report.json", "audio.ogg"}),
])
def test_recording_switches_are_respected(box, tmp_path, transcript, audio, files):
    path = box.save(report(tmp_path, transcript=transcript, audio=audio))
    assert set(box.waiting()[0].files) == files
    assert ("my card is lost" in (path / "report.json").read_text(encoding="utf-8")) is transcript


def test_nothing_is_kept_when_recording_is_off(box, tmp_path):
    assert box.save(report(tmp_path, transcript=False, audio=False)) is None
    assert box.waiting() == [] and names(box, "tmp") == []


def test_missing_audio_is_said_out_loud(box, tmp_path):
    box.save(report(tmp_path, audio_file=False))
    assert box.waiting()[0].missing == ("audio",)


@pytest.mark.parametrize("damage", [
    lambda p: (p / "audio.ogg").write_bytes(b"Ogg"),
    lambda p: (p / "audio.ogg").unlink(),
    lambda p: (p / "manifest.json").write_text("{"),
    lambda p: (p / "manifest.json").write_text('{"key": "AJ_1", "saved_at": 1, "files": {}, "missing": []}'),
])
def test_damaged_copy_is_never_delivered(box, tmp_path, damage):
    damage(box.save(report(tmp_path)))
    seen = []
    d = box.deliver(seen.append)
    assert seen == [] and d.damaged == ["AJ_1"] and names(box, "damaged") == ["AJ_1"]


def test_crash_while_saving_leaves_no_half_session(box, tmp_path, monkeypatch):
    def full_disk(*a, **k):
        raise OSError("No space left on device")

    monkeypatch.setattr(so.os, "replace", full_disk)
    with pytest.raises(OSError):
        box.save(report(tmp_path))
    assert box.waiting() == [] and names(box, "tmp") == []


def test_every_file_is_flushed_before_it_gets_its_name(box, tmp_path, monkeypatch):
    order, real = [], os.replace
    monkeypatch.setattr(so, "_flush", lambda p: order.append(Path(p).name))
    monkeypatch.setattr(so.os, "replace", lambda a, b: (order.append("RENAME"), real(a, b)))
    box.save(report(tmp_path))
    assert set(order[: order.index("RENAME")]) == {"audio.ogg", "report.json", "manifest.json"}


@pytest.mark.parametrize("key", ["../../evil", "a/b", "", "x" * 300, "C:\\x"])
def test_strange_job_id_stays_inside(box, tmp_path, key):
    path = box.save(report(tmp_path, key))
    assert path.parent == box.root / "waiting" and box.waiting()[0].key == key


def test_oldest_goes_first(box, tmp_path):
    for k, t in (("new", 200), ("old", 100)):
        m = box.save(report(tmp_path, k)) / "manifest.json"
        m.write_text(json.dumps(json.loads(m.read_text()) | {"saved_at": t}))
    assert [e.key for e in box.waiting()] == ["old", "new"]


def test_purge_touches_only_old_delivered(box, tmp_path):
    for k in ("old", "fresh"):
        box.save(report(tmp_path, k))
    box.deliver(lambda e: None)
    box.save(report(tmp_path, "stuck"))
    long_ago = time.time() - 40 * 86400
    os.utime(box.root / "sent" / "old", (long_ago, long_ago))
    os.utime(box.root / "waiting" / "stuck", (long_ago, long_ago))
    assert box.purge_sent(30) == 1
    assert names(box, "sent") == ["fresh"] and names(box, "waiting") == ["stuck"]


def test_retention_starts_at_delivery_not_at_recording(box, tmp_path):
    path = box.save(report(tmp_path))
    long_ago = time.time() - 40 * 86400
    os.utime(path, (long_ago, long_ago))
    box.deliver(lambda e: None)
    assert box.purge_sent(30) == 0


def test_folder_sink_leaves_one_complete_copy(box, tmp_path):
    box.save(report(tmp_path))
    [e] = box.waiting()
    sink = folder_sink(tmp_path / "backup")
    sink(e)
    sink(e)
    assert [p.name for p in (tmp_path / "backup").iterdir()] == ["AJ_1"]
    assert {p.name for p in (tmp_path / "backup" / "AJ_1").iterdir()} == {"audio.ogg", "report.json", "manifest.json"}


def test_hook_saves_even_when_the_sink_is_down(box, tmp_path):
    ctx = SimpleNamespace(make_session_report=lambda: report(tmp_path))
    asyncio.run(box.on_session_end(broken)(ctx))
    assert len(box.waiting()) == 1
    asyncio.run(box.on_session_end(lambda e: None)(ctx))
    assert box.waiting() == []


def test_hook_delivers_the_session_that_just_ended(box, tmp_path):
    seen = []
    ctx = SimpleNamespace(make_session_report=lambda: report(tmp_path))
    asyncio.run(box.on_session_end(lambda e: seen.append(e.key))(ctx))
    assert seen == ["AJ_1"]


def test_two_workers_delivering_the_same_session(box, tmp_path):
    box.save(report(tmp_path))
    other = SessionOutbox(box.root)
    assert box.deliver(lambda e: other.deliver(lambda _: None)).failed == {}
    assert names(box, "waiting") == [] and names(box, "sent") == ["AJ_1"]


def status(root, *args):
    r = subprocess.run([sys.executable, so.__file__, "status", str(root), *args], capture_output=True, text=True)
    return r.returncode, r.stdout


def test_status_alarm(box, tmp_path):
    assert status(tmp_path / "nowhere")[0] == 2
    assert status(box.root)[0] == 0
    m = box.save(report(tmp_path)) / "manifest.json"
    assert status(box.root)[0] == 0
    m.write_text(json.dumps(json.loads(m.read_text()) | {"saved_at": time.time() - 1200}))
    assert status(box.root) == (1, "waiting 1, oldest 20 min, damaged 0\n")
    assert status(box.root, "--max-minutes", "60")[0] == 0
    (m.parent / "audio.ogg").unlink()
    box.deliver(lambda e: None)
    assert status(box.root) == (1, "waiting 0, oldest 0 min, damaged 1\n")
