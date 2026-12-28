"""Keep every voice agent session until somebody else has safely stored it.

    outbox = SessionOutbox("/data/outbox")

    @server.rtc_session(on_session_end=outbox.on_session_end())
    async def entrypoint(ctx): ...

    outbox.deliver(folder_sink("/backup"))          # call it at worker start and on a timer
    python session_outbox.py status /data/outbox    # exit code 1 when something waits too long

Standard library only. LiveKit is not imported: any object shaped like its SessionReport works.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import re
import shutil
import sys
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

WAITING, SENT, DAMAGED = "waiting", "sent", "damaged"
Sink = Callable[["Entry"], None]


@dataclass(frozen=True)
class Entry:
    key: str
    path: Path
    files: dict[str, str]  # name -> sha256
    missing: tuple[str, ...]
    saved_at: float


@dataclass
class Delivery:
    sent: list[str] = field(default_factory=list)
    failed: dict[str, str] = field(default_factory=dict)
    damaged: list[str] = field(default_factory=list)


def _sha256(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def _flush(path: Path) -> None:
    """Ask the disk to really write it: a power cut must not leave an empty file with a good name."""
    if path.is_dir() and os.name != "posix":
        return
    fd = os.open(path, os.O_RDONLY if path.is_dir() else os.O_RDWR)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _folder_name(key: str) -> str:
    """A job id is used as is. Anything that could leave the folder is replaced by its hash."""
    return key if re.fullmatch(r"[A-Za-z0-9_-]{1,120}", key) else "h_" + hashlib.sha256(key.encode()).hexdigest()


class SessionOutbox:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        for name in (WAITING, SENT, DAMAGED, "tmp"):
            (self.root / name).mkdir(parents=True, exist_ok=True)

    def save(self, report: Any) -> Path | None:
        """Write one session to disk. It appears under waiting/ complete or not at all."""
        name = _folder_name(report.job_id)
        for state in (WAITING, SENT):
            if (self.root / state / name).exists():
                return self.root / state / name

        wants = report.options.recording_options
        transcript, audio = bool(wants.get("transcript")), bool(wants.get("audio"))
        if not transcript and not audio:
            return None  # the developer switched recording off, so nothing is kept here either

        tmp = self.root / "tmp" / f"{name}-{uuid.uuid4().hex}"
        tmp.mkdir()
        try:
            missing = []
            # events repeat what was said, so they follow the transcript switch too
            body = report.to_dict(include_chat_history=transcript, include_events=transcript)
            (tmp / "report.json").write_text(json.dumps(body, ensure_ascii=False, default=str), encoding="utf-8")
            if audio:
                source = report.audio_recording_path
                if source and Path(source).is_file():
                    shutil.copyfile(source, tmp / "audio.ogg")
                else:
                    missing.append("audio")
            files = {p.name: _sha256(p) for p in sorted(tmp.iterdir())}
            manifest = {"key": report.job_id, "saved_at": time.time(), "files": files, "missing": missing}
            (tmp / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            for p in tmp.iterdir():
                _flush(p)
            target = self.root / WAITING / name
            os.replace(tmp, target)
            _flush(target.parent)
            return target
        except BaseException:
            shutil.rmtree(tmp, ignore_errors=True)
            raise

    def waiting(self) -> list[Entry]:
        """Everything not yet stored elsewhere, oldest first."""
        out = []
        for path in (self.root / WAITING).iterdir():
            try:
                m = json.loads((path / "manifest.json").read_text(encoding="utf-8"))
                out.append(Entry(m["key"], path, m["files"], tuple(m["missing"]), m["saved_at"]))
            except (OSError, ValueError, KeyError, TypeError):
                out.append(Entry(path.name, path, {}, ("manifest",), 0.0))
        return sorted(out, key=lambda e: e.saved_at)

    def deliver(self, sink: Sink) -> Delivery:
        """Hand every waiting session to the sink. Only a sink that returns without an error counts as stored."""
        result = Delivery()
        for entry in self.waiting():
            if not self._intact(entry):
                self._move(entry, DAMAGED)
                result.damaged.append(entry.key)
                continue
            try:
                sink(entry)
            except Exception as e:  # one bad session must not block the rest
                result.failed[entry.key] = f"{type(e).__name__}: {e}"
                continue
            self._move(entry, SENT)
            result.sent.append(entry.key)
        return result

    def purge_sent(self, older_than_days: float) -> int:
        """Delete delivered copies. Waiting sessions are never deleted, however old they are."""
        limit, gone = time.time() - older_than_days * 86400, 0
        for path in (self.root / SENT).iterdir():
            if path.stat().st_mtime < limit:
                shutil.rmtree(path)
                gone += 1
        return gone

    def oldest_wait_minutes(self) -> float:
        entries = [e for e in self.waiting() if e.saved_at]
        return (time.time() - entries[0].saved_at) / 60 if entries else 0.0

    def on_session_end(self, sink: Sink | None = None) -> Callable[[Any], Awaitable[None]]:
        """A callback for LiveKit. It runs before the SDK uploads the session and deletes its temporary folder."""

        async def hook(ctx: Any) -> None:
            await asyncio.to_thread(self.save, ctx.make_session_report())
            if sink:
                await asyncio.to_thread(self.deliver, sink)

        return hook

    def _intact(self, entry: Entry) -> bool:
        try:
            return bool(entry.files) and all(_sha256(entry.path / n) == digest for n, digest in entry.files.items())
        except OSError:
            return False

    def _move(self, entry: Entry, state: str) -> None:
        target = self.root / state / entry.path.name
        if target.exists():
            target = target.with_name(f"{target.name}-{uuid.uuid4().hex[:8]}")
        try:
            os.replace(entry.path, target)
            os.utime(target)
        except FileNotFoundError:
            pass  # another worker delivered it a moment ago


def folder_sink(target: str | Path) -> Sink:
    """The simplest sink: another disk or a mounted bucket. The same session twice leaves one copy."""
    target = Path(target)

    def sink(entry: Entry) -> None:
        final = target / entry.path.name
        if final.exists():
            return
        target.mkdir(parents=True, exist_ok=True)
        tmp = target / f".{entry.path.name}-{uuid.uuid4().hex}"
        shutil.copytree(entry.path, tmp)
        os.replace(tmp, final)

    return sink


def main() -> int:
    ap = argparse.ArgumentParser(description="Is anything stuck in the outbox?")
    ap.add_argument("command", choices=["status"])
    ap.add_argument("root", type=Path)
    ap.add_argument("--max-minutes", type=float, default=10)
    a = ap.parse_args()
    if not a.root.is_dir():
        print(f"no outbox at {a.root}")
        return 2
    box = SessionOutbox(a.root)
    damaged, wait = len(list((box.root / DAMAGED).iterdir())), box.oldest_wait_minutes()
    print(f"waiting {len(box.waiting())}, oldest {wait:.0f} min, damaged {damaged}")
    return 1 if damaged or wait > a.max_minutes else 0


if __name__ == "__main__":
    sys.exit(main())
