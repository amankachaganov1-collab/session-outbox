"""Break the code on purpose, one line at a time, and see whether the tests notice: python break_it.py"""
import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

SRC = Path(__file__).parent
F = "session_outbox.py"
MUTANTS = {
    "audio not copied": ("shutil.copyfile(source, tmp / \"audio.ogg\")", "pass"),
    "missing audio is silent": ('missing.append("audio")', "pass"),
    "words kept against the switch": ("include_chat_history=transcript,", "include_chat_history=True,"),
    "events leak the words": ("include_events=transcript)", "include_events=True)"),
    "audio kept against the switch": ("            if audio:\n", "            if True:\n"),
    "kept although recording is off": ("if not transcript and not audio:", "if False:"),
    "saved twice": ("if (self.root / state / name).exists():", "if False:"),
    "delivered session saved again": ("for state in (WAITING, SENT):", "for state in (WAITING,):"),
    "job id used as a path": ('return key if re.fullmatch(r"[A-Za-z0-9_-]{1,120}", key) else', 'return key if True else'),
    "original job id forgotten": ('{"key": report.job_id,', '{"key": name,'),
    "not flushed to disk": ("            for p in tmp.iterdir():\n                _flush(p)\n", ""),
    "half session left behind": ("shutil.rmtree(tmp, ignore_errors=True)", "pass"),
    "save error swallowed": ("            raise\n\n    def waiting", "            return None\n\n    def waiting"),
    "newest first": ("return sorted(out, key=lambda e: e.saved_at)", "return sorted(out, key=lambda e: -e.saved_at)"),
    "broken manifest skipped": ('out.append(Entry(path.name, path, {}, ("manifest",), 0.0))', "pass"),
    "damage not checked": ("if not self._intact(entry):", "if False:"),
    "empty manifest is fine": ("return bool(entry.files) and all(", "return all("),
    "unreadable file is fine": ("        except OSError:\n            return False", "        except OSError:\n            return True"),
    "failed sink counts as sent": ("                continue\n            self._move(entry, SENT)", "                pass\n            self._move(entry, SENT)"),
    "one failure stops all": ('                result.failed[entry.key] = f"{type(e).__name__}: {e}"\n                continue', '                result.failed[entry.key] = f"{type(e).__name__}: {e}"\n                break'),
    "sent never marked": ("            self._move(entry, SENT)\n", ""),
    "purge deletes waiting": ("in (self.root / SENT).iterdir():\n            if", "in [*(self.root / SENT).iterdir(), *(self.root / WAITING).iterdir()]:\n            if"),
    "purge ignores age": ("if path.stat().st_mtime < limit:", "if True:"),
    "purge counts from recording": ("            os.utime(target)\n", ""),
    "race between workers crashes": ("except FileNotFoundError:", "except ZeroDivisionError:"),
    "sink runs before save": ("            await asyncio.to_thread(self.save, ctx.make_session_report())\n            if sink:\n                await asyncio.to_thread(self.deliver, sink)\n",
                              "            if sink:\n                await asyncio.to_thread(self.deliver, sink)\n            await asyncio.to_thread(self.save, ctx.make_session_report())\n"),
    "folder sink copies again": ("        if final.exists():\n            return\n", ""),
    "status never alarms": ("return 1 if damaged or wait > a.max_minutes else 0", "return 0"),
    "status hides damage": ("return 1 if damaged or wait", "return 1 if wait"),
    "wrong folder looks healthy": ("        return 2\n", "        return 0\n"),
}


def run(item):
    name, change = item
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        work = Path(tmp) / "repo"
        shutil.copytree(SRC, work, ignore=shutil.ignore_patterns("__pycache__", ".github", ".pytest_cache"))
        if change:
            old, new = change
            text = (work / F).read_text(encoding="utf-8")
            assert text.count(old) == 1, f"{name}: {text.count(old)} matches"
            (work / F).write_text(text.replace(old, new), encoding="utf-8")
        done = subprocess.run([sys.executable, "-B", "-m", "pytest", "-q", "-x", "-p", "no:cacheprovider", "test_session_outbox.py"],
                              cwd=work, capture_output=True, text=True, timeout=60)
        return name, done.returncode, (done.stdout.strip().splitlines() or [done.stderr[-200:]])[-1]


if __name__ == "__main__":
    missed = []
    with ThreadPoolExecutor(8) as pool:
        for name, code, last in pool.map(run, [("ORIGINAL", None), *MUTANTS.items()]):
            fine = (code == 0) == (name == "ORIGINAL")
            missed += [] if fine else [name]
            print(f"{'ok    ' if fine else 'MISSED'} {name}: {last}")
    print(f"{len(MUTANTS)} breaks, {len(missed)} missed")
    sys.exit(1 if missed else 0)
