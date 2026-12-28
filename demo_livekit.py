"""What happens to a session when LiveKit Cloud cannot store it: python demo_livekit.py

The end-of-job code is the real one from livekit-agents. The server is a local stand-in, the conversations are made up,
and each session is put together by hand instead of being spoken, which is why private attributes are used here.
"""

import asyncio
import logging
import os
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

os.environ |= {"LIVEKIT_API_KEY": "demo", "LIVEKIT_API_SECRET": "demo-secret-that-is-only-used-on-localhost"}

from google.protobuf.duration_pb2 import Duration
from google.rpc import error_details_pb2, status_pb2
from livekit import rtc
from livekit.agents import AgentSession, __version__
from livekit.agents.job import JobAcceptArguments, JobContext, JobExecutorType, JobProcess, RunningJobInfo
from livekit.agents.utils import http_context
from livekit.protocol import agent, models

from session_outbox import SessionOutbox, folder_sink

SESSIONS = 3


class Cloud(BaseHTTPRequestHandler):
    """Stand-in for the upload endpoint. `answer` is what it says to every upload."""

    answer, attempts = (200, b""), 0

    def do_POST(self):
        if "chunked" in self.headers.get("Transfer-Encoding", ""):
            while (size := int(self.rfile.readline().strip() or b"0", 16)) > 0:
                self.rfile.read(size + 2)
            self.rfile.readline()
        else:
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if "/observability/recordings/" in self.path:
            Cloud.attempts += 1
        code, body = Cloud.answer
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def please_retry() -> bytes:
    """The only kind of server error the SDK repeats: one that carries a retry delay."""
    status = status_pb2.Status(code=14)
    status.details.add().Pack(error_details_pb2.RetryInfo(retry_delay=Duration(nanos=50_000_000)))
    return status.SerializeToString()


async def end_one_session(number: int, url: str, hook=None) -> bool:
    """Run the SDK's own end-of-job steps for one session. True if the SDK's copy is still there afterwards."""
    job = agent.Job(id=f"AJ_demo{number}", room=models.Room(sid=f"RM_{number}", name=f"call-{number}"), agent_name="demo")
    ctx = JobContext(
        proc=JobProcess(executor_type=JobExecutorType.THREAD, user_arguments=None, http_proxy=None),
        info=RunningJobInfo(JobAcceptArguments("a", "a", ""), job, url, "", "worker", fake_job=False),
        room=rtc.Room(), on_connect=lambda: None, on_shutdown=lambda reason: None, inference_executor=None,
    )
    recording = ctx.session_directory / "audio.ogg"
    recording.write_bytes(b"OggS" + bytes(2000))

    session = AgentSession()
    session._opts.recording_options = {"audio": True, "transcript": True, "traces": False, "logs": False, "redaction": False}
    session._chat_ctx.add_message(role="user", content=f"Please cancel order {number}")
    session._chat_ctx.add_message(role="assistant", content="Done, it is cancelled.")
    session._recorder_io = SimpleNamespace(recording=False, output_path=recording, recording_started_at=1.0)
    ctx._primary_agent_session = session

    if hook:  # the SDK calls on_session_end first, then uploads, then cleans up
        await hook(ctx)
    await ctx._on_session_end()
    await ctx._on_cleanup()
    return recording.exists()


async def outage(url: str, hook=None) -> tuple[int, int]:
    Cloud.attempts = 0
    async with http_context.open():
        left = [await end_one_session(n, url, hook) for n in range(1, SESSIONS + 1)]
    return Cloud.attempts, sum(left)


def run(box_dir: Path, backup: Path) -> dict:
    server = ThreadingHTTPServer(("127.0.0.1", 0), Cloud)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    os.environ["LIVEKIT_OBSERVABILITY_URL"] = url = f"http://127.0.0.1:{server.server_port}"
    logging.getLogger("livekit.agents").setLevel(logging.CRITICAL)
    try:
        Cloud.answer = (500, b"storage credential revoked")
        plain = asyncio.run(outage(url))
        Cloud.answer = (503, please_retry())
        retried = asyncio.run(outage(url))

        Cloud.answer = (500, b"storage credential revoked")
        box = SessionOutbox(box_dir)
        kept_by_sdk = asyncio.run(outage(url, box.on_session_end()))[1]
        kept = len(box.waiting())
        first, second = box.deliver(folder_sink(backup)), box.deliver(folder_sink(backup))
    finally:
        server.shutdown()
        server.server_close()
    return {"plain": plain, "retried": retried, "kept_by_sdk": kept_by_sdk, "kept": kept, "sent": len(first.sent), "sent_again": len(second.sent)}


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        r = run(Path(tmp) / "outbox", Path(tmp) / "backup")
    print(f"livekit-agents {__version__}, {SESSIONS} sessions end while uploads fail\n")
    print(f"SDK alone, plain 500          {r['plain'][0]} upload attempts, {r['plain'][1]} of {SESSIONS} recordings left")
    print(f"SDK alone, 503 'retry later'  {r['retried'][0]} upload attempts, {r['retried'][1]} of {SESSIONS} recordings left")
    print(f"SDK + outbox                  {r['kept']} of {SESSIONS} recordings and transcripts kept")
    print(f"after the outage              {r['sent']} delivered, a second run delivers {r['sent_again']}")
