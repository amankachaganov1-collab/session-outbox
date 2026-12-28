"""The same promises, checked against the real livekit-agents package."""
import asyncio

import pytest

pytest.importorskip("livekit.agents")

import demo_livekit as demo  # noqa: E402


@pytest.fixture(scope="module")
def result(tmp_path_factory):
    base = tmp_path_factory.mktemp("demo")
    return demo.run(base / "outbox", base / "backup") | {"backup": base / "backup"}


def test_sdk_alone_loses_the_session(result):
    assert result["plain"] == (3, 0)  # one attempt each, nothing left
    assert result["retried"] == (12, 0)  # four attempts each, nothing left


def test_outbox_keeps_and_delivers_once(result):
    assert (result["kept_by_sdk"], result["kept"], result["sent"], result["sent_again"]) == (0, 3, 3, 0)
    for n in (1, 2, 3):
        folder = result["backup"] / f"AJ_demo{n}"
        assert (folder / "audio.ogg").stat().st_size == 2004
        assert f"Please cancel order {n}" in (folder / "report.json").read_text(encoding="utf-8")


def test_stand_in_server_is_fair(tmp_path, monkeypatch):
    """With a healthy server the SDK uploads each session exactly once, so the losses above are not caused by the demo."""
    import threading
    from http.server import ThreadingHTTPServer

    server = ThreadingHTTPServer(("127.0.0.1", 0), demo.Cloud)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_port}"
    monkeypatch.setenv("LIVEKIT_OBSERVABILITY_URL", url)
    monkeypatch.setattr(demo.Cloud, "answer", (200, b""))
    try:
        assert asyncio.run(demo.outage(url))[0] == demo.SESSIONS
    finally:
        server.shutdown()
        server.server_close()
