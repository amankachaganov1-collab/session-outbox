# session-outbox

A voice agent finishes a call. The upload of its recording and transcript fails. The only copy is in a temporary folder,
and the folder is deleted.

```
python demo_livekit.py
```

```
livekit-agents 1.9.7, 3 sessions end while uploads fail

SDK alone, plain 500          3 upload attempts, 0 of 3 recordings left
SDK alone, 503 'retry later'  12 upload attempts, 0 of 3 recordings left
SDK + outbox                  3 of 3 recordings and transcripts kept
after the outage              3 delivered, a second run delivers 0
```

The end-of-job code in the demo is the real one from `livekit-agents`. The server is a local stand-in and the
conversations are made up.

## Why

LiveKit wrote openly about two such windows:

- [13 October 2026](https://stspg.io/0tnknwzkh37q), all regions, 08:13 to 12:40 UTC: "Session recordings and transcripts
  from this window are permanently lost."
- [1 December 2026](https://stspg.io/qc5zp1fypp7l), US East, 21:35 to 22:55 UTC: about 18% of session recordings were not
  stored.

The calls themselves were fine. The fixes they list are on the server. This one is on the other side: the agent keeps its
copy until somebody confirms they have it.

LiveKit's docs already show how to [write the session report to a file](https://docs.livekit.io/testing/observability/data.md#session-reports)
in `on_session_end`. This uses the same hook and adds what the example leaves out: the audio itself, checksums, delivery with
retries, and an alarm.

## Use

```python
from session_outbox import SessionOutbox, folder_sink

outbox = SessionOutbox("/data/outbox")          # a disk that survives a restart

@server.rtc_session(on_session_end=outbox.on_session_end())
async def entrypoint(ctx): ...

outbox.deliver(folder_sink("/backup"))          # at worker start and on a timer
outbox.purge_sent(older_than_days=30)
```

A sink is any function that takes an entry and raises when it could not store it. Alarm for a cron job or a health check:

```
python session_outbox.py status /data/outbox --max-minutes 10
```

It exits with 1 when a session has waited too long or a copy is damaged.

## What it promises

1. A session appears in the outbox complete or not at all.
2. It leaves only after the sink returned without an error. Until then it stays, however old it is.
3. The recording switches are respected. With `transcript` off, no words are written, including the ones inside events.
4. Every file has a checksum. A damaged copy is set aside, not delivered.
5. Missing audio is named in the manifest, not hidden.

## Limits

- It does not put sessions back into LiveKit's dashboard. It gives you your own copy.
- If the process dies after the sink stored a session and before the outbox noted it, the sink sees the same session again.
  Use the job id as the key, as `folder_sink` does.
- On LiveKit's managed hosting I have not tested which folders survive a restart. There, pass a sink to
  `on_session_end(sink)` so the copy leaves the machine at once.
- LiveKit's PII redaction does not touch this copy. Treat the folder as personal data.
- If the worker is killed before `on_session_end`, there is nothing to save.
- Tested with `livekit-agents` 1.9.7 on Linux (Python 3.11 and 3.12) and Windows (3.12). I have not run it in production or
  with real calls.

## Tests

```
pip install pytest livekit-agents==1.9.7
python -m pytest
python break_it.py
```

32 tests, 3 of them against the real SDK. `break_it.py` breaks the code in 30 ways, one at a time, to see whether the tests
notice. They catch all 30.

Python 3.11+, the library itself needs nothing else. Not affiliated with LiveKit. Built with an AI coding agent. MIT license.
