"""Exercise real Go agent replay against the enterprise API over loopback."""

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from threading import Event, Thread
import time

from sqlalchemy import select
import uvicorn

from ranklens_enterprise.api import create_app
from ranklens_enterprise.database import OutboxRecord, SegmentManifest, build_engine
from ranklens_enterprise.settings import MachineCredential, MachinePrincipal, Settings


@contextmanager
def serve(app):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, log_level="warning"))
        thread = Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 10
            while not server.started and thread.is_alive() and time.monotonic() < deadline:
                time.sleep(0.02)
            if not server.started:
                raise RuntimeError("test API did not start")
            yield f"http://127.0.0.1:{port}"
        finally:
            server.should_exit = True
            thread.join(timeout=10)
            if thread.is_alive():
                raise RuntimeError("test API did not shut down")


def verify_replay(binary: Path, root: Path, quota: int | None = None) -> int:
    root.mkdir()
    capture = root / "capture"
    capture.mkdir()
    line = b'{"rank":0,"operation":"barrier","padding":"' + b"x" * 600 + b'"}\n'
    record_count = 14_000
    payload = line * record_count
    (capture / "rank-00000-events.jsonl").write_bytes(payload + b'{"rank":')
    token = os.urandom(24).hex()
    token_path = root / "token"
    with os.fdopen(os.open(token_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
        stream.write(token)
    principal = MachinePrincipal("tenant", frozenset({"cluster"}), "agent", frozenset({"segments:write"}))
    credentials = (MachineCredential(hashlib.sha256(token.encode()).hexdigest(), principal),)
    settings = Settings(
        f"sqlite:///{root / 'catalog.db'}", root / "objects", credentials, bootstrap_schema=True,
    )
    app = create_app(settings)
    acknowledgement_lost = Event()

    async def interrupt_acknowledgement(scope, receive, send):
        suppress = False

        async def intercept(message):
            nonlocal suppress
            if (message["type"] == "http.response.start" and message["status"] == 201
                    and not acknowledgement_lost.is_set()):
                # Closing after a response start with an unfinished body
                # simulates a connection loss after the admission commit.
                acknowledgement_lost.set()
                suppress = True
                headers = [(b"content-length", b"1"), (b"connection", b"close")]
                await send({**message, "headers": headers})
                return
            if not suppress:
                await send(message)

        if scope["type"] == "http" and scope["path"] == "/v1/segments":
            await app(scope, receive, intercept)
        else:
            await app(scope, receive, send)

    spool = root / "spool[1]"
    engine = build_engine(settings.database_url)
    try:
        with serve(interrupt_acknowledgement) as url:
            cmd = [
                str(binary), "--capture-dir", str(capture), "--spool-dir", str(spool),
                "--token-file", str(token_path), "--cluster-id", "cluster", "--attempt-id", "attempt",
                "--producer-id", "agent", "--compression", "gzip", "--once", "--api-url", url,
            ]
            if quota is not None:
                cmd.extend(["--max-spool-bytes", str(quota)])
            first = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
            assert first.returncode == 1 and acknowledgement_lost.is_set(), first.stderr
            state_path = spool / "state.json"
            original_state = state_path.read_bytes()
            rejected = subprocess.run(
                [*cmd, "--attempt-id", "other"], capture_output=True, text=True, timeout=20,
            )
            assert rejected.returncode == 1 and "spool identity" in rejected.stderr
            assert state_path.read_bytes() == original_state
            pending = sorted((spool / "pending").glob("*.segment.json"))
            batches = [json.loads(path.read_text()) for path in pending]
            assert all(batch["compression"] == "gzip" for batch in batches)
            first_batch = batches[0]
            assert first_batch["first_sequence"] == 0
            if quota is None:
                first_size, second_size = [path.stat().st_size for path in pending]
                # Fit either envelope on its own, with headroom for metadata,
                # while forcing a drain before both can be queued together.
                quota_for_replay = max(first_size, second_size) + min(first_size, second_size) // 2
                assert first_batch["last_sequence"] + 1 == batches[1]["first_sequence"]
                assert batches[1]["last_sequence"] == record_count - 1
            else:
                quota_for_replay = quota
                assert len(batches) == 1
                assert "upload pending segments to free spool capacity" in first.stderr
                state = json.loads(original_state)
                assert state["files"]["rank-00000-events.jsonl"]["offset"] == (
                    first_batch["last_sequence"] + 1
                ) * len(line)
            assert not list((spool / "receipts").glob("*.json"))
            with engine.connect() as connection:
                receipt_id = connection.execute(select(SegmentManifest.receipt_id)).scalar_one()
            subprocess.run(cmd, check=True, timeout=20)

        receipts = {
            receipt["receipt_id"]: receipt
            for path in (spool / "receipts").glob("*.json")
            for receipt in [json.loads(path.read_text())]
        }
        assert len(receipts) == 2 and receipts[receipt_id]["replayed"]
        assert not list((spool / "pending").glob("*.segment.json"))
        with engine.connect() as connection:
            manifests = connection.execute(
                select(SegmentManifest.receipt_id, SegmentManifest.first_sequence)
                .order_by(SegmentManifest.first_sequence)
            ).all()
            assert len(manifests) == 2 and manifests[0].receipt_id == receipt_id
            assert set(connection.scalars(select(OutboxRecord.aggregate_id))) == set(receipts)
        stored = []
        for manifest in manifests:
            receipt = receipts[manifest.receipt_id]
            content = (settings.object_root / receipt["object_key"]).read_bytes()
            assert receipt["payload_sha256"] == hashlib.sha256(content).hexdigest()
            stored.append(content)
        assert b"".join(stored) == payload
        return quota_for_replay
    finally:
        engine.dispose()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="ranklens-agent-api-") as temporary:
        agent = Path(sys.argv[1]).resolve()
        root = Path(temporary)
        single_envelope_quota = verify_replay(agent, root / "default")
        verify_replay(agent, root / "bounded", single_envelope_quota)
    print("Agent recovered the durable receipt and finished collection under spool pressure")
