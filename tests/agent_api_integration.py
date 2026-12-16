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


def verify_replay(binary: Path, root: Path) -> None:
    capture = root / "capture"
    capture.mkdir()
    payload = b'{"rank":0,"operation":"barrier"}\n' * 1000
    (capture / "rank-00000-events.jsonl").write_bytes(payload)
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

    spool = root / "spool"
    engine = build_engine(settings.database_url)
    try:
        with serve(interrupt_acknowledgement) as url:
            cmd = [
                str(binary), "--capture-dir", str(capture), "--spool-dir", str(spool),
                "--token-file", str(token_path), "--cluster-id", "cluster", "--attempt-id", "attempt",
                "--producer-id", "agent", "--compression", "gzip", "--once", "--api-url", url,
            ]
            first = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
            assert first.returncode == 1 and acknowledgement_lost.is_set(), first.stderr
            pending, = (spool / "pending").glob("*.segment.json")
            envelope = json.loads(pending.read_text())
            assert envelope["compression"] == "gzip"
            assert not list((spool / "receipts").glob("*.json"))
            with engine.connect() as connection:
                receipt_id = connection.execute(select(SegmentManifest.receipt_id)).scalar_one()
            subprocess.run(cmd, check=True, timeout=20)

        receipt_path, = (spool / "receipts").glob("*.json")
        receipt = json.loads(receipt_path.read_text())
        assert receipt["replayed"] and receipt["receipt_id"] == receipt_id
        assert receipt["payload_sha256"] == hashlib.sha256(payload).hexdigest()
        assert (settings.object_root / receipt["object_key"]).read_bytes() == payload
        assert not pending.exists()
        with engine.connect() as connection:
            assert connection.execute(select(SegmentManifest.receipt_id)).scalar_one() == receipt_id
            assert connection.execute(select(OutboxRecord.aggregate_id)).scalar_one() == receipt_id
    finally:
        engine.dispose()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="ranklens-agent-api-") as temporary:
        verify_replay(Path(sys.argv[1]).resolve(), Path(temporary))
    print("Agent replay recovered the original durable receipt after acknowledgement loss")
