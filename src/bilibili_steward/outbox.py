"""Crash-safe SQLite WAL transactional outbox for hub ack & metadata delivery."""
from __future__ import annotations

import datetime as dt
import fcntl
import json
import sqlite3
import threading
from pathlib import Path
from typing import Any

from .hub_client import MatrixHubClient


_PROCESS_FLUSH_LOCKS: dict[str, threading.Lock] = {}
_PROCESS_FLUSH_LOCKS_GUARD = threading.Lock()


def _get_process_flush_lock(db_path: Path) -> threading.Lock:
    key = str(db_path.resolve())
    with _PROCESS_FLUSH_LOCKS_GUARD:
        lock = _PROCESS_FLUSH_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _PROCESS_FLUSH_LOCKS[key] = lock
        return lock


def _is_transient_episode_not_found(code: int, resp: Any) -> bool:
    if code not in (400, 404):
        return False
    if isinstance(resp, dict):
        msg = str(resp.get("error") or resp.get("message") or "")
    else:
        msg = str(resp or "")
    return "episode_not_found" in msg.lower()


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _utc_iso(ts: dt.datetime | None = None) -> str:
    return (ts or _utc_now()).strftime("%Y-%m-%dT%H:%M:%SZ")


class StewardOutbox:
    """Durable idempotent outbox backing `/v1/live-bindings/ack` & `/v1/live-bindings/metadata`."""

    def __init__(self, db_path: Path, client: MatrixHubClient) -> None:
        self.db_path = db_path
        self.client = client
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = self._connect()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS steward_outbox (
                idempotency_key TEXT PRIMARY KEY,
                route           TEXT NOT NULL,
                payload_json    TEXT NOT NULL,
                status          TEXT NOT NULL DEFAULT 'pending'
                                CHECK (status IN ('pending','delivered','failed_permanent')),
                attempts        INTEGER NOT NULL DEFAULT 0,
                next_retry_at   TEXT NOT NULL,
                last_error      TEXT,
                created_at      TEXT NOT NULL,
                updated_at      TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_steward_outbox_status_retry "
            "ON steward_outbox(status, next_retry_at)"
        )
        return conn

    def close(self) -> None:
        self._conn.close()

    def enqueue(self, *, idempotency_key: str, route: str, payload: dict[str, Any]) -> str:
        idem = str(idempotency_key or "").strip()
        if not idem:
            raise ValueError("idempotency_key_required")
        now_iso = _utc_iso()
        body = json.dumps(payload, ensure_ascii=False, sort_keys=True)
        self._conn.execute("BEGIN IMMEDIATE;")
        try:
            self._conn.execute(
                """
                INSERT INTO steward_outbox(idempotency_key, route, payload_json, status, attempts, next_retry_at, created_at, updated_at)
                VALUES (?, ?, ?, 'pending', 0, ?, ?, ?)
                ON CONFLICT(idempotency_key) DO NOTHING
                """,
                (idem, route, body, now_iso, now_iso, now_iso),
            )
            self._conn.execute("COMMIT;")
        except BaseException:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK;")
            raise
        return idem

    def flush_pending(self, *, limit: int = 32, ignore_retry_schedule: bool = False) -> dict[str, int]:
        if not self.client.configured:
            return {"delivered": 0, "retried": 0, "failed_permanent": 0, "skipped": 1}
        proc_lock = _get_process_flush_lock(self.db_path)
        lock_path = Path(f"{self.db_path}.flush.lock")
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        with proc_lock:
            with lock_path.open("a+", encoding="utf-8") as lfh:
                fcntl.flock(lfh.fileno(), fcntl.LOCK_EX)
                try:
                    return self._flush_pending_locked(
                        limit=limit,
                        ignore_retry_schedule=ignore_retry_schedule,
                    )
                finally:
                    fcntl.flock(lfh.fileno(), fcntl.LOCK_UN)

    def _flush_pending_locked(self, *, limit: int = 32, ignore_retry_schedule: bool = False) -> dict[str, int]:
        now = _utc_now()
        now_iso = _utc_iso(now)
        if ignore_retry_schedule:
            rows = self._conn.execute(
                "SELECT idempotency_key, route, payload_json, attempts FROM steward_outbox "
                "WHERE status = 'pending' ORDER BY created_at ASC LIMIT ?",
                (max(1, int(limit)),),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT idempotency_key, route, payload_json, attempts FROM steward_outbox "
                "WHERE status = 'pending' AND next_retry_at <= ? ORDER BY created_at ASC LIMIT ?",
                (now_iso, max(1, int(limit))),
            ).fetchall()

        delivered = retried = failed_perm = 0
        for row in rows:
            idem = str(row["idempotency_key"])
            route = str(row["route"])
            attempts = int(row["attempts"]) + 1
            payload = json.loads(str(row["payload_json"]))
            code, resp = self.client.post_json(route, payload)
            t_iso = _utc_iso()
            if 200 <= code < 300:
                cur = self._conn.execute(
                    "UPDATE steward_outbox SET status = 'delivered', attempts = ?, last_error = NULL, updated_at = ? "
                    "WHERE idempotency_key = ? AND status = 'pending'",
                    (attempts, t_iso, idem),
                )
                if cur.rowcount == 1:
                    delivered += 1
            elif code in (400, 404, 409, 422) and not _is_transient_episode_not_found(code, resp):
                err = json.dumps(resp, ensure_ascii=False)[:400]
                cur = self._conn.execute(
                    "UPDATE steward_outbox SET status = 'failed_permanent', attempts = ?, last_error = ?, updated_at = ? "
                    "WHERE idempotency_key = ? AND status = 'pending'",
                    (attempts, f"http_{code}:{err}", t_iso, idem),
                )
                if cur.rowcount == 1:
                    failed_perm += 1
            else:
                backoff_sec = min(1800, 15 * (2 ** min(attempts, 6)))
                retry_iso = _utc_iso(_utc_now() + dt.timedelta(seconds=backoff_sec))
                err = json.dumps(resp, ensure_ascii=False)[:400]
                cur = self._conn.execute(
                    "UPDATE steward_outbox SET attempts = ?, next_retry_at = ?, last_error = ?, updated_at = ? "
                    "WHERE idempotency_key = ? AND status = 'pending'",
                    (attempts, retry_iso, f"http_{code}:{err}", t_iso, idem),
                )
                if cur.rowcount == 1:
                    retried += 1
        return {"delivered": delivered, "retried": retried, "failed_permanent": failed_perm, "skipped": 0}

    def enqueue_and_flush(self, *, idempotency_key: str, route: str, payload: dict[str, Any]) -> dict[str, Any]:
        self.enqueue(idempotency_key=idempotency_key, route=route, payload=payload)
        stats = self.flush_pending(ignore_retry_schedule=True)
        return {"idempotency_key": idempotency_key, **stats}

    def pending_count(self) -> int:
        row = self._conn.execute("SELECT COUNT(*) AS c FROM steward_outbox WHERE status = 'pending'").fetchone()
        return int(row["c"]) if row else 0
