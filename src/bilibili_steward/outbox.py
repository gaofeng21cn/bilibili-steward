"""Crash-safe SQLite WAL transactional outbox for hub ack & metadata delivery."""
from __future__ import annotations

import datetime as dt, fcntl, json, sqlite3, threading
from pathlib import Path
from typing import Any
from .hub_client import MatrixHubClient

_PROC_LOCKS, _PROC_LOCKS_GUARD = {}, threading.Lock()
_SCHEMA_SQL = (
    "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;"
    "CREATE TABLE IF NOT EXISTS steward_outbox (idempotency_key TEXT PRIMARY KEY, route TEXT NOT NULL, payload_json TEXT NOT NULL, "
    "status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','delivered','failed_permanent')), "
    "attempts INTEGER NOT NULL DEFAULT 0, next_retry_at TEXT NOT NULL, last_error TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);"
    "CREATE INDEX IF NOT EXISTS idx_steward_outbox_status_retry ON steward_outbox(status, next_retry_at);"
)

def _get_proc_lock(db_path: Path) -> threading.Lock:
    with _PROC_LOCKS_GUARD: return _PROC_LOCKS.setdefault(str(db_path.resolve()), threading.Lock())
def _is_transient_not_found(code: int, resp: Any) -> bool:
    return code in (400, 404) and "episode_not_found" in str((resp.get("error") or resp.get("message") or "") if isinstance(resp, dict) else (resp or "")).lower()
def _utc_iso(offset_sec: int = 0) -> str:
    return (dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=offset_sec)).strftime("%Y-%m-%dT%H:%M:%SZ")

class StewardOutbox:
    """Durable idempotent outbox backing `/v1/live-bindings/ack` & `/v1/live-bindings/metadata`."""

    def __init__(self, db_path: Path, client: MatrixHubClient) -> None:
        self.db_path, self.client = db_path, client
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.executescript(_SCHEMA_SQL)
        self._conn = conn

    def close(self) -> None:
        self._conn.close()

    def enqueue(self, *, idempotency_key: str, route: str, payload: dict[str, Any]) -> str:
        if not (idem := str(idempotency_key or "").strip()):
            raise ValueError("idempotency_key_required")
        now_iso, body = _utc_iso(), json.dumps(payload, ensure_ascii=False, sort_keys=True)
        self._conn.execute("BEGIN IMMEDIATE;")
        try:
            self._conn.execute(
                "INSERT INTO steward_outbox(idempotency_key,route,payload_json,status,attempts,next_retry_at,created_at,updated_at) "
                "VALUES (?,?,?,'pending',0,?,?,?) ON CONFLICT(idempotency_key) DO NOTHING",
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
        lock_path = Path(f"{self.db_path}.flush.lock")
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        with _get_proc_lock(self.db_path), lock_path.open("a+", encoding="utf-8") as lfh:
            fcntl.flock(lfh.fileno(), fcntl.LOCK_EX)
            try:
                return self._flush_locked(max(1, int(limit)), ignore_retry_schedule)
            finally:
                fcntl.flock(lfh.fileno(), fcntl.LOCK_UN)

    def _flush_locked(self, limit: int, ignore_retry_schedule: bool) -> dict[str, int]:
        where = "status='pending'" + ("" if ignore_retry_schedule else " AND next_retry_at<=?")
        args: tuple[Any, ...] = (limit,) if ignore_retry_schedule else (_utc_iso(), limit)
        rows = self._conn.execute(f"SELECT idempotency_key,route,payload_json,attempts FROM steward_outbox WHERE {where} ORDER BY created_at ASC LIMIT ?", args).fetchall()
        counts = {"delivered": 0, "retried": 0, "failed_permanent": 0, "skipped": 0}
        for row in rows:
            idem, attempts = str(row["idempotency_key"]), int(row["attempts"]) + 1
            code, resp = self.client.post_json(str(row["route"]), json.loads(str(row["payload_json"])))
            t_iso = _utc_iso()
            if 200 <= code < 300:
                sets, vals, bucket = "status='delivered',last_error=NULL", (), "delivered"
            else:
                err = f"http_{code}:{json.dumps(resp, ensure_ascii=False)[:400]}"
                if code in (400, 404, 409, 422) and not _is_transient_not_found(code, resp):
                    sets, vals, bucket = "status='failed_permanent',last_error=?", (err,), "failed_permanent"
                else:
                    sets, vals, bucket = "next_retry_at=?,last_error=?", (_utc_iso(min(1800, 15 * (2 ** min(attempts, 6)))), err), "retried"
            if self._conn.execute(f"UPDATE steward_outbox SET {sets},attempts=?,updated_at=? WHERE idempotency_key=? AND status='pending'", (*vals, attempts, t_iso, idem)).rowcount == 1:
                counts[bucket] += 1
        return counts

    def enqueue_and_flush(self, *, idempotency_key: str, route: str, payload: dict[str, Any]) -> dict[str, Any]:
        self.enqueue(idempotency_key=idempotency_key, route=route, payload=payload)
        return {"idempotency_key": idempotency_key, **self.flush_pending(ignore_retry_schedule=True)}
    def pending_count(self) -> int:
        return int(row["c"]) if (row := self._conn.execute("SELECT COUNT(*) AS c FROM steward_outbox WHERE status='pending'").fetchone()) else 0
