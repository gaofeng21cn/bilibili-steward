"""Contract C pluggable TaskProviders: `local-queue` and `matrix-http`."""
from __future__ import annotations

import datetime as dt
import json
import os
import tempfile
from pathlib import Path
from typing import Any, Protocol

from .hub_client import MatrixHubClient
from .outbox import StewardOutbox


class TaskProvider(Protocol):
    name: str

    def list_bindings(self) -> list[dict[str, Any]]: ...

    def peek_candidates(self, *, action_kinds: list[str] | None = None, limit: int = 256) -> list[dict[str, Any]]: ...

    def claim_item(self, item: dict[str, Any], *, worker_node: str, ttl_sec: int = 1200) -> dict[str, Any] | None: ...

    def heartbeat_lease(self, lease: dict[str, Any], *, worker_node: str, extend_sec: int = 600) -> None: ...

    def release_lease(self, lease: dict[str, Any], *, reason: str) -> None: ...

    def fetch_manifest(self, item_or_binding: dict[str, Any]) -> dict[str, Any] | None: ...

    def materialize_media(
        self,
        item: dict[str, Any],
        manifest: dict[str, Any],
        scratch_dir: Path,
        *,
        include_video: bool = True,
        include_cover: bool = True,
    ) -> dict[str, Any]: ...

    def record_publish_ack(self, payload: dict[str, Any]) -> dict[str, Any]: ...

    def record_binding_metadata(self, payload: dict[str, Any]) -> dict[str, Any]: ...

    def flush_outbox(self) -> dict[str, int]: ...

    def pending_outbox_count(self) -> int: ...

    def send_node_heartbeat(self, *, worker_node: str, slots: dict[str, Any], status: str = "online") -> None: ...

    def push_metrics_snapshot(self, *, account_id: str, snapshot: dict[str, Any], platform: str = "bilibili") -> bool: ...


class LocalQueueTaskProvider:
    """Standalone JSON queue provider with zero dependency on `:18950`."""

    name = "local-queue"

    def __init__(self, queue_path: Path) -> None:
        self.queue_path = queue_path

    def _load(self) -> dict[str, Any]:
        if self.queue_path.is_file():
            return json.loads(self.queue_path.read_text(encoding="utf-8"))
        return {"schema": "bilibili_steward.local_queue.v1", "items": []}

    def _save(self, doc: dict[str, Any]) -> None:
        self.queue_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.queue_path.with_name(f".{self.queue_path.name}.tmp.{os.getpid()}")
        with tmp.open("w", encoding="utf-8") as fh:
            fh.write(json.dumps(doc, ensure_ascii=False, indent=2) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.queue_path)

    def list_bindings(self) -> list[dict[str, Any]]:
        doc = self._load()
        return [dict(x) for x in (doc.get("items") or []) if str(x.get("live_state") or "") == "published"]

    def peek_candidates(self, *, action_kinds: list[str] | None = None, limit: int = 256) -> list[dict[str, Any]]:
        doc = self._load()
        out: list[dict[str, Any]] = []
        for it in doc.get("items") or []:
            if str(it.get("live_state") or "unpublished") != "unpublished":
                continue
            if not it.get("publish_approved", True):
                continue
            act = str(it.get("action_kind") or "publish_new").strip()
            if action_kinds and act not in action_kinds:
                continue
            ek = str(it.get("episode_key") or it.get("work_id") or "")
            out.append(
                {
                    "episode_key": ek,
                    "item_id": str(it.get("item_id") or it.get("work_id") or ek),
                    "action_kind": act,
                    "pillar_id": it.get("pillar_id"),
                    "wave_id": it.get("wave_id"),
                    "unlock_order": it.get("unlock_order"),
                    "composition_mode": it.get("composition_mode") or "",
                    "source_rel_dir": str(it.get("source_rel_dir") or ""),
                    "input_payload": dict(it),
                }
            )
            if len(out) >= limit:
                break
        return out

    def claim_item(self, item: dict[str, Any], *, worker_node: str, ttl_sec: int = 1200) -> dict[str, Any] | None:
        return {"lease_id": f"local:{item['episode_key']}", "claim_token": "local", **item}

    def heartbeat_lease(self, lease: dict[str, Any], *, worker_node: str, extend_sec: int = 600) -> None:
        return

    def release_lease(self, lease: dict[str, Any], *, reason: str) -> None:
        return

    def fetch_manifest(self, item_or_binding: dict[str, Any]) -> dict[str, Any] | None:
        mp = item_or_binding.get("manifest_path") or (item_or_binding.get("input_payload") or {}).get("manifest_path")
        if mp and Path(str(mp)).is_file():
            return json.loads(Path(str(mp)).read_text(encoding="utf-8"))
        return None

    def materialize_media(
        self,
        item: dict[str, Any],
        manifest: dict[str, Any],
        scratch_dir: Path,
        *,
        include_video: bool = True,
        include_cover: bool = True,
    ) -> dict[str, Any]:
        inp = item.get("input_payload") or {}
        vid = str(inp.get("video_path") or "")
        cov = str(inp.get("cover_path") or "")
        if (include_video and not vid) or (include_cover and not cov):
            return {"ok": False, "error": "local_queue_missing_media_paths"}
        if (include_video and not Path(vid).is_file()) or (include_cover and not Path(cov).is_file()):
            return {"ok": False, "error": "local_queue_media_file_missing"}
        res: dict[str, Any] = {"ok": True, "cleanup": False}
        if include_video:
            res["video_path"] = Path(vid)
            res["video_sha256"] = str(inp.get("video_sha256") or "")
        if include_cover:
            res["cover_path"] = Path(cov)
            res["cover_sha256"] = str(inp.get("cover_sha256") or "")
        return res

    def record_publish_ack(self, payload: dict[str, Any]) -> dict[str, Any]:
        doc = self._load()
        ek = str(payload.get("episode_key") or "")
        for it in doc.get("items") or []:
            if str(it.get("episode_key") or it.get("work_id") or "") == ek:
                it["live_state"] = payload.get("live_state", "published")
                it["note_id"] = payload.get("note_id")
                it["published_at"] = payload.get("published_at")
                it["scheduled_publish_at"] = payload.get("scheduled_publish_at")
                break
        self._save(doc)
        return {"ok": True}

    def record_binding_metadata(self, payload: dict[str, Any]) -> dict[str, Any]:
        doc = self._load()
        ek = str(payload.get("episode_key") or "")
        for it in doc.get("items") or []:
            if str(it.get("episode_key") or it.get("work_id") or "") == ek:
                for k in ("pinned_comment_rpid", "pinned_comment_status", "scheduled_publish_at", "published_at"):
                    if payload.get(k) is not None:
                        it[k] = payload[k]
                break
        self._save(doc)
        return {"ok": True}

    def flush_outbox(self) -> dict[str, int]:
        return {"delivered": 0, "retried": 0, "failed_permanent": 0, "skipped": 0}

    def pending_outbox_count(self) -> int:
        return 0

    def send_node_heartbeat(self, *, worker_node: str, slots: dict[str, Any], status: str = "online") -> None:
        return

    def push_metrics_snapshot(self, *, account_id: str, snapshot: dict[str, Any], platform: str = "bilibili") -> bool:
        return False


class MatrixHttpTaskProvider:
    """Matrix v3 HTTP provider consuming `target_platform=bilibili` leases over LAN/Tailscale."""

    name = "matrix-http"

    def __init__(
        self,
        *,
        account_id: str,
        channel_id: str = "bilibili-longform",
        target_platform: str = "bilibili",
        hub_client: MatrixHubClient,
        outbox: StewardOutbox,
        account_dir: Path | None = None,
    ) -> None:
        self.account_id = str(account_id).strip()
        self.channel_id = str(channel_id).strip()
        self.target_platform = str(target_platform).strip()
        self.hub = hub_client
        self.outbox = outbox
        self.account_dir = Path(account_dir).expanduser() if account_dir else None
        self._work_meta_cache: dict[str, tuple[int, dict[str, Any]]] = {}

    def _load_local_work_meta(self, ident: str) -> dict[str, Any]:
        """Enrich `:18950` leases/bindings with declarative `.bili.json` SSOT metadata when mounted locally."""
        if self.account_dir is None:
            return {}
        wid = str(ident or "").strip()
        if ":" in wid:
            wid = wid.rsplit(":", 1)[-1]
        if not wid:
            return {}
        wp = self.account_dir / "bilibili" / f"{wid}.bili.json"
        try:
            st_ns = wp.stat().st_mtime_ns
        except OSError:
            return {}
        cached = self._work_meta_cache.get(wid)
        if cached is not None and cached[0] == st_ns:
            return cached[1]
        try:
            doc = json.loads(wp.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
        if not isinstance(doc, dict):
            return {}
        meta = {
            "work_id": str(doc.get("work_id") or wid),
            "pillar_id": doc.get("pillar_id") or doc.get("editorial_pillar"),
            "wave_id": doc.get("wave_id"),
            "unlock_order": doc.get("unlock_order"),
            "composition_mode": doc.get("composition_mode") or "",
        }
        self._work_meta_cache[wid] = (st_ns, meta)
        return meta

    def list_bindings(self) -> list[dict[str, Any]]:
        code, resp = self.hub.get_json(
            "/v1/live-bindings",
            params={
                "platform": self.target_platform,
                "account_id": self.account_id,
                "channel_id": self.channel_id,
                "limit": 1000,
            },
        )
        if code != 200 or not resp.get("ok"):
            return []
        out: list[dict[str, Any]] = []
        for x in resp.get("items") or []:
            if not isinstance(x, dict):
                continue
            row = dict(x)
            meta = self._load_local_work_meta(
                str(row.get("item_id") or row.get("work_id") or row.get("episode_key") or "")
            )
            if meta:
                if not row.get("item_id"):
                    row["item_id"] = meta["work_id"]
                if not row.get("pillar_id") and meta.get("pillar_id"):
                    row["pillar_id"] = meta["pillar_id"]
                if not row.get("wave_id") and meta.get("wave_id"):
                    row["wave_id"] = meta["wave_id"]
                if row.get("unlock_order") is None and meta.get("unlock_order") is not None:
                    row["unlock_order"] = meta["unlock_order"]
            out.append(row)
        return out

    def peek_candidates(self, *, action_kinds: list[str] | None = None, limit: int = 256) -> list[dict[str, Any]]:
        kinds_str = ",".join(action_kinds or ["publish_new"])
        code, resp = self.hub.get_json(
            "/v1/leases/peek",
            params={
                "account_id": self.account_id,
                "target_platform": self.target_platform,
                "channel_id": self.channel_id,
                "action_kinds": kinds_str,
                "limit": max(1, min(int(limit), 256)),
            },
        )
        if code != 200 or not resp.get("ok"):
            return []
        out: list[dict[str, Any]] = []
        for row in resp.get("leases") or []:
            inp = row.get("input_payload") or {}
            ek_tail = str(row.get("episode_key") or "").rsplit(":", 1)[-1]
            item_id = str(inp.get("item_id") or row.get("item_id") or ek_tail or "")
            meta = self._load_local_work_meta(item_id or str(row.get("episode_key") or ""))
            out.append(
                {
                    **row,
                    "item_id": item_id or str(meta.get("work_id") or ""),
                    "pillar_id": row.get("pillar_id") or inp.get("pillar_id") or meta.get("pillar_id"),
                    "wave_id": row.get("wave_id") or inp.get("wave_id") or meta.get("wave_id"),
                    "unlock_order": (
                        row.get("unlock_order")
                        if row.get("unlock_order") is not None
                        else (
                            inp.get("unlock_order")
                            if inp.get("unlock_order") is not None
                            else meta.get("unlock_order")
                        )
                    ),
                    "composition_mode": str(
                        row.get("composition_mode")
                        or inp.get("composition_mode")
                        or meta.get("composition_mode")
                        or ""
                    ),
                    "source_rel_dir": str(inp.get("source_rel_dir") or row.get("source_rel_dir") or ""),
                    "title": str(inp.get("title") or row.get("title") or ""),
                }
            )
        return out

    def claim_item(self, item: dict[str, Any], *, worker_node: str, ttl_sec: int = 1200) -> dict[str, Any] | None:
        ek = str(item.get("episode_key") or "").strip()
        act = str(item.get("action_kind") or "publish_new").strip()
        code, resp = self.hub.post_json(
            "/v1/leases/claim",
            {
                "worker_node": worker_node,
                "role": "publisher",
                "action_kinds": [act],
                "capabilities": ["biliup", "publisher"],
                "account_id": self.account_id,
                "target_platform": self.target_platform,
                "channel_id": self.channel_id,
                "episode_key": ek,
                "max_items": 1,
                "ttl_sec": int(ttl_sec),
            },
        )
        if code != 200:
            return None
        leases = resp.get("leases") or []
        return dict(leases[0]) if leases else None

    def heartbeat_lease(self, lease: dict[str, Any], *, worker_node: str, extend_sec: int = 600) -> None:
        self.hub.post_json(
            "/v1/leases/heartbeat",
            {
                "lease_id": lease.get("lease_id"),
                "claim_token": lease.get("claim_token"),
                "extend_sec": int(extend_sec),
                "worker_node": worker_node,
            },
        )

    def release_lease(self, lease: dict[str, Any], *, reason: str) -> None:
        self.hub.post_json(
            "/v1/leases/release",
            {
                "lease_id": lease.get("lease_id"),
                "claim_token": lease.get("claim_token"),
                "reason": str(reason)[:240],
            },
        )

    def _resolve_manifest_uri(self, item_or_binding: dict[str, Any]) -> str:
        inp = item_or_binding.get("input_payload") or {}
        raw = str(item_or_binding.get("manifest_uri") or inp.get("manifest_uri") or "").strip().lstrip("/")
        if raw:
            segs = raw.split("/")
            if "\\" in raw or raw.startswith("~") or any(not s or s in (".", "..") for s in segs):
                return ""
            return raw
        rel_dir = str(item_or_binding.get("source_rel_dir") or inp.get("source_rel_dir") or "").strip().rstrip("/")
        if not rel_dir:
            return ""
        return f"{rel_dir}/work_build_manifest.json"

    def fetch_manifest(self, item_or_binding: dict[str, Any]) -> dict[str, Any] | None:
        import hashlib
        manifest_uri = self._resolve_manifest_uri(item_or_binding)
        if not manifest_uri:
            return None
        inp = item_or_binding.get("input_payload") or {}
        expected_sha = str(
            item_or_binding.get("bundle_manifest_sha256")
            or inp.get("bundle_manifest_sha256")
            or ""
        ).strip().lower()
        if expected_sha and hasattr(self.hub, "download_artifact_to_file"):
            with tempfile.TemporaryDirectory(prefix="bili-manifest-") as td:
                dst = Path(td) / "manifest.json"
                dl = self.hub.download_artifact_to_file(manifest_uri, dst, expected_sha256=expected_sha)
                if not dl.get("ok"):
                    return None
                try:
                    doc = json.loads(dst.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    return None
                if isinstance(doc, dict) and doc:
                    doc.setdefault("_manifest_uri", manifest_uri)
                    doc.setdefault("_manifest_sha256", dl.get("sha256"))
                    return doc
                return None
        code, doc = self.hub.fetch_artifact_json(manifest_uri)
        if code == 200 and isinstance(doc, dict) and doc:
            if expected_sha:
                # Fallback check if hub double doesn't implement download_artifact_to_file
                raw = json.dumps(doc, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
                if hashlib.sha256(raw).hexdigest().lower() != expected_sha:
                    return None
            return doc
        return None

    def materialize_media(
        self,
        item: dict[str, Any],
        manifest: dict[str, Any],
        scratch_dir: Path,
        *,
        include_video: bool = True,
        include_cover: bool = True,
    ) -> dict[str, Any]:
        import shutil
        rel_dir = str(
            item.get("source_rel_dir")
            or (item.get("input_payload") or {}).get("source_rel_dir")
            or ""
        ).strip().rstrip("/")
        if not rel_dir:
            return {"ok": False, "error": "missing_source_rel_dir"}
        files = manifest.get("files") if isinstance(manifest.get("files"), dict) else {}
        vid_name = ""
        cov_name = ""
        for fname in files:
            if fname.endswith(".mp4") and not vid_name:
                vid_name = fname
            elif fname.endswith((".jpg", ".jpeg", ".png")) and ("cover" in fname.lower() or "封面" in fname):
                cov_name = fname
        if (include_video and not vid_name) or (include_cover and not cov_name):
            return {"ok": False, "error": "manifest_missing_video_or_cover"}
        vid_sha = str((files.get(vid_name) or {}).get("sha256") or "").strip() or None if vid_name else None
        cov_sha = str((files.get(cov_name) or {}).get("sha256") or "").strip() or None if cov_name else None

        work_dir = Path(tempfile.mkdtemp(prefix="bili-stage-", dir=str(scratch_dir)))
        cleanup_needed = True
        try:
            out: dict[str, Any] = {
                "ok": True,
                "stage_dir": work_dir,
                "cleanup": True,
            }
            if include_video:
                vid_dst = work_dir / vid_name
                v_res = self.hub.download_artifact_to_file(f"{rel_dir}/{vid_name}", vid_dst, expected_sha256=vid_sha)
                if not v_res.get("ok"):
                    return {"ok": False, "error": f"video_download_failed:{v_res}"}
                out["video_path"] = vid_dst
                out["video_sha256"] = v_res["sha256"]
            if include_cover:
                cov_dst = work_dir / cov_name
                c_res = self.hub.download_artifact_to_file(f"{rel_dir}/{cov_name}", cov_dst, expected_sha256=cov_sha)
                if not c_res.get("ok"):
                    return {"ok": False, "error": f"cover_download_failed:{c_res}"}
                out["cover_path"] = cov_dst
                out["cover_sha256"] = c_res["sha256"]
            cleanup_needed = False
            return out
        finally:
            if cleanup_needed:
                shutil.rmtree(work_dir, ignore_errors=True)

    def record_publish_ack(self, payload: dict[str, Any]) -> dict[str, Any]:
        import hashlib
        idem = str(payload.get("idempotency_key") or "").strip()
        if not idem:
            acct = str(payload.get("account_id") or "").strip()
            act = str(payload.get("action_kind") or "publish_new").strip() or "publish_new"
            seed_obj: dict[str, Any] = {
                "account_id": acct,
                "action_kind": act,
                "episode_key": str(payload.get("episode_key") or "").strip(),
                "lease_id": str(payload.get("lease_id") or "").strip(),
                "live_cover_sha256": str(payload.get("live_cover_sha256") or "").strip()[:24],
                "live_video_sha256": str(payload.get("live_video_sha256") or "").strip()[:24],
                "note_id": str(payload.get("note_id") or "").strip(),
            }
            copy_sha = str(payload.get("live_copy_sha256") or "").strip()[:24]
            if copy_sha:
                seed_obj["live_copy_sha256"] = copy_sha
            canonical = json.dumps(seed_obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]
            idem = f"puback:{acct}:{act}:{digest}"
            payload = {**payload, "idempotency_key": idem}
        return self.outbox.enqueue_and_flush(
            idempotency_key=idem,
            route="/v1/live-bindings/ack",
            payload=payload,
        )

    def record_binding_metadata(self, payload: dict[str, Any]) -> dict[str, Any]:
        ek = str(payload.get("episode_key") or "")
        stat = str(payload.get("pinned_comment_status") or "")
        rpid = str(payload.get("pinned_comment_rpid") or "")
        idem = f"bili-meta:{ek}:{stat}:{rpid}:{payload.get('scheduled_publish_at') or ''}"
        return self.outbox.enqueue_and_flush(
            idempotency_key=idem,
            route="/v1/live-bindings/metadata",
            payload=payload,
        )

    def flush_outbox(self) -> dict[str, int]:
        return self.outbox.flush_pending(limit=32)

    def pending_outbox_count(self) -> int:
        return self.outbox.pending_count()

    def send_node_heartbeat(self, *, worker_node: str, slots: dict[str, Any], status: str = "online") -> None:
        self.hub.send_heartbeat(
            node_id=worker_node,
            role="publisher",
            capabilities=["biliup", "publisher"],
            slots=slots,
            status=status,
        )

    def push_metrics_snapshot(self, *, account_id: str, snapshot: dict[str, Any], platform: str = "bilibili") -> bool:
        if not self.hub.configured:
            return False
        code, resp = self.hub.post_json(
            "/v1/metrics/snapshot",
            {
                "account_id": str(account_id or self.account_id).strip(),
                "platform": str(platform or "bilibili").strip(),
                "snapshot": snapshot,
            },
        )
        return code == 200 and bool(resp.get("ok"))
