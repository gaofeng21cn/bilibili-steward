"""Contract C pluggable TaskProviders: `local-queue` and `matrix-http`."""
from __future__ import annotations

import hashlib, json, os, shutil, tempfile
from pathlib import Path
from typing import Any, Protocol
from .hub_client import MatrixHubClient
from .outbox import StewardOutbox

def write_json_atomic(path: Path, doc: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    with tmp.open("w", encoding="utf-8") as fh:
        fh.write(json.dumps(doc, ensure_ascii=False, indent=2) + "\n")
        fh.flush(); os.fsync(fh.fileno())
    os.replace(tmp, path)

class TaskProvider(Protocol):
    name: str
    def list_bindings(self) -> list[dict[str, Any]]: ...
    def peek_candidates(self, *, action_kinds: list[str] | None = None, limit: int = 256) -> list[dict[str, Any]]: ...
    def claim_item(self, item: dict[str, Any], *, worker_node: str, ttl_sec: int = 1200) -> dict[str, Any] | None: ...
    def heartbeat_lease(self, lease: dict[str, Any], *, worker_node: str, extend_sec: int = 600) -> None: ...
    def release_lease(self, lease: dict[str, Any], *, reason: str) -> None: ...
    def fetch_manifest(self, item_or_binding: dict[str, Any]) -> dict[str, Any] | None: ...
    def materialize_media(self, item: dict[str, Any], manifest: dict[str, Any], scratch_dir: Path, *, include_video: bool = True, include_cover: bool = True) -> dict[str, Any]: ...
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
        return json.loads(self.queue_path.read_text(encoding="utf-8")) if self.queue_path.is_file() else {"schema": "bilibili_steward.local_queue.v1", "items": []}

    def _update_item(self, payload: dict[str, Any], keys: tuple[str, ...], *, set_published: bool = False) -> dict[str, Any]:
        doc, ek = self._load(), str(payload.get("episode_key") or "")
        for it in doc.get("items") or []:
            if str(it.get("episode_key") or it.get("work_id") or "") == ek:
                if set_published:
                    it["live_state"] = payload.get("live_state", "published")
                for k in keys:
                    if set_published or payload.get(k) is not None:
                        it[k] = payload.get(k)
                break
        write_json_atomic(self.queue_path, doc)
        return {"ok": True}

    def list_bindings(self) -> list[dict[str, Any]]:
        return [dict(x) for x in (self._load().get("items") or []) if str(x.get("live_state") or "") == "published"]

    def peek_candidates(self, *, action_kinds: list[str] | None = None, limit: int = 256) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for it in self._load().get("items") or []:
            act = str(it.get("action_kind") or "publish_new").strip()
            if str(it.get("live_state") or "unpublished") != "unpublished" or not it.get("publish_approved", True) or (action_kinds and act not in action_kinds):
                continue
            ek = str(it.get("episode_key") or it.get("work_id") or "")
            out.append({"episode_key": ek, "item_id": str(it.get("item_id") or it.get("work_id") or ek), "action_kind": act, **{k: it.get(k) for k in ("pillar_id", "wave_id", "unlock_order")}, "composition_mode": it.get("composition_mode") or "", "source_rel_dir": str(it.get("source_rel_dir") or ""), "input_payload": dict(it)})
            if len(out) >= limit:
                break
        return out

    def claim_item(self, item: dict[str, Any], *, worker_node: str, ttl_sec: int = 1200) -> dict[str, Any] | None:
        return {"lease_id": f"local:{item['episode_key']}", "claim_token": "local", **item}
    def heartbeat_lease(self, lease: dict[str, Any], *, worker_node: str, extend_sec: int = 600) -> None: return
    def release_lease(self, lease: dict[str, Any], *, reason: str) -> None: return
    def fetch_manifest(self, item_or_binding: dict[str, Any]) -> dict[str, Any] | None:
        mp = item_or_binding.get("manifest_path") or (item_or_binding.get("input_payload") or {}).get("manifest_path")
        return json.loads(Path(str(mp)).read_text(encoding="utf-8")) if mp and Path(str(mp)).is_file() else None

    def materialize_media(self, item: dict[str, Any], manifest: dict[str, Any], scratch_dir: Path, *, include_video: bool = True, include_cover: bool = True) -> dict[str, Any]:
        inp = item.get("input_payload") or {}
        vid, cov = str(inp.get("video_path") or ""), str(inp.get("cover_path") or "")
        if (include_video and not vid) or (include_cover and not cov):
            return {"ok": False, "error": "local_queue_missing_media_paths"}
        if (include_video and not Path(vid).is_file()) or (include_cover and not Path(cov).is_file()):
            return {"ok": False, "error": "local_queue_media_file_missing"}
        return {"ok": True, "cleanup": False, **({"video_path": Path(vid), "video_sha256": str(inp.get("video_sha256") or "")} if include_video else {}), **({"cover_path": Path(cov), "cover_sha256": str(inp.get("cover_sha256") or "")} if include_cover else {})}

    def record_publish_ack(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._update_item(payload, ("note_id", "published_at", "scheduled_publish_at"), set_published=True)
    def record_binding_metadata(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._update_item(payload, ("pinned_comment_rpid", "pinned_comment_status", "scheduled_publish_at", "published_at"))
    def flush_outbox(self) -> dict[str, int]: return {"delivered": 0, "retried": 0, "failed_permanent": 0, "skipped": 0}
    def pending_outbox_count(self) -> int: return 0
    def send_node_heartbeat(self, *, worker_node: str, slots: dict[str, Any], status: str = "online") -> None: return
    def push_metrics_snapshot(self, *, account_id: str, snapshot: dict[str, Any], platform: str = "bilibili") -> bool: return False

class MatrixHttpTaskProvider:
    """Matrix v3 HTTP provider consuming `target_platform=bilibili` leases over LAN/Tailscale."""
    name = "matrix-http"

    def __init__(self, *, account_id: str, channel_id: str = "bilibili-longform", target_platform: str = "bilibili", hub_client: MatrixHubClient, outbox: StewardOutbox, account_dir: Path | None = None) -> None:
        self.account_id, self.channel_id, self.target_platform = str(account_id).strip(), str(channel_id).strip(), str(target_platform).strip()
        self.hub, self.outbox = hub_client, outbox
        self.account_dir = Path(account_dir).expanduser() if account_dir else None
        self._work_meta_cache: dict[str, tuple[int, dict[str, Any]]] = {}

    def _load_local_work_meta(self, ident: str) -> dict[str, Any]:
        wid = str(ident or "").strip().rsplit(":", 1)[-1]
        if self.account_dir is None or not wid:
            return {}
        wp = self.account_dir / "bilibili" / f"{wid}.bili.json"
        try:
            st_ns = wp.stat().st_mtime_ns
        except OSError:
            return {}
        if (cached := self._work_meta_cache.get(wid)) is not None and cached[0] == st_ns:
            return cached[1]
        try:
            doc = json.loads(wp.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
        if not isinstance(doc, dict):
            return {}
        meta = {"work_id": str(doc.get("work_id") or wid), "pillar_id": doc.get("pillar_id") or doc.get("editorial_pillar"), "wave_id": doc.get("wave_id"), "unlock_order": doc.get("unlock_order"), "composition_mode": doc.get("composition_mode") or ""}
        self._work_meta_cache[wid] = (st_ns, meta)
        return meta

    def list_bindings(self) -> list[dict[str, Any]]:
        code, resp = self.hub.get_json("/v1/live-bindings", params={"platform": self.target_platform, "account_id": self.account_id, "channel_id": self.channel_id, "limit": 1000})
        if code != 200 or not resp.get("ok"):
            return []
        out: list[dict[str, Any]] = []
        for x in resp.get("items") or []:
            if not isinstance(x, dict):
                continue
            row = dict(x)
            if meta := self._load_local_work_meta(str(row.get("item_id") or row.get("work_id") or row.get("episode_key") or "")):
                if not row.get("item_id"):
                    row["item_id"] = meta["work_id"]
                for k in ("pillar_id", "wave_id"):
                    if not row.get(k) and meta.get(k):
                        row[k] = meta[k]
                if row.get("unlock_order") is None and meta.get("unlock_order") is not None:
                    row["unlock_order"] = meta["unlock_order"]
            out.append(row)
        return out

    def peek_candidates(self, *, action_kinds: list[str] | None = None, limit: int = 256) -> list[dict[str, Any]]:
        code, resp = self.hub.get_json("/v1/leases/peek", params={"account_id": self.account_id, "target_platform": self.target_platform, "channel_id": self.channel_id, "action_kinds": ",".join(action_kinds or ["publish_new"]), "limit": max(1, min(int(limit), 256))})
        if code != 200 or not resp.get("ok"):
            return []
        out: list[dict[str, Any]] = []
        for row in resp.get("leases") or []:
            inp = row.get("input_payload") or {}
            item_id = str(inp.get("item_id") or row.get("item_id") or str(row.get("episode_key") or "").rsplit(":", 1)[-1] or "")
            meta = self._load_local_work_meta(item_id or str(row.get("episode_key") or ""))
            pick = lambda k: next((src.get(k) for src in (row, inp, meta) if src.get(k) is not None), None)
            out.append({**row, "item_id": item_id or str(meta.get("work_id") or ""), "pillar_id": row.get("pillar_id") or inp.get("pillar_id") or meta.get("pillar_id"), "wave_id": row.get("wave_id") or inp.get("wave_id") or meta.get("wave_id"), "unlock_order": pick("unlock_order"), "composition_mode": str(row.get("composition_mode") or inp.get("composition_mode") or meta.get("composition_mode") or ""), "source_rel_dir": str(inp.get("source_rel_dir") or row.get("source_rel_dir") or ""), "title": str(inp.get("title") or row.get("title") or "")})
        return out

    def claim_item(self, item: dict[str, Any], *, worker_node: str, ttl_sec: int = 1200) -> dict[str, Any] | None:
        code, resp = self.hub.post_json("/v1/leases/claim", {"worker_node": worker_node, "role": "publisher", "action_kinds": [str(item.get("action_kind") or "publish_new").strip()], "capabilities": ["biliup", "publisher"], "account_id": self.account_id, "target_platform": self.target_platform, "channel_id": self.channel_id, "episode_key": str(item.get("episode_key") or "").strip(), "max_items": 1, "ttl_sec": int(ttl_sec)})
        return dict(leases[0]) if code == 200 and (leases := resp.get("leases") or []) else None

    def heartbeat_lease(self, lease: dict[str, Any], *, worker_node: str, extend_sec: int = 600) -> None:
        self.hub.post_json("/v1/leases/heartbeat", {"lease_id": lease.get("lease_id"), "claim_token": lease.get("claim_token"), "extend_sec": int(extend_sec), "worker_node": worker_node})
    def release_lease(self, lease: dict[str, Any], *, reason: str) -> None:
        self.hub.post_json("/v1/leases/release", {"lease_id": lease.get("lease_id"), "claim_token": lease.get("claim_token"), "reason": str(reason)[:240]})

    def _resolve_manifest_uri(self, obj: dict[str, Any]) -> str:
        inp = obj.get("input_payload") or {}
        if raw := str(obj.get("manifest_uri") or inp.get("manifest_uri") or "").strip().lstrip("/"):
            return "" if ("\\" in raw or raw.startswith("~") or any(not s or s in (".", "..") for s in raw.split("/"))) else raw
        return f"{rel}/work_build_manifest.json" if (rel := str(obj.get("source_rel_dir") or inp.get("source_rel_dir") or "").strip().rstrip("/")) else ""

    def fetch_manifest(self, item_or_binding: dict[str, Any]) -> dict[str, Any] | None:
        if not (uri := self._resolve_manifest_uri(item_or_binding)):
            return None
        inp = item_or_binding.get("input_payload") or {}
        exp_sha = str(item_or_binding.get("bundle_manifest_sha256") or inp.get("bundle_manifest_sha256") or "").strip().lower()
        if exp_sha and hasattr(self.hub, "download_artifact_to_file"):
            with tempfile.TemporaryDirectory(prefix="bili-manifest-") as td:
                dst = Path(td) / "manifest.json"
                dl = self.hub.download_artifact_to_file(uri, dst, expected_sha256=exp_sha)
                try:
                    doc = json.loads(dst.read_text(encoding="utf-8")) if dl.get("ok") else None
                except (OSError, ValueError):
                    return None
                if isinstance(doc, dict) and doc:
                    doc.setdefault("_manifest_uri", uri); doc.setdefault("_manifest_sha256", dl.get("sha256"))
                    return doc
                return None
        code, doc = self.hub.fetch_artifact_json(uri)
        if code == 200 and isinstance(doc, dict) and doc:
            if exp_sha and hashlib.sha256(json.dumps(doc, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest().lower() != exp_sha:
                return None
            return doc
        return None

    def materialize_media(self, item: dict[str, Any], manifest: dict[str, Any], scratch_dir: Path, *, include_video: bool = True, include_cover: bool = True) -> dict[str, Any]:
        if not (rel_dir := str(item.get("source_rel_dir") or (item.get("input_payload") or {}).get("source_rel_dir") or "").strip().rstrip("/")):
            return {"ok": False, "error": "missing_source_rel_dir"}
        files = manifest.get("files") if isinstance(manifest.get("files"), dict) else {}
        vid_name = next((f for f in files if f.endswith(".mp4")), "")
        cov_name = next((f for f in files if f.endswith((".jpg", ".jpeg", ".png")) and ("cover" in f.lower() or "封面" in f)), "")
        if (include_video and not vid_name) or (include_cover and not cov_name):
            return {"ok": False, "error": "manifest_missing_video_or_cover"}
        work_dir, cleanup = Path(tempfile.mkdtemp(prefix="bili-stage-", dir=str(scratch_dir))), True
        try:
            out: dict[str, Any] = {"ok": True, "stage_dir": work_dir, "cleanup": True}
            for enabled, label, fname in ((include_video, "video", vid_name), (include_cover, "cover", cov_name)):
                if not enabled:
                    continue
                dl = self.hub.download_artifact_to_file(f"{rel_dir}/{fname}", dst := work_dir / fname, expected_sha256=str((files.get(fname) or {}).get("sha256") or "").strip() or None)
                if not dl.get("ok"):
                    return {"ok": False, "error": f"{label}_download_failed:{dl}"}
                out[f"{label}_path"], out[f"{label}_sha256"] = dst, dl["sha256"]
            cleanup = False
            return out
        finally:
            if cleanup:
                shutil.rmtree(work_dir, ignore_errors=True)

    def record_publish_ack(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not (idem := str(payload.get("idempotency_key") or "").strip()):
            acct, act = str(payload.get("account_id") or "").strip(), str(payload.get("action_kind") or "publish_new").strip() or "publish_new"
            seed = {**{k: str(payload.get(k) or "").strip() for k in ("account_id", "episode_key", "lease_id", "note_id")}, "action_kind": act, "live_cover_sha256": str(payload.get("live_cover_sha256") or "").strip()[:24], "live_video_sha256": str(payload.get("live_video_sha256") or "").strip()[:24]}
            if copy_sha := str(payload.get("live_copy_sha256") or "").strip()[:24]:
                seed["live_copy_sha256"] = copy_sha
            idem = f"puback:{acct}:{act}:{hashlib.sha256(json.dumps(seed, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')).hexdigest()[:24]}"
            payload = {**payload, "idempotency_key": idem}
        return self.outbox.enqueue_and_flush(idempotency_key=idem, route="/v1/live-bindings/ack", payload=payload)

    def record_binding_metadata(self, payload: dict[str, Any]) -> dict[str, Any]:
        idem = f"bili-meta:{payload.get('episode_key') or ''}:{payload.get('pinned_comment_status') or ''}:{payload.get('pinned_comment_rpid') or ''}:{payload.get('scheduled_publish_at') or ''}"
        return self.outbox.enqueue_and_flush(idempotency_key=idem, route="/v1/live-bindings/metadata", payload=payload)
    def flush_outbox(self) -> dict[str, int]: return self.outbox.flush_pending(limit=32)
    def pending_outbox_count(self) -> int: return self.outbox.pending_count()
    def send_node_heartbeat(self, *, worker_node: str, slots: dict[str, Any], status: str = "online") -> None:
        self.hub.send_heartbeat(node_id=worker_node, role="publisher", capabilities=["biliup", "publisher"], slots=slots, status=status)
    def push_metrics_snapshot(self, *, account_id: str, snapshot: dict[str, Any], platform: str = "bilibili") -> bool:
        if not self.hub.configured:
            return False
        code, resp = self.hub.post_json("/v1/metrics/snapshot", {"account_id": str(account_id or self.account_id).strip(), "platform": str(platform or "bilibili").strip(), "snapshot": snapshot})
        return code == 200 and bool(resp.get("ok"))
