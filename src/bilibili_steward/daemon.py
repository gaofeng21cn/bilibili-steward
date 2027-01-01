"""Zero-token deterministic publishing daemon for Bilibili longform channels."""
from __future__ import annotations

import datetime as dt
import json
import os
import shutil
import signal
import threading
import time
from pathlib import Path
from typing import Any

from .biliup_runner import BiliupRunner
from .providers import TaskProvider
from .scheduler import (
    CST,
    DEFAULT_PILLAR_ORDER,
    check_rate_guard,
    find_next_open_slot,
    in_allowed_hours,
    parse_allowed_hours,
    resolve_replace_video_dtime,
    select_next_candidate,
    select_pin_eligible,
    summarize_published_bindings,
)


def _now_cst() -> dt.datetime:
    return dt.datetime.now(CST)


class _LeaseHeartbeater:
    def __init__(self, provider: TaskProvider, lease: dict[str, Any], worker_node: str, interval_sec: float = 90.0) -> None:
        self._provider = provider
        self._lease = lease
        self._worker_node = worker_node
        self._interval = interval_sec
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def __enter__(self) -> "_LeaseHeartbeater":
        def _loop() -> None:
            while not self._stop.wait(self._interval):
                try:
                    self._provider.heartbeat_lease(self._lease, worker_node=self._worker_node, extend_sec=600)
                except Exception:
                    pass

        self._thread = threading.Thread(target=_loop, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *_exc: Any) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)


class BilibiliStewardDaemon:
    """Runs single deterministic tick or continuous keep-alive loop."""

    def __init__(
        self,
        *,
        provider: TaskProvider,
        runner: BiliupRunner,
        account_id: str,
        worker_node: str = "pub-bili",
        state_dir: Path,
        allowed_hours_spec: str = "9-22",
        slot_hour: int = 18,
        slot_minute: int = 0,
        max_submissions_per_24h: int = 8,
        min_interval_minutes: float = 25.0,
        min_swap_interval_sec: float = 30.0,
        cooldown_on_risk_sec: int = 3600 * 6,
        metrics_interval_sec: int = 3600 * 6,
        line: str = "",
        submit: str = "",
        pillar_order: tuple[str, ...] | None = None,
        pillar_hints: dict[str, tuple[str, ...]] | None = None,
        scratch_dir: Path | None = None,
    ) -> None:
        self.provider = provider
        self.runner = runner
        self.account_id = account_id
        self.worker_node = worker_node
        self.state_dir = state_dir
        stage_env = str(os.environ.get("BILI_OPS_STAGE_DIR") or "").strip()
        if scratch_dir is not None:
            self.scratch_dir = Path(scratch_dir).expanduser()
        elif stage_env:
            safe_acct = "".join(ch if (ch.isalnum() or ch in "._-") else "_" for ch in str(account_id or "default")) or "default"
            self.scratch_dir = Path(stage_env).expanduser() / safe_acct
        else:
            self.scratch_dir = state_dir / "stage"
        self.metrics_path = state_dir / "metrics_snapshot.json"
        self.allowed_hours = parse_allowed_hours(allowed_hours_spec)
        self.slot_hour = int(slot_hour)
        self.slot_minute = int(slot_minute)
        self.max_submissions_per_24h = int(max_submissions_per_24h)
        self.min_interval_minutes = float(min_interval_minutes)
        self.min_swap_interval_sec = float(min_swap_interval_sec)
        self.cooldown_on_risk_sec = int(cooldown_on_risk_sec)
        self.metrics_interval_sec = int(metrics_interval_sec)
        self.line = line
        self.submit = submit
        self.pillar_order: tuple[str, ...] = tuple(pillar_order) if pillar_order else DEFAULT_PILLAR_ORDER
        self.pillar_hints: dict[str, tuple[str, ...]] | None = dict(pillar_hints) if pillar_hints is not None else None
        self.cooldown_until: dt.datetime | None = None
        self._last_metrics_ts: float = 0.0
        self._last_swap_ts: float = 0.0
        self.publishes_verified_in_session = 0
        self.swaps_verified_in_session = 0
        self.cover_swaps_verified_in_session = 0
        self.pins_verified_in_session = 0
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.scratch_dir.mkdir(parents=True, exist_ok=True)

    def _sync_metrics_if_due(self, *, force: bool = False) -> bool:
        now_m = time.monotonic()
        if not force and (now_m - self._last_metrics_ts) < self.metrics_interval_sec:
            return False
        res = self.runner.fetch_analytics_overview()
        snap = {
            "schema": "bilibili_steward.metrics.v1",
            "account_id": self.account_id,
            "captured_at": _now_cst().isoformat(timespec="seconds"),
            "ok": bool(res.get("ok")),
            "overview": res.get("overview") or {},
        }
        tmp = self.metrics_path.with_name(f".{self.metrics_path.name}.tmp.{os.getpid()}")
        with tmp.open("w", encoding="utf-8") as fh:
            fh.write(json.dumps(snap, ensure_ascii=False, indent=2) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.metrics_path)
        self._last_metrics_ts = now_m
        if snap["ok"]:
            try:
                self.provider.push_metrics_snapshot(
                    account_id=self.account_id,
                    platform="bilibili",
                    snapshot=snap,
                )
            except Exception:
                pass
        return bool(res.get("ok"))

    def run_pin_pending(self, *, bindings: list[dict[str, Any]] | None = None, now_dt: dt.datetime | None = None) -> dict[str, Any]:
        now = (now_dt or _now_cst()).astimezone(CST)
        rows = bindings if bindings is not None else self.provider.list_bindings()
        eligible = select_pin_eligible(rows, now_dt=now)
        pinned_items: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        for row in eligible:
            bvid = str(row.get("note_id") or row.get("bvid") or "").strip()
            ek = str(row.get("episode_key") or "").strip()
            existing_rpid = str(row.get("pinned_comment_rpid") or "").strip() or None
            comment_text = ""
            if not existing_rpid:
                manifest = self.provider.fetch_manifest(row)
                comment_text = str((manifest or {}).get("pinned_sources_comment") or "").strip()
                if not comment_text:
                    errors.append({"episode_key": ek, "bvid": bvid, "error": "missing_pinned_sources_comment"})
                    continue

            def _persist_rpid(new_rpid: str, _ek: str = ek) -> None:
                self.provider.record_binding_metadata(
                    {
                        "episode_key": _ek,
                        "platform": "bilibili",
                        "pinned_comment_rpid": new_rpid,
                        "pinned_comment_status": "posted_unpinned",
                        "worker_node": self.worker_node,
                    }
                )

            res = self.runner.pin_comment(
                bvid=bvid,
                comment_text=comment_text,
                existing_rpid=existing_rpid,
                on_rpid_created=_persist_rpid,
            )
            if res.get("ok"):
                self.provider.record_binding_metadata(
                    {
                        "episode_key": ek,
                        "platform": "bilibili",
                        "pinned_comment_rpid": res.get("rpid"),
                        "pinned_comment_status": res.get("status"),
                        "worker_node": self.worker_node,
                    }
                )
                pinned_items.append({"episode_key": ek, "bvid": bvid, "rpid": res.get("rpid"), "status": res.get("status")})
                if res.get("pinned"):
                    self.pins_verified_in_session += 1
            else:
                errors.append({"episode_key": ek, "bvid": bvid, "error": res.get("error")})
        return {"eligible": len(eligible), "pinned": pinned_items, "errors": errors}

    def run_once(self, *, now_dt: dt.datetime | None = None, dry_run: bool = False) -> dict[str, Any]:
        now = (now_dt or _now_cst()).astimezone(CST)
        outbox_stats = self.provider.flush_outbox() if not dry_run else {"delivered": 0, "retried": 0, "failed_permanent": 0, "skipped": 1}
        bindings = self.provider.list_bindings()
        bindings_by_ek = {
            str(b.get("episode_key") or "").strip(): b
            for b in bindings
            if str(b.get("episode_key") or "").strip()
        }
        stats = summarize_published_bindings(
            bindings,
            pillar_order=self.pillar_order,
            pillar_hints=self.pillar_hints,
        )
        swap_candidates = [
            c
            for c in self.provider.peek_candidates(action_kinds=["swap_video"], limit=32)
            if str(c.get("action_kind") or "") == "swap_video"
        ]
        swap_cover_candidates = [
            c
            for c in self.provider.peek_candidates(action_kinds=["swap_cover"], limit=32)
            if str(c.get("action_kind") or "") == "swap_cover"
        ]
        candidates = self.provider.peek_candidates(action_kinds=["publish_new"], limit=256)
        plan = select_next_candidate(
            candidates,
            latest_pillar=stats["latest_pillar"],
            pillar_order=self.pillar_order,
            pillar_hints=self.pillar_hints,
        )
        next_slot = find_next_open_slot(
            stats["occupied_dates"],
            now_dt=now,
            slot_hour=self.slot_hour,
            slot_minute=self.slot_minute,
        )

        pin_summary: dict[str, Any] = {"eligible": 0, "pinned": [], "errors": []}
        if not dry_run:
            pin_summary = self.run_pin_pending(bindings=bindings, now_dt=now)
            if pin_summary["pinned"]:
                self._sync_metrics_if_due(force=True)
            else:
                self._sync_metrics_if_due(force=False)

        cooldown_active = bool(self.cooldown_until is not None and now < self.cooldown_until)
        allowed_now = in_allowed_hours(now, self.allowed_hours)
        swap_result: dict[str, Any] = {"action": "skipped", "reason": "queue_idle"}
        if swap_candidates:
            if cooldown_active:
                swap_result = {
                    "action": "skipped",
                    "reason": f"cooldown_until:{self.cooldown_until.isoformat(timespec='seconds')}",
                }
            elif not allowed_now:
                swap_result = {"action": "skipped", "reason": f"outside_allowed_hours:{now.hour}"}
            elif self._last_swap_ts > 0 and (time.monotonic() - self._last_swap_ts) < self.min_swap_interval_sec:
                swap_result = {"action": "skipped", "reason": "swap_interval_guard"}
            else:
                deferred_swaps: list[dict[str, Any]] = []
                selected_swap: tuple[dict[str, Any], dict[str, Any], str, int | None, str | None, str] | None = None
                for sc in swap_candidates:
                    ek = str(sc.get("episode_key") or "").strip()
                    inp_lb = (sc.get("input_payload") or {}).get("live_binding")
                    lb_merged: dict[str, Any] = {
                        **(bindings_by_ek.get(ek) or {}),
                        **(inp_lb if isinstance(inp_lb, dict) else {}),
                    }
                    bvid = str(lb_merged.get("note_id") or lb_merged.get("bvid") or "").strip()
                    if not bvid:
                        deferred_swaps.append({"episode_key": ek, "reason": "missing_bvid"})
                        continue
                    dtime_ts, dtime_iso, dtime_status = resolve_replace_video_dtime(lb_merged, now_dt=now)
                    if dtime_status == "defer_outside_edit_window":
                        deferred_swaps.append(
                            {"episode_key": ek, "bvid": bvid, "reason": dtime_status, "scheduled_publish_at": dtime_iso}
                        )
                        continue
                    selected_swap = (sc, lb_merged, bvid, dtime_ts, dtime_iso, dtime_status)
                    break

                if selected_swap is None:
                    swap_result = {"action": "skipped", "reason": "all_swaps_deferred", "deferred": deferred_swaps}
                elif dry_run:
                    sc, _lb, bvid, dtime_ts, dtime_iso, dtime_status = selected_swap
                    swap_result = {
                        "action": "would_swap",
                        "episode_key": sc["episode_key"],
                        "bvid": bvid,
                        "dtime_ts": dtime_ts,
                        "dtime_status": dtime_status,
                        "scheduled_publish_at": dtime_iso,
                    }
                else:
                    sc, lb_merged, bvid, dtime_ts, dtime_iso, dtime_status = selected_swap
                    swap_result = self._execute_swap_video(sc, lb_merged, bvid, dtime_ts, dtime_iso, dtime_status, now)
                    self._last_swap_ts = time.monotonic()
                    if self.cooldown_until is not None and now < self.cooldown_until:
                        cooldown_active = True

        swap_cover_result: dict[str, Any] = {"action": "skipped", "reason": "queue_idle"}
        if swap_result.get("action") in ("swapped", "failed", "would_swap"):
            swap_cover_result = {"action": "skipped", "reason": "yielded_to_swap_video"}
        elif swap_cover_candidates:
            if cooldown_active:
                swap_cover_result = {
                    "action": "skipped",
                    "reason": f"cooldown_until:{self.cooldown_until.isoformat(timespec='seconds')}",
                }
            elif not allowed_now:
                swap_cover_result = {"action": "skipped", "reason": f"outside_allowed_hours:{now.hour}"}
            elif self._last_swap_ts > 0 and (time.monotonic() - self._last_swap_ts) < self.min_swap_interval_sec:
                swap_cover_result = {"action": "skipped", "reason": "swap_interval_guard"}
            else:
                deferred_covers: list[dict[str, Any]] = []
                selected_cover: tuple[dict[str, Any], dict[str, Any], str, int | None, str | None, str] | None = None
                for sc in swap_cover_candidates:
                    ek = str(sc.get("episode_key") or "").strip()
                    inp_lb = (sc.get("input_payload") or {}).get("live_binding")
                    lb_merged: dict[str, Any] = {
                        **(bindings_by_ek.get(ek) or {}),
                        **(inp_lb if isinstance(inp_lb, dict) else {}),
                    }
                    bvid = str(lb_merged.get("note_id") or lb_merged.get("bvid") or "").strip()
                    if not bvid:
                        deferred_covers.append({"episode_key": ek, "reason": "missing_bvid"})
                        continue
                    dtime_ts, dtime_iso, dtime_status = resolve_replace_video_dtime(lb_merged, now_dt=now)
                    if dtime_status == "defer_outside_edit_window":
                        deferred_covers.append(
                            {"episode_key": ek, "bvid": bvid, "reason": dtime_status, "scheduled_publish_at": dtime_iso}
                        )
                        continue
                    selected_cover = (sc, lb_merged, bvid, dtime_ts, dtime_iso, dtime_status)
                    break

                if selected_cover is None:
                    swap_cover_result = {"action": "skipped", "reason": "all_swaps_deferred", "deferred": deferred_covers}
                elif dry_run:
                    sc, _lb, bvid, dtime_ts, dtime_iso, dtime_status = selected_cover
                    swap_cover_result = {
                        "action": "would_swap",
                        "episode_key": sc["episode_key"],
                        "bvid": bvid,
                        "dtime_ts": dtime_ts,
                        "dtime_status": dtime_status,
                        "scheduled_publish_at": dtime_iso,
                    }
                else:
                    sc, lb_merged, bvid, dtime_ts, dtime_iso, dtime_status = selected_cover
                    swap_cover_result = self._execute_swap_cover(sc, lb_merged, bvid, dtime_ts, dtime_iso, dtime_status, now)
                    self._last_swap_ts = time.monotonic()
                    if self.cooldown_until is not None and now < self.cooldown_until:
                        cooldown_active = True

        publish_result: dict[str, Any] = {"action": "skipped", "reason": "none"}
        ok_rate, rate_reason, rate_meta = check_rate_guard(
            bindings,
            now_dt=now,
            target_public_dt=next_slot,
            max_submissions_per_24h=self.max_submissions_per_24h,
            min_interval_minutes=self.min_interval_minutes,
        )

        if swap_result.get("action") in ("swapped", "failed", "would_swap"):
            publish_result = {"action": "skipped", "reason": "yielded_to_swap_video"}
        elif swap_cover_result.get("action") in ("swapped", "failed", "would_swap"):
            publish_result = {"action": "skipped", "reason": "yielded_to_swap_cover"}
        elif cooldown_active:
            publish_result = {
                "action": "skipped",
                "reason": f"cooldown_until:{self.cooldown_until.isoformat(timespec='seconds')}",
            }
        elif not allowed_now:
            publish_result = {"action": "skipped", "reason": f"outside_allowed_hours:{now.hour}"}
        elif next_slot is None:
            publish_result = {"action": "skipped", "reason": "window_15d_full"}
        elif not ok_rate:
            publish_result = {"action": "skipped", "reason": f"rate_guard:{rate_reason}"}
        elif plan["selected"] is None:
            publish_result = {"action": "skipped", "reason": "queue_idle"}
        elif dry_run:
            publish_result = {
                "action": "would_publish",
                "episode_key": plan["selected"]["episode_key"],
                "item_id": plan["selected"]["item_id"],
                "pillar_id": plan["selected"]["pillar_id"],
                "target_dtime": next_slot.isoformat(timespec="seconds"),
            }
        else:
            publish_result = self._execute_publish(plan["selected"], next_slot, now)

        summary = {
            "ts": now.isoformat(timespec="seconds"),
            "provider": self.provider.name,
            "account_id": self.account_id,
            "worker_node": self.worker_node,
            "outbox_pending": self.provider.pending_outbox_count(),
            "outbox_flush": outbox_stats,
            "published_total": len(bindings),
            "latest_occupied_date": stats["latest_occupied_date"].isoformat() if stats["latest_occupied_date"] else None,
            "next_open_slot": next_slot.isoformat(timespec="seconds") if next_slot else None,
            "queue_eligible": plan["eligible_count"],
            "swap_pending": len(swap_candidates),
            "swap_cover_pending": len(swap_cover_candidates),
            "by_pillar_counts": plan["by_pillar_counts"],
            "rate_guard": {"ok": ok_rate, "reason": rate_reason, **rate_meta},
            "cooldown_state": "cooling" if cooldown_active else "ready",
            "cooldown_until": self.cooldown_until.isoformat(timespec="seconds") if self.cooldown_until else None,
            "publishes_verified_in_session": self.publishes_verified_in_session,
            "swaps_verified_in_session": self.swaps_verified_in_session,
            "cover_swaps_verified_in_session": self.cover_swaps_verified_in_session,
            "pins_verified_in_session": self.pins_verified_in_session,
            "pin_summary": pin_summary,
            "swap_result": swap_result,
            "swap_cover_result": swap_cover_result,
            "publish_result": publish_result,
        }
        if not dry_run:
            self.provider.send_node_heartbeat(
                worker_node=self.worker_node,
                slots={
                    "provider": self.provider.name,
                    "account_id": self.account_id,
                    "platform": "bilibili",
                    "rolling_24h": f"{rate_meta['rolling_24h_submissions']}/{self.max_submissions_per_24h}",
                    "queue_eligible": plan["eligible_count"],
                    "swap_pending": len(swap_candidates),
                    "swap_cover_pending": len(swap_cover_candidates),
                    "latest_occupied_date": summary["latest_occupied_date"],
                    "cooldown_state": summary["cooldown_state"],
                    "outbox_pending": summary["outbox_pending"],
                },
                status="degraded" if cooldown_active else "online",
            )
        return summary

    def _execute_swap_cover(
        self,
        cand: dict[str, Any],
        live_binding: dict[str, Any],
        bvid: str,
        dtime_ts: int | None,
        dtime_iso: str | None,
        dtime_status: str,
        now: dt.datetime,
    ) -> dict[str, Any]:
        lease = self.provider.claim_item(cand, worker_node=self.worker_node, ttl_sec=600)
        if lease is None:
            return {"action": "skipped", "reason": "claim_contended_or_blocked", "episode_key": cand["episode_key"], "bvid": bvid}

        stage_dir: Path | None = None
        try:
            with _LeaseHeartbeater(self.provider, lease, self.worker_node):
                manifest = self.provider.fetch_manifest(lease)
                if not manifest:
                    self.provider.release_lease(lease, reason="manifest_fetch_failed")
                    return {"action": "failed", "reason": "manifest_fetch_failed", "episode_key": lease["episode_key"], "bvid": bvid}
                mat = self.provider.materialize_media(
                    lease, manifest, self.scratch_dir, include_video=False, include_cover=True
                )
                if not mat.get("ok"):
                    self.provider.release_lease(lease, reason=str(mat.get("error") or "materialize_failed"))
                    return {"action": "failed", "reason": mat.get("error"), "episode_key": lease["episode_key"], "bvid": bvid}
                stage_dir = mat.get("stage_dir") if mat.get("cleanup") else None

                rep = self.runner.replace_cover(
                    bvid=bvid,
                    cover_path=Path(mat["cover_path"]),
                    dtime_ts=dtime_ts,
                )
                if not rep.get("ok"):
                    if rep.get("is_rate_limit") or rep.get("is_auth_error"):
                        self.cooldown_until = now + dt.timedelta(seconds=self.cooldown_on_risk_sec)
                    self.provider.release_lease(lease, reason=f"bili_swap_cover_{rep.get('error_code')}:{rep.get('error', '')[:120]}")
                    return {
                        "action": "failed",
                        "episode_key": lease["episode_key"],
                        "bvid": bvid,
                        "error_code": rep.get("error_code"),
                        "is_rate_limit": rep.get("is_rate_limit"),
                        "is_auth_error": rep.get("is_auth_error"),
                        "error": rep.get("error"),
                    }

                cov_sha = str(mat.get("cover_sha256") or "").strip()
                vid_sha = str(live_binding.get("live_video_sha256") or "").strip() or None
                pub_at = str(live_binding.get("published_at") or "").strip() or _now_cst().isoformat(timespec="seconds")
                eff_sched = dtime_iso if dtime_ts is not None else (str(live_binding.get("scheduled_publish_at") or "").strip() or None)
                self.provider.record_publish_ack(
                    {
                        "idempotency_key": f"bili-swap-cover:{lease['episode_key']}:{bvid}:{cov_sha[:12]}",
                        "lease_id": lease.get("lease_id"),
                        "claim_token": lease.get("claim_token"),
                        "episode_key": lease["episode_key"],
                        "platform": "bilibili",
                        "account_id": self.account_id,
                        "action_kind": "swap_cover",
                        "note_id": bvid,
                        "live_state": "published",
                        "live_video_sha256": vid_sha,
                        "live_cover_sha256": cov_sha,
                        "published_at": pub_at,
                        **({"scheduled_publish_at": eff_sched} if eff_sched else {}),
                        "worker_node": self.worker_node,
                    }
                )
                self.cover_swaps_verified_in_session += 1
                return {
                    "action": "swapped",
                    "episode_key": lease["episode_key"],
                    "bvid": bvid,
                    "cover_url": rep.get("cover_url"),
                    "dtime_status": dtime_status,
                    "scheduled_publish_at": eff_sched,
                }
        except Exception as exc:
            try:
                self.provider.release_lease(lease, reason=f"unexpected:{exc}")
            except Exception:
                pass
            return {"action": "failed", "episode_key": lease["episode_key"], "bvid": bvid, "error": str(exc)[:240]}
        finally:
            if stage_dir is not None and stage_dir.exists():
                shutil.rmtree(stage_dir, ignore_errors=True)

    def _execute_swap_video(
        self,
        cand: dict[str, Any],
        live_binding: dict[str, Any],
        bvid: str,
        dtime_ts: int | None,
        dtime_iso: str | None,
        dtime_status: str,
        now: dt.datetime,
    ) -> dict[str, Any]:
        lease = self.provider.claim_item(cand, worker_node=self.worker_node, ttl_sec=1800)
        if lease is None:
            return {"action": "skipped", "reason": "claim_contended_or_blocked", "episode_key": cand["episode_key"], "bvid": bvid}

        stage_dir: Path | None = None
        try:
            with _LeaseHeartbeater(self.provider, lease, self.worker_node):
                manifest = self.provider.fetch_manifest(lease)
                if not manifest:
                    self.provider.release_lease(lease, reason="manifest_fetch_failed")
                    return {"action": "failed", "reason": "manifest_fetch_failed", "episode_key": lease["episode_key"], "bvid": bvid}
                mat = self.provider.materialize_media(lease, manifest, self.scratch_dir, include_cover=False)
                if not mat.get("ok"):
                    self.provider.release_lease(lease, reason=str(mat.get("error") or "materialize_failed"))
                    return {"action": "failed", "reason": mat.get("error"), "episode_key": lease["episode_key"], "bvid": bvid}
                stage_dir = mat.get("stage_dir") if mat.get("cleanup") else None

                rep = self.runner.replace_video(
                    bvid=bvid,
                    video_path=Path(mat["video_path"]),
                    title=str(manifest["title"]),
                    desc=str(manifest["desc"]),
                    dynamic=str(manifest.get("dynamic") or ""),
                    tags=list(manifest.get("tags") or []),
                    tid=int(manifest["tid"]),
                    copyright_flag=int(manifest.get("copyright", 1)),
                    dtime_ts=dtime_ts,
                    aid=int(live_binding["aid"]) if live_binding.get("aid") else None,
                    cover_url=str(live_binding.get("bili_cover_url") or ""),
                    line=self.line,
                )
                if not rep.get("ok"):
                    if rep.get("is_rate_limit") or rep.get("is_auth_error"):
                        self.cooldown_until = now + dt.timedelta(seconds=self.cooldown_on_risk_sec)
                    self.provider.release_lease(lease, reason=f"bili_swap_{rep.get('error_code')}:{rep.get('error', '')[:120]}")
                    return {
                        "action": "failed",
                        "episode_key": lease["episode_key"],
                        "bvid": bvid,
                        "error_code": rep.get("error_code"),
                        "is_rate_limit": rep.get("is_rate_limit"),
                        "is_auth_error": rep.get("is_auth_error"),
                        "error": rep.get("error"),
                    }

                vid_sha = str(mat.get("video_sha256") or "").strip()
                cov_sha = str(live_binding.get("live_cover_sha256") or "").strip() or None
                pub_at = str(live_binding.get("published_at") or "").strip() or _now_cst().isoformat(timespec="seconds")
                eff_sched = dtime_iso if dtime_ts is not None else (str(live_binding.get("scheduled_publish_at") or "").strip() or None)
                self.provider.record_publish_ack(
                    {
                        "idempotency_key": f"bili-swap:{lease['episode_key']}:{bvid}:{vid_sha[:12]}",
                        "lease_id": lease.get("lease_id"),
                        "claim_token": lease.get("claim_token"),
                        "episode_key": lease["episode_key"],
                        "platform": "bilibili",
                        "account_id": self.account_id,
                        "action_kind": "swap_video",
                        "note_id": bvid,
                        "live_state": "published",
                        "live_video_sha256": vid_sha,
                        "live_cover_sha256": cov_sha,
                        "published_at": pub_at,
                        **({"scheduled_publish_at": eff_sched} if eff_sched else {}),
                        "worker_node": self.worker_node,
                    }
                )
                self.swaps_verified_in_session += 1
                return {
                    "action": "swapped",
                    "episode_key": lease["episode_key"],
                    "bvid": bvid,
                    "aid": rep.get("aid"),
                    "dtime_status": dtime_status,
                    "scheduled_publish_at": eff_sched,
                }
        except Exception as exc:
            try:
                self.provider.release_lease(lease, reason=f"unexpected:{exc}")
            except Exception:
                pass
            return {"action": "failed", "episode_key": lease["episode_key"], "bvid": bvid, "error": str(exc)[:240]}
        finally:
            if stage_dir is not None and stage_dir.exists():
                shutil.rmtree(stage_dir, ignore_errors=True)

    def _execute_publish(self, cand: dict[str, Any], next_slot: dt.datetime, now: dt.datetime) -> dict[str, Any]:
        lease = self.provider.claim_item(cand, worker_node=self.worker_node, ttl_sec=1200)
        if lease is None:
            return {"action": "skipped", "reason": "claim_contended_or_blocked", "episode_key": cand["episode_key"]}

        stage_dir: Path | None = None
        try:
            with _LeaseHeartbeater(self.provider, lease, self.worker_node):
                manifest = self.provider.fetch_manifest(lease)
                if not manifest:
                    self.provider.release_lease(lease, reason="manifest_fetch_failed")
                    return {"action": "failed", "reason": "manifest_fetch_failed", "episode_key": lease["episode_key"]}
                mat = self.provider.materialize_media(lease, manifest, self.scratch_dir)
                if not mat.get("ok"):
                    self.provider.release_lease(lease, reason=str(mat.get("error") or "materialize_failed"))
                    return {"action": "failed", "reason": mat.get("error"), "episode_key": lease["episode_key"]}
                stage_dir = mat.get("stage_dir") if mat.get("cleanup") else None

                dtime_ts = int(next_slot.timestamp())
                up = self.runner.upload_video(
                    video_path=Path(mat["video_path"]),
                    cover_path=Path(mat["cover_path"]),
                    title=str(manifest["title"]),
                    desc=str(manifest["desc"]),
                    dynamic=str(manifest.get("dynamic") or ""),
                    tags=list(manifest.get("tags") or []),
                    tid=int(manifest["tid"]),
                    copyright_flag=int(manifest.get("copyright", 1)),
                    dtime_ts=dtime_ts,
                    line=self.line,
                    submit=self.submit,
                )
                if not up.get("ok"):
                    if up.get("is_rate_limit") or up.get("is_auth_error"):
                        self.cooldown_until = now + dt.timedelta(seconds=self.cooldown_on_risk_sec)
                    self.provider.release_lease(lease, reason=f"biliup_{up.get('error_code')}:{up.get('error', '')[:120]}")
                    return {
                        "action": "failed",
                        "episode_key": lease["episode_key"],
                        "error_code": up.get("error_code"),
                        "is_rate_limit": up.get("is_rate_limit"),
                        "is_auth_error": up.get("is_auth_error"),
                        "error": up.get("error"),
                    }

                bvid = str(up.get("bvid") or "").strip()
                pub_at = _now_cst().isoformat(timespec="seconds")
                sched_iso = next_slot.isoformat(timespec="seconds")
                self.provider.record_publish_ack(
                    {
                        "idempotency_key": f"bili:{lease['episode_key']}:{bvid}",
                        "lease_id": lease.get("lease_id"),
                        "claim_token": lease.get("claim_token"),
                        "episode_key": lease["episode_key"],
                        "platform": "bilibili",
                        "account_id": self.account_id,
                        "action_kind": "publish_new",
                        "note_id": bvid,
                        "live_state": "published",
                        "live_video_sha256": mat.get("video_sha256"),
                        "live_cover_sha256": mat.get("cover_sha256"),
                        "published_at": pub_at,
                        "scheduled_publish_at": sched_iso,
                        "worker_node": self.worker_node,
                    }
                )
                self.publishes_verified_in_session += 1
                return {
                    "action": "published",
                    "episode_key": lease["episode_key"],
                    "bvid": bvid,
                    "scheduled_publish_at": sched_iso,
                    "pillar_id": cand.get("pillar_id"),
                }
        except Exception as exc:
            try:
                self.provider.release_lease(lease, reason=f"unexpected:{exc}")
            except Exception:
                pass
            return {"action": "failed", "episode_key": lease["episode_key"], "error": str(exc)[:240]}
        finally:
            if stage_dir is not None and stage_dir.exists():
                shutil.rmtree(stage_dir, ignore_errors=True)

    def serve_forever(
        self,
        *,
        poll_interval_sec: float = 60.0,
        stop_event: threading.Event | None = None,
    ) -> int:
        ev = stop_event or threading.Event()
        installed_signals: dict[int, Any] = {}
        if stop_event is None and threading.current_thread() is threading.main_thread():
            def _on_sig(_signum: int, _frame: Any) -> None:
                ev.set()

            for sig in (signal.SIGTERM, signal.SIGINT):
                installed_signals[sig] = signal.getsignal(sig)
                signal.signal(sig, _on_sig)
        try:
            while not ev.is_set():
                try:
                    summary = self.run_once(dry_run=False)
                    print(json.dumps(summary, ensure_ascii=False), flush=True)
                except KeyboardInterrupt:
                    ev.set()
                    break
                except Exception as exc:
                    print(
                        json.dumps(
                            {"ts": _now_cst().isoformat(timespec="seconds"), "ok": False, "error": str(exc)[:400]},
                            ensure_ascii=False,
                        ),
                        flush=True,
                    )
                if ev.wait(max(10.0, float(poll_interval_sec))):
                    break
            return 0
        finally:
            try:
                self.provider.flush_outbox()
            except Exception:
                pass
            for sig, prev in installed_signals.items():
                try:
                    signal.signal(sig, prev)
                except Exception:
                    pass
