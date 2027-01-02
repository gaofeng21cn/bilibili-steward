"""Zero-token deterministic publishing daemon for Bilibili longform channels."""
from __future__ import annotations

import datetime as dt, json, os, shutil, signal, threading, time
from pathlib import Path
from typing import Any, Callable
from .biliup_runner import BiliupRunner
from .providers import TaskProvider, write_json_atomic
from .scheduler import (
    CST, DEFAULT_PILLAR_ORDER, check_rate_guard, find_next_open_slot, in_allowed_hours,
    parse_allowed_hours, resolve_replace_video_dtime, select_next_candidate, select_pin_eligible, summarize_published_bindings,
)

def _now_cst() -> dt.datetime:
    return dt.datetime.now(CST)

def run_poll_loop(
    step: Callable[[threading.Event], dict[str, Any]], *,
    poll_interval_sec: float = 60.0, stop_event: threading.Event | None = None, on_exit: Callable[[], None] | None = None,
) -> int:
    ev, saved = stop_event or threading.Event(), {}
    if stop_event is None and threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGTERM, signal.SIGINT):
            saved[sig] = signal.getsignal(sig); signal.signal(sig, lambda _s, _f: ev.set())
    try:
        while not ev.is_set():
            try:
                print(json.dumps(step(ev), ensure_ascii=False), flush=True)
            except KeyboardInterrupt:
                ev.set(); break
            except Exception as exc:
                print(json.dumps({"ts": _now_cst().isoformat(timespec="seconds"), "ok": False, "error": str(exc)[:400]}, ensure_ascii=False), flush=True)
            if ev.wait(max(10.0, float(poll_interval_sec))):
                break
        return 0
    finally:
        if on_exit is not None:
            on_exit()
        for sig, prev in saved.items():
            try:
                signal.signal(sig, prev)
            except Exception:
                pass

class _LeaseHeartbeater:
    def __init__(self, provider: TaskProvider, lease: dict[str, Any], worker_node: str, interval_sec: float = 90.0) -> None:
        self._provider, self._lease, self._node, self._interval = provider, lease, worker_node, interval_sec
        self._stop, self._thread = threading.Event(), None

    def __enter__(self) -> "_LeaseHeartbeater":
        def _loop() -> None:
            while not self._stop.wait(self._interval):
                try:
                    self._provider.heartbeat_lease(self._lease, worker_node=self._node, extend_sec=600)
                except Exception:
                    pass
        self._thread = threading.Thread(target=_loop, daemon=True); self._thread.start()
        return self

    def __exit__(self, *_exc: Any) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)

class BilibiliStewardDaemon:
    """Runs single deterministic tick or continuous keep-alive loop."""

    def __init__(
        self, *, provider: TaskProvider, runner: BiliupRunner, account_id: str, worker_node: str = "pub-bili",
        state_dir: Path, allowed_hours_spec: str = "9-22", slot_hour: int = 18, slot_minute: int = 0,
        max_submissions_per_24h: int = 8, min_interval_minutes: float = 25.0, min_swap_interval_sec: float = 30.0,
        cooldown_on_risk_sec: int = 3600 * 6, metrics_interval_sec: int = 3600 * 6, line: str = "", submit: str = "",
        pillar_order: tuple[str, ...] | None = None, pillar_hints: dict[str, tuple[str, ...]] | None = None,
        scratch_dir: Path | None = None,
    ) -> None:
        self.provider, self.runner, self.account_id, self.worker_node, self.state_dir = provider, runner, account_id, worker_node, state_dir
        stage_env = str(os.environ.get("BILI_OPS_STAGE_DIR") or "").strip()
        safe_acct = "".join(ch if (ch.isalnum() or ch in "._-") else "_" for ch in str(account_id or "default")) or "default"
        self.scratch_dir = Path(scratch_dir).expanduser() if scratch_dir is not None else ((Path(stage_env).expanduser() / safe_acct) if stage_env else state_dir / "stage")
        self.metrics_path = state_dir / "metrics_snapshot.json"
        self.allowed_hours, self.slot_hour, self.slot_minute = parse_allowed_hours(allowed_hours_spec), int(slot_hour), int(slot_minute)
        self.max_submissions_per_24h, self.min_interval_minutes, self.min_swap_interval_sec = int(max_submissions_per_24h), float(min_interval_minutes), float(min_swap_interval_sec)
        self.cooldown_on_risk_sec, self.metrics_interval_sec, self.line, self.submit = int(cooldown_on_risk_sec), int(metrics_interval_sec), line, submit
        self.pillar_order: tuple[str, ...] = tuple(pillar_order) if pillar_order else DEFAULT_PILLAR_ORDER
        self.pillar_hints = dict(pillar_hints) if pillar_hints is not None else None
        self.cooldown_until: dt.datetime | None = None
        self._last_metrics_ts = self._last_swap_ts = 0.0
        self.publishes_verified_in_session = self.swaps_verified_in_session = self.cover_swaps_verified_in_session = self.pins_verified_in_session = 0
        self.state_dir.mkdir(parents=True, exist_ok=True); self.scratch_dir.mkdir(parents=True, exist_ok=True)

    def _cooldown_reason(self) -> str:
        return f"cooldown_until:{self.cooldown_until.isoformat(timespec='seconds')}"  # type: ignore[union-attr]

    def _sync_metrics_if_due(self, *, force: bool = False) -> bool:
        if not force and ((now_m := time.monotonic()) - self._last_metrics_ts) < self.metrics_interval_sec:
            return False
        now_m, res = time.monotonic(), self.runner.fetch_analytics_overview()
        snap = {"schema": "bilibili_steward.metrics.v1", "account_id": self.account_id, "captured_at": _now_cst().isoformat(timespec="seconds"), "ok": bool(res.get("ok")), "overview": res.get("overview") or {}}
        write_json_atomic(self.metrics_path, snap)
        self._last_metrics_ts = now_m
        if snap["ok"]:
            try:
                self.provider.push_metrics_snapshot(account_id=self.account_id, platform="bilibili", snapshot=snap)
            except Exception:
                pass
        return bool(res.get("ok"))

    def run_pin_pending(self, *, bindings: list[dict[str, Any]] | None = None, now_dt: dt.datetime | None = None) -> dict[str, Any]:
        eligible = select_pin_eligible(bindings if bindings is not None else self.provider.list_bindings(), now_dt=(now_dt or _now_cst()).astimezone(CST))
        pinned_items, errors = [], []
        for row in eligible:
            bvid, ek = str(row.get("note_id") or row.get("bvid") or "").strip(), str(row.get("episode_key") or "").strip()
            existing_rpid = str(row.get("pinned_comment_rpid") or "").strip() or None
            text = "" if existing_rpid else str((self.provider.fetch_manifest(row) or {}).get("pinned_sources_comment") or "").strip()
            if not existing_rpid and not text:
                errors.append({"episode_key": ek, "bvid": bvid, "error": "missing_pinned_sources_comment"}); continue
            save_meta = lambda rpid, status, _ek=ek: self.provider.record_binding_metadata({"episode_key": _ek, "platform": "bilibili", "pinned_comment_rpid": rpid, "pinned_comment_status": status, "worker_node": self.worker_node})
            res = self.runner.pin_comment(bvid=bvid, comment_text=text, existing_rpid=existing_rpid, on_rpid_created=lambda r: save_meta(r, "posted_unpinned"))
            if res.get("ok"):
                save_meta(res.get("rpid"), res.get("status"))
                pinned_items.append({"episode_key": ek, "bvid": bvid, "rpid": res.get("rpid"), "status": res.get("status")})
                self.pins_verified_in_session += 1 if res.get("pinned") else 0
            else:
                errors.append({"episode_key": ek, "bvid": bvid, "error": res.get("error")})
        return {"eligible": len(eligible), "pinned": pinned_items, "errors": errors}

    def _run_leased(
        self, cand: dict[str, Any], *, ttl_sec: int, include_video: bool, include_cover: bool,
        now: dt.datetime, reason_prefix: str, action: Callable[[dict[str, Any], dict[str, Any], dict[str, Any]], dict[str, Any]],
        on_ok: Callable[[dict[str, Any], dict[str, Any], dict[str, Any]], tuple[dict[str, Any], dict[str, Any]]], bvid: str = "",
    ) -> dict[str, Any]:
        extra = {"bvid": bvid} if bvid else {}
        if (lease := self.provider.claim_item(cand, worker_node=self.worker_node, ttl_sec=ttl_sec)) is None:
            return {"action": "skipped", "reason": "claim_contended_or_blocked", "episode_key": cand["episode_key"], **extra}
        stage_dir: Path | None = None
        try:
            with _LeaseHeartbeater(self.provider, lease, self.worker_node):
                if not (manifest := self.provider.fetch_manifest(lease)):
                    self.provider.release_lease(lease, reason="manifest_fetch_failed")
                    return {"action": "failed", "reason": "manifest_fetch_failed", "episode_key": lease["episode_key"], **extra}
                mat = self.provider.materialize_media(lease, manifest, self.scratch_dir, include_video=include_video, include_cover=include_cover)
                if not mat.get("ok"):
                    self.provider.release_lease(lease, reason=str(mat.get("error") or "materialize_failed"))
                    return {"action": "failed", "reason": mat.get("error"), "episode_key": lease["episode_key"], **extra}
                stage_dir = mat.get("stage_dir") if mat.get("cleanup") else None
                res = action(lease, manifest, mat)
                if not res.get("ok"):
                    if res.get("is_rate_limit") or res.get("is_auth_error"):
                        self.cooldown_until = now + dt.timedelta(seconds=self.cooldown_on_risk_sec)
                    self.provider.release_lease(lease, reason=f"{reason_prefix}_{res.get('error_code')}:{res.get('error', '')[:120]}")
                    return {"action": "failed", "episode_key": lease["episode_key"], **extra, **{k: res.get(k) for k in ("error_code", "is_rate_limit", "is_auth_error", "error")}}
                ack, result = on_ok(lease, mat, res)
                self.provider.record_publish_ack({"lease_id": lease.get("lease_id"), "claim_token": lease.get("claim_token"), "episode_key": lease["episode_key"], "platform": "bilibili", "account_id": self.account_id, "live_state": "published", "worker_node": self.worker_node, **ack})
                return result
        except Exception as exc:
            try:
                self.provider.release_lease(lease, reason=f"unexpected:{exc}")
            except Exception:
                pass
            return {"action": "failed", "episode_key": lease["episode_key"], **extra, "error": str(exc)[:240]}
        finally:
            if stage_dir is not None and stage_dir.exists():
                shutil.rmtree(stage_dir, ignore_errors=True)

    def _process_swap_queue(
        self, kind: str, cands: list[dict[str, Any]], bindings_by_ek: dict[str, dict[str, Any]],
        now: dt.datetime, dry_run: bool, cooldown_active: bool, allowed_now: bool,
    ) -> dict[str, Any]:
        if not cands:
            return {"action": "skipped", "reason": "queue_idle"}
        if cooldown_active:
            return {"action": "skipped", "reason": self._cooldown_reason()}
        if not allowed_now:
            return {"action": "skipped", "reason": f"outside_allowed_hours:{now.hour}"}
        if self._last_swap_ts > 0 and (time.monotonic() - self._last_swap_ts) < self.min_swap_interval_sec:
            return {"action": "skipped", "reason": "swap_interval_guard"}
        deferred, chosen = [], None
        for sc in cands:
            ek, inp_lb = str(sc.get("episode_key") or "").strip(), (sc.get("input_payload") or {}).get("live_binding")
            lb = {**(bindings_by_ek.get(ek) or {}), **(inp_lb if isinstance(inp_lb, dict) else {})}
            if not (bvid := str(lb.get("note_id") or lb.get("bvid") or "").strip()):
                deferred.append({"episode_key": ek, "reason": "missing_bvid"}); continue
            dtime_ts, dtime_iso, dtime_status = resolve_replace_video_dtime(lb, now_dt=now)
            if dtime_status == "defer_outside_edit_window":
                deferred.append({"episode_key": ek, "bvid": bvid, "reason": dtime_status, "scheduled_publish_at": dtime_iso}); continue
            chosen = (sc, lb, bvid, dtime_ts, dtime_iso, dtime_status); break
        if chosen is None:
            return {"action": "skipped", "reason": "all_swaps_deferred", "deferred": deferred}
        sc, lb, bvid, dtime_ts, dtime_iso, dtime_status = chosen
        if dry_run:
            return {"action": "would_swap", "episode_key": sc["episode_key"], "bvid": bvid, "dtime_ts": dtime_ts, "dtime_status": dtime_status, "scheduled_publish_at": dtime_iso}
        is_cover = kind == "swap_cover"
        pub_at = str(lb.get("published_at") or "").strip() or _now_cst().isoformat(timespec="seconds")
        eff_sched = dtime_iso if dtime_ts is not None else (str(lb.get("scheduled_publish_at") or "").strip() or None)
        def _act(_l: dict[str, Any], man: dict[str, Any], mat: dict[str, Any]) -> dict[str, Any]:
            return (
                self.runner.replace_cover(bvid=bvid, cover_path=Path(mat["cover_path"]), dtime_ts=dtime_ts) if is_cover
                else self.runner.replace_video(
                    bvid=bvid, video_path=Path(mat["video_path"]), title=str(man["title"]), desc=str(man["desc"]),
                    dynamic=str(man.get("dynamic") or ""), tags=list(man.get("tags") or []), tid=int(man["tid"]),
                    copyright_flag=int(man.get("copyright", 1)), dtime_ts=dtime_ts,
                    aid=int(lb["aid"]) if lb.get("aid") else None, cover_url=str(lb.get("bili_cover_url") or ""), line=self.line,
                )
            )
        def _ok(lease: dict[str, Any], mat: dict[str, Any], rep: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
            cov_sha = str(mat.get("cover_sha256") or "").strip() if is_cover else (str(lb.get("live_cover_sha256") or "").strip() or None)
            vid_sha = (str(lb.get("live_video_sha256") or "").strip() or None) if is_cover else str(mat.get("video_sha256") or "").strip()
            ack = {
                "idempotency_key": f"{'bili-swap-cover' if is_cover else 'bili-swap'}:{lease['episode_key']}:{bvid}:{((cov_sha if is_cover else vid_sha) or '')[:24]}",
                "action_kind": kind, "note_id": bvid, "live_video_sha256": vid_sha, "live_cover_sha256": cov_sha,
                "published_at": pub_at, **({"scheduled_publish_at": eff_sched} if eff_sched else {}),
            }
            if is_cover:
                self.cover_swaps_verified_in_session += 1
                return ack, {"action": "swapped", "episode_key": lease["episode_key"], "bvid": bvid, "cover_url": rep.get("cover_url"), "dtime_status": dtime_status, "scheduled_publish_at": eff_sched}
            self.swaps_verified_in_session += 1
            return ack, {"action": "swapped", "episode_key": lease["episode_key"], "bvid": bvid, "aid": rep.get("aid"), "dtime_status": dtime_status, "scheduled_publish_at": eff_sched}
        out = self._run_leased(sc, ttl_sec=600 if is_cover else 1800, include_video=not is_cover, include_cover=is_cover, now=now, reason_prefix="bili_swap_cover" if is_cover else "bili_swap", action=_act, on_ok=_ok, bvid=bvid)
        self._last_swap_ts = time.monotonic()
        return out

    def _execute_publish(self, cand: dict[str, Any], next_slot: dt.datetime, now: dt.datetime) -> dict[str, Any]:
        sched_iso = next_slot.isoformat(timespec="seconds")
        def _act(_l: dict[str, Any], man: dict[str, Any], mat: dict[str, Any]) -> dict[str, Any]:
            return self.runner.upload_video(
                video_path=Path(mat["video_path"]), cover_path=Path(mat["cover_path"]), title=str(man["title"]), desc=str(man["desc"]),
                dynamic=str(man.get("dynamic") or ""), tags=list(man.get("tags") or []), tid=int(man["tid"]),
                copyright_flag=int(man.get("copyright", 1)), dtime_ts=int(next_slot.timestamp()), line=self.line, submit=self.submit,
            )
        def _ok(lease: dict[str, Any], mat: dict[str, Any], up: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
            bvid = str(up.get("bvid") or "").strip()
            self.publishes_verified_in_session += 1
            return (
                {"idempotency_key": f"bili:{lease['episode_key']}:{bvid}", "action_kind": "publish_new", "note_id": bvid, "live_video_sha256": mat.get("video_sha256"), "live_cover_sha256": mat.get("cover_sha256"), "published_at": _now_cst().isoformat(timespec="seconds"), "scheduled_publish_at": sched_iso},
                {"action": "published", "episode_key": lease["episode_key"], "bvid": bvid, "scheduled_publish_at": sched_iso, "pillar_id": cand.get("pillar_id")},
            )
        return self._run_leased(cand, ttl_sec=1200, include_video=True, include_cover=True, now=now, reason_prefix="biliup", action=_act, on_ok=_ok)

    def run_once(self, *, now_dt: dt.datetime | None = None, dry_run: bool = False) -> dict[str, Any]:
        now = (now_dt or _now_cst()).astimezone(CST)
        outbox_stats = {"delivered": 0, "retried": 0, "failed_permanent": 0, "skipped": 1} if dry_run else self.provider.flush_outbox()
        bindings = self.provider.list_bindings()
        bindings_by_ek = {ek: b for b in bindings if (ek := str(b.get("episode_key") or "").strip())}
        stats = summarize_published_bindings(bindings, pillar_order=self.pillar_order, pillar_hints=self.pillar_hints)
        swap_cands = [c for c in self.provider.peek_candidates(action_kinds=["swap_video"], limit=32) if str(c.get("action_kind") or "") == "swap_video"]
        cov_cands = [c for c in self.provider.peek_candidates(action_kinds=["swap_cover"], limit=32) if str(c.get("action_kind") or "") == "swap_cover"]
        plan = select_next_candidate(self.provider.peek_candidates(action_kinds=["publish_new"], limit=256), latest_pillar=stats["latest_pillar"], pillar_order=self.pillar_order, pillar_hints=self.pillar_hints)
        next_slot = find_next_open_slot(stats["occupied_dates"], now_dt=now, slot_hour=self.slot_hour, slot_minute=self.slot_minute)
        pin_summary = {"eligible": 0, "pinned": [], "errors": []} if dry_run else self.run_pin_pending(bindings=bindings, now_dt=now)
        if not dry_run:
            self._sync_metrics_if_due(force=bool(pin_summary["pinned"]))
        cooldown, allowed = bool(self.cooldown_until and now < self.cooldown_until), in_allowed_hours(now, self.allowed_hours)
        swap_res = self._process_swap_queue("swap_video", swap_cands, bindings_by_ek, now, dry_run, cooldown, allowed)
        cooldown = cooldown or bool(self.cooldown_until and now < self.cooldown_until)
        cov_res = {"action": "skipped", "reason": "yielded_to_swap_video"} if swap_res.get("action") in ("swapped", "failed", "would_swap") else self._process_swap_queue("swap_cover", cov_cands, bindings_by_ek, now, dry_run, cooldown, allowed)
        cooldown = cooldown or bool(self.cooldown_until and now < self.cooldown_until)
        ok_rate, rate_reason, rate_meta = check_rate_guard(bindings, now_dt=now, target_public_dt=next_slot, max_submissions_per_24h=self.max_submissions_per_24h, min_interval_minutes=self.min_interval_minutes)
        if swap_res.get("action") in ("swapped", "failed", "would_swap"):
            pub_res = {"action": "skipped", "reason": "yielded_to_swap_video"}
        elif cov_res.get("action") in ("swapped", "failed", "would_swap"):
            pub_res = {"action": "skipped", "reason": "yielded_to_swap_cover"}
        elif cooldown:
            pub_res = {"action": "skipped", "reason": self._cooldown_reason()}
        elif not allowed:
            pub_res = {"action": "skipped", "reason": f"outside_allowed_hours:{now.hour}"}
        elif next_slot is None:
            pub_res = {"action": "skipped", "reason": "window_15d_full"}
        elif not ok_rate:
            pub_res = {"action": "skipped", "reason": f"rate_guard:{rate_reason}"}
        elif plan["selected"] is None:
            pub_res = {"action": "skipped", "reason": "queue_idle"}
        elif dry_run:
            pub_res = {"action": "would_publish", "episode_key": plan["selected"]["episode_key"], "item_id": plan["selected"]["item_id"], "pillar_id": plan["selected"]["pillar_id"], "target_dtime": next_slot.isoformat(timespec="seconds")}
        else:
            pub_res = self._execute_publish(plan["selected"], next_slot, now)
        summary = {
            "ts": now.isoformat(timespec="seconds"), "provider": self.provider.name, "account_id": self.account_id,
            "worker_node": self.worker_node, "outbox_pending": self.provider.pending_outbox_count(), "outbox_flush": outbox_stats,
            "published_total": len(bindings), "latest_occupied_date": stats["latest_occupied_date"].isoformat() if stats["latest_occupied_date"] else None,
            "next_open_slot": next_slot.isoformat(timespec="seconds") if next_slot else None,
            "queue_eligible": plan["eligible_count"], "swap_pending": len(swap_cands), "swap_cover_pending": len(cov_cands),
            "by_pillar_counts": plan["by_pillar_counts"], "rate_guard": {"ok": ok_rate, "reason": rate_reason, **rate_meta},
            "cooldown_state": "cooling" if cooldown else "ready", "cooldown_until": self.cooldown_until.isoformat(timespec="seconds") if self.cooldown_until else None,
            "publishes_verified_in_session": self.publishes_verified_in_session, "swaps_verified_in_session": self.swaps_verified_in_session,
            "cover_swaps_verified_in_session": self.cover_swaps_verified_in_session, "pins_verified_in_session": self.pins_verified_in_session,
            "pin_summary": pin_summary, "swap_result": swap_res, "swap_cover_result": cov_res, "publish_result": pub_res,
        }
        if not dry_run:
            self.provider.send_node_heartbeat(worker_node=self.worker_node, slots={"provider": self.provider.name, "account_id": self.account_id, "platform": "bilibili", "rolling_24h": f"{rate_meta['rolling_24h_submissions']}/{self.max_submissions_per_24h}", "queue_eligible": plan["eligible_count"], "swap_pending": len(swap_cands), "swap_cover_pending": len(cov_cands), "latest_occupied_date": summary["latest_occupied_date"], "cooldown_state": summary["cooldown_state"], "outbox_pending": summary["outbox_pending"]}, status="degraded" if cooldown else "online")
        return summary

    def serve_forever(self, *, poll_interval_sec: float = 60.0, stop_event: threading.Event | None = None) -> int:
        def _flush() -> None:
            try: self.provider.flush_outbox()
            except Exception: pass
        return run_poll_loop(lambda _ev: self.run_once(dry_run=False), poll_interval_sec=poll_interval_sec, stop_event=stop_event, on_exit=_flush)
