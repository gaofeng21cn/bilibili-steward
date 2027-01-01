"""Multi-account discovery and isolated supervisor for `bilibili-steward`."""
from __future__ import annotations

import datetime as dt
import json
import os
import shutil
import signal
import threading
import time
from pathlib import Path
from typing import Any, Callable

from .biliup_runner import BiliupRunner
from .daemon import BilibiliStewardDaemon
from .hub_client import MatrixHubClient
from .outbox import StewardOutbox
from .providers import MatrixHttpTaskProvider
from .scheduler import (
    CST,
    check_rate_guard,
    find_next_open_slot,
    parse_account_pillar_config,
    select_next_candidate,
    select_pin_eligible,
    summarize_published_bindings,
)


def default_accounts_root() -> Path:
    env_root = str(os.environ.get("OPL_MATRIX_REPO_ROOT") or "").strip()
    if env_root:
        return Path(env_root).expanduser() / "accounts"
    return Path.home() / "workspace" / "opl-ops-content-matrix.prod" / "accounts"


def resolve_account_cookie_path(account_id: str, cfg_cookie: str = "") -> Path:
    """Resolve cookie file path with container-friendly `BILI_OPS_COOKIES_DIR` override."""
    cookies_dir_raw = str(os.environ.get("BILI_OPS_COOKIES_DIR") or "").strip()
    if cookies_dir_raw:
        cdir = Path(cookies_dir_raw).expanduser()
        acct_under = account_id.replace("-", "_")
        candidates = [
            cdir / f"{account_id}.json",
            cdir / f"bilibili_cookies_{acct_under}.json",
        ]
        if cfg_cookie:
            candidates.append(cdir / Path(cfg_cookie).name)
        for cand in candidates:
            if cand.is_file():
                return cand
        return cdir / f"{account_id}.json"
    if cfg_cookie:
        return Path(cfg_cookie).expanduser()
    return Path.home() / ".config" / "opl" / f"bilibili_cookies_{account_id.replace('-', '_')}.json"


def discover_bilibili_accounts(
    accounts_root: Path,
    requested: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Discover all accounts declaring a `platforms.bilibili` block.

    Preserves strict isolation: standby (`enabled: false` or `reserved_standby`
    without `enabled: true`) accounts are returned for visibility only and are
    NEVER instantiated with a runner or allowed to claim leases.
    """
    root = Path(accounts_root).expanduser()
    if not root.is_dir():
        raise FileNotFoundError(f"accounts_root_not_found:{root}")
    found: dict[str, dict[str, Any]] = {}
    for ap in sorted(root.glob("*/account.json")):
        try:
            doc = json.loads(ap.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(doc, dict):
            continue
        plats = doc.get("platforms")
        bili = plats.get("bilibili") if isinstance(plats, dict) else None
        if not isinstance(bili, dict) or not bili:
            continue
        acct_id = str(doc.get("account_id") or ap.parent.name).strip()
        if not acct_id:
            continue
        enabled = bool(bili.get("enabled") is True)
        raw_status = str(bili.get("status") or "").strip().lower()
        is_standby = (not enabled) or (raw_status == "reserved_standby" and not enabled)
        cfg_cookie = str(bili.get("cookie_file") or "").strip()
        cookie_path = resolve_account_cookie_path(acct_id, cfg_cookie)
        channel_id = "bilibili-longform"
        channels = doc.get("channels")
        if isinstance(channels, dict):
            for ch_name, ch_cfg in channels.items():
                if isinstance(ch_cfg, dict) and str(ch_cfg.get("target_platform") or "").strip().lower() == "bilibili":
                    channel_id = str(ch_name).strip()
                    break
        rate_guard = bili.get("rate_guard") if isinstance(bili.get("rate_guard"), dict) else {}
        pillar_order, pillar_hints = parse_account_pillar_config(bili)
        found[acct_id] = {
            "account_id": acct_id,
            "account_dir": ap.parent,
            "display_name": str(bili.get("display_name") or doc.get("display_name") or acct_id),
            "status": raw_status or ("active" if enabled else "standby"),
            "enabled": enabled,
            "is_standby": is_standby,
            "activation_gate": str(bili.get("activation_gate") or ""),
            "uid": str(bili.get("uid") or ""),
            "cookie_file": cookie_path,
            "channel_id": channel_id,
            "rate_guard": rate_guard,
            "pillar_order": pillar_order,
            "pillar_hints": pillar_hints,
        }

    if requested:
        out: list[dict[str, Any]] = []
        for req_id in requested:
            key = str(req_id).strip()
            if not key:
                continue
            if key not in found:
                raise KeyError(f"bilibili_account_not_found:{key}")
            out.append(found[key])
        return out
    return [found[k] for k in sorted(found.keys())]


class MultiAccountBilibiliSupervisor:
    """Supervises multiple isolated Bilibili accounts in one lightweight process."""

    def __init__(
        self,
        *,
        accounts: list[dict[str, Any]],
        state_dir: Path,
        worker_node: str = "pub-bili",
        biliup_bin: str = "",
        hub_url: str = "",
        hub_token: str = "",
        allowed_hours_spec: str = "9-22",
        slot_hour: int = 18,
        slot_minute: int = 0,
        max_submissions_per_24h: int = 8,
        min_interval_minutes: float = 25.0,
        line: str = "",
        submit: str = "",
        provider_factory: Callable[[dict[str, Any], Path], tuple[Any, StewardOutbox | None]] | None = None,
        runner_factory: Callable[[dict[str, Any]], BiliupRunner] | None = None,
    ) -> None:
        self.accounts = list(accounts)
        self.standby_accounts = [a for a in self.accounts if a["is_standby"]]
        self.active_accounts = [a for a in self.accounts if not a["is_standby"]]
        self.state_dir = Path(state_dir).expanduser()
        self.worker_node = str(worker_node or "pub-bili").strip()
        self._outboxes: list[StewardOutbox] = []
        self._workers: list[tuple[dict[str, Any], BilibiliStewardDaemon]] = []

        for acct in self.active_accounts:
            aid = acct["account_id"]
            acct_state_dir = self.state_dir / "accounts" / aid
            acct_state_dir.mkdir(parents=True, exist_ok=True)
            if provider_factory is not None:
                provider, outbox = provider_factory(acct, acct_state_dir)
            else:
                client = MatrixHubClient(base_url=hub_url or None, bearer_token=hub_token or None)
                outbox = StewardOutbox(acct_state_dir / "steward-outbox.sqlite", client)
                provider = MatrixHttpTaskProvider(
                    account_id=aid,
                    channel_id=acct["channel_id"],
                    target_platform="bilibili",
                    hub_client=client,
                    outbox=outbox,
                    account_dir=acct.get("account_dir"),
                )
            if outbox is not None:
                self._outboxes.append(outbox)
            if runner_factory is not None:
                runner = runner_factory(acct)
            else:
                eff_bin = (
                    biliup_bin
                    or str(os.environ.get("BILI_OPS_BILIUP_BIN") or "").strip()
                    or shutil.which("biliup")
                    or str(Path.home() / ".local/bin/biliup")
                )
                runner = BiliupRunner(biliup_bin=eff_bin, cookie_file=acct["cookie_file"])
            rg = acct.get("rate_guard") or {}
            eff_max_24h = int(rg.get("max_submissions_per_24h") or max_submissions_per_24h)
            eff_min_int = float(rg.get("min_interval_minutes") or min_interval_minutes)
            daemon = BilibiliStewardDaemon(
                provider=provider,
                runner=runner,
                account_id=aid,
                worker_node=f"{self.worker_node}:{aid}",
                state_dir=acct_state_dir,
                allowed_hours_spec=allowed_hours_spec,
                slot_hour=slot_hour,
                slot_minute=slot_minute,
                max_submissions_per_24h=eff_max_24h,
                min_interval_minutes=eff_min_int,
                line=line,
                submit=submit,
                pillar_order=acct.get("pillar_order"),
                pillar_hints=acct.get("pillar_hints"),
            )
            self._workers.append((acct, daemon))

    def close(self) -> None:
        for ob in self._outboxes:
            try:
                ob.close()
            except Exception:
                pass
        self._outboxes.clear()

    def _standby_entry(self, acct: dict[str, Any]) -> dict[str, Any]:
        return {
            "account_id": acct["account_id"],
            "display_name": acct["display_name"],
            "mode": "standby",
            "enabled": False,
            "status": acct["status"],
            "activation_gate": acct["activation_gate"],
            "uid_configured": bool(acct["uid"]),
            "cookie_file": str(acct["cookie_file"]),
            "cookie_present": Path(acct["cookie_file"]).is_file(),
        }

    def _envelope(self, rows: list[dict[str, Any]]) -> dict[str, Any]:
        return {
            "ok": True,
            "mode": "multi-account",
            "active_count": len(self.active_accounts),
            "standby_count": len(self.standby_accounts),
            "accounts": rows,
        }

    def status_all(self) -> dict[str, Any]:
        rows = [self._standby_entry(a) for a in self.standby_accounts]
        for acct, d in self._workers:
            aid = acct["account_id"]
            try:
                bindings = d.provider.list_bindings()
                stats = summarize_published_bindings(
                    bindings,
                    pillar_order=d.pillar_order,
                    pillar_hints=d.pillar_hints,
                )
                next_slot = find_next_open_slot(stats["occupied_dates"], slot_hour=d.slot_hour, slot_minute=d.slot_minute)
                ok_rate, reason, meta = check_rate_guard(
                    bindings,
                    target_public_dt=next_slot,
                    max_submissions_per_24h=d.max_submissions_per_24h,
                    min_interval_minutes=d.min_interval_minutes,
                )
                cands = d.provider.peek_candidates(action_kinds=["publish_new"], limit=256)
                plan = select_next_candidate(
                    cands,
                    latest_pillar=stats["latest_pillar"],
                    pillar_order=d.pillar_order,
                    pillar_hints=d.pillar_hints,
                )
                pin_due = select_pin_eligible(bindings)
                rows.append(
                    {
                        "account_id": aid,
                        "display_name": acct["display_name"],
                        "mode": "active",
                        "enabled": True,
                        "channel_id": acct["channel_id"],
                        "published_count": len(bindings),
                        "latest_pillar": stats["latest_pillar"],
                        "next_open_slot": next_slot.isoformat(timespec="seconds") if next_slot else None,
                        "rate_guard": {"ok": ok_rate, "reason": reason, **meta},
                        "eligible_queue_count": plan["eligible_count"],
                        "by_pillar_counts": plan["by_pillar_counts"],
                        "next_candidate": plan["selected"]["item_id"] if plan["selected"] else None,
                        "pin_due_count": len(pin_due),
                        "outbox_pending": d.provider.pending_outbox_count(),
                    }
                )
            except Exception as exc:
                rows.append({"account_id": aid, "mode": "active", "enabled": True, "ok": False, "error": str(exc)[:240]})
        return self._envelope(rows)

    def plan_all(self) -> dict[str, Any]:
        rows = [self._standby_entry(a) for a in self.standby_accounts]
        for acct, d in self._workers:
            aid = acct["account_id"]
            try:
                bindings = d.provider.list_bindings()
                stats = summarize_published_bindings(
                    bindings,
                    pillar_order=d.pillar_order,
                    pillar_hints=d.pillar_hints,
                )
                next_slot = find_next_open_slot(stats["occupied_dates"], slot_hour=d.slot_hour, slot_minute=d.slot_minute)
                cands = d.provider.peek_candidates(action_kinds=["publish_new"], limit=256)
                plan = select_next_candidate(
                    cands,
                    latest_pillar=stats["latest_pillar"],
                    pillar_order=d.pillar_order,
                    pillar_hints=d.pillar_hints,
                )
                rows.append(
                    {
                        "account_id": aid,
                        "mode": "active",
                        "enabled": True,
                        "next_open_slot": next_slot.isoformat(timespec="seconds") if next_slot else None,
                        **plan,
                    }
                )
            except Exception as exc:
                rows.append({"account_id": aid, "mode": "active", "enabled": True, "ok": False, "error": str(exc)[:240]})
        return self._envelope(rows)

    def run_once_all(
        self,
        *,
        dry_run: bool = False,
        should_stop: Callable[[], bool] | None = None,
    ) -> dict[str, Any]:
        rows = [self._standby_entry(a) for a in self.standby_accounts]
        for acct, d in self._workers:
            aid = acct["account_id"]
            if should_stop is not None and should_stop():
                rows.append({"account_id": aid, "mode": "active", "enabled": True, "action": "skipped", "reason": "draining_sigterm"})
                continue
            try:
                summary = d.run_once(dry_run=dry_run)
                rows.append({"account_id": aid, "mode": "active", "enabled": True, **summary})
            except Exception as exc:
                rows.append({"account_id": aid, "mode": "active", "enabled": True, "ok": False, "error": str(exc)[:240]})
        return self._envelope(rows)

    def pin_pending_all(self) -> dict[str, Any]:
        rows = [self._standby_entry(a) for a in self.standby_accounts]
        for acct, d in self._workers:
            aid = acct["account_id"]
            try:
                rows.append({"account_id": aid, "mode": "active", "enabled": True, **d.run_pin_pending()})
            except Exception as exc:
                rows.append({"account_id": aid, "mode": "active", "enabled": True, "ok": False, "error": str(exc)[:240]})
        return self._envelope(rows)

    def sync_metrics_all(self) -> dict[str, Any]:
        rows = [self._standby_entry(a) for a in self.standby_accounts]
        for acct, d in self._workers:
            aid = acct["account_id"]
            try:
                ok = d._sync_metrics_if_due(force=True)
                rows.append({"account_id": aid, "mode": "active", "enabled": True, "ok": ok, "metrics_path": str(d.metrics_path)})
            except Exception as exc:
                rows.append({"account_id": aid, "mode": "active", "enabled": True, "ok": False, "error": str(exc)[:240]})
        return self._envelope(rows)

    def flush_all_outboxes(self) -> int:
        flushed = 0
        for _acct, d in self._workers:
            try:
                d.provider.flush_outbox()
                flushed += 1
            except Exception:
                pass
        return flushed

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
                    snap = self.run_once_all(dry_run=False, should_stop=ev.is_set)
                    snap["ts"] = dt.datetime.now(CST).isoformat(timespec="seconds")
                    print(json.dumps(snap, ensure_ascii=False), flush=True)
                except KeyboardInterrupt:
                    ev.set()
                    break
                except Exception as exc:
                    print(
                        json.dumps(
                            {"ts": dt.datetime.now(CST).isoformat(timespec="seconds"), "ok": False, "error": str(exc)[:400]},
                            ensure_ascii=False,
                        ),
                        flush=True,
                    )
                if ev.wait(max(10.0, float(poll_interval_sec))):
                    break
            return 0
        finally:
            self.flush_all_outboxes()
            for sig, prev in installed_signals.items():
                try:
                    signal.signal(sig, prev)
                except Exception:
                    pass
