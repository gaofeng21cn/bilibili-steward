"""Multi-account discovery and isolated supervisor for `bilibili-steward`."""
from __future__ import annotations

import datetime as dt, json, os, shutil, threading
from pathlib import Path
from typing import Any, Callable
from .biliup_runner import BiliupRunner
from .daemon import BilibiliStewardDaemon, run_poll_loop
from .hub_client import MatrixHubClient
from .outbox import StewardOutbox
from .providers import MatrixHttpTaskProvider
from .scheduler import (
    CST, check_rate_guard, find_next_open_slot, parse_account_pillar_config,
    select_next_candidate, select_pin_eligible, summarize_published_bindings,
)

def default_biliup_bin() -> str:
    return str(os.environ.get("BILI_OPS_BILIUP_BIN") or "").strip() or shutil.which("biliup") or str(Path.home() / ".local/bin/biliup")

def default_accounts_root() -> Path:
    env_root = str(os.environ.get("OPL_MATRIX_REPO_ROOT") or "").strip()
    return (Path(env_root).expanduser() / "accounts") if env_root else (Path.home() / "workspace" / "opl-ops-content-matrix.prod" / "accounts")

def resolve_account_cookie_path(account_id: str, cfg_cookie: str = "") -> Path:
    """Resolve cookie file path with container-friendly `BILI_OPS_COOKIES_DIR` override."""
    if raw_dir := str(os.environ.get("BILI_OPS_COOKIES_DIR") or "").strip():
        cdir = Path(raw_dir).expanduser()
        cands = [cdir / f"{account_id}.json", cdir / f"bilibili_cookies_{account_id.replace('-', '_')}.json", *([cdir / Path(cfg_cookie).name] if cfg_cookie else [])]
        return next((c for c in cands if c.is_file()), cdir / f"{account_id}.json")
    return Path(cfg_cookie).expanduser() if cfg_cookie else Path.home() / ".config" / "opl" / f"bilibili_cookies_{account_id.replace('-', '_')}.json"

def discover_bilibili_accounts(accounts_root: Path, requested: list[str] | None = None) -> list[dict[str, Any]]:
    """Discover accounts declaring `platforms.bilibili`; standby accounts remain read-only."""
    if not (root := Path(accounts_root).expanduser()).is_dir():
        raise FileNotFoundError(f"accounts_root_not_found:{root}")
    found: dict[str, dict[str, Any]] = {}
    for ap in sorted(root.glob("*/account.json")):
        try:
            doc = json.loads(ap.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        bili = (doc.get("platforms") or {}).get("bilibili") if isinstance(doc, dict) and isinstance(doc.get("platforms"), dict) else None
        if not isinstance(bili, dict) or not bili or not (acct_id := str(doc.get("account_id") or ap.parent.name).strip()):
            continue
        enabled, raw_status = bool(bili.get("enabled") is True), str(bili.get("status") or "").strip().lower()
        channels = doc.get("channels") if isinstance(doc.get("channels"), dict) else {}
        channel_id = next((str(n).strip() for n, c in channels.items() if isinstance(c, dict) and str(c.get("target_platform") or "").strip().lower() == "bilibili"), "bilibili-longform")
        pillar_order, pillar_hints = parse_account_pillar_config(bili)
        found[acct_id] = {
            "account_id": acct_id, "account_dir": ap.parent, "display_name": str(bili.get("display_name") or doc.get("display_name") or acct_id),
            "status": raw_status or ("active" if enabled else "standby"), "enabled": enabled, "is_standby": not enabled,
            "activation_gate": str(bili.get("activation_gate") or ""), "uid": str(bili.get("uid") or ""),
            "cookie_file": resolve_account_cookie_path(acct_id, str(bili.get("cookie_file") or "").strip()),
            "channel_id": channel_id, "rate_guard": bili.get("rate_guard") if isinstance(bili.get("rate_guard"), dict) else {},
            "pillar_order": pillar_order, "pillar_hints": pillar_hints,
        }
    if not requested:
        return [found[k] for k in sorted(found)]
    out: list[dict[str, Any]] = []
    for req_id in requested:
        if key := str(req_id).strip():
            if key not in found:
                raise KeyError(f"bilibili_account_not_found:{key}")
            out.append(found[key])
    return out

def inspect_account_plan(
    provider: Any, *, pillar_order: tuple[str, ...] | None = None, pillar_hints: dict[str, tuple[str, ...]] | None = None,
    slot_hour: int = 18, slot_minute: int = 0, include_status: bool = False,
    max_submissions_per_24h: int = 8, min_interval_minutes: float = 25.0,
) -> tuple[dict[str, Any], dict[str, Any]]:
    pkw = {"pillar_order": pillar_order, "pillar_hints": pillar_hints} if pillar_order else {}
    bindings = provider.list_bindings()
    stats = summarize_published_bindings(bindings, **pkw)
    next_slot = find_next_open_slot(stats["occupied_dates"], slot_hour=slot_hour, slot_minute=slot_minute)
    plan = select_next_candidate(provider.peek_candidates(action_kinds=["publish_new"], limit=256), latest_pillar=stats["latest_pillar"], **pkw)
    base: dict[str, Any] = {"latest_occupied_date": stats["latest_occupied_date"].isoformat() if stats["latest_occupied_date"] else None, "next_open_slot": next_slot.isoformat(timespec="seconds") if next_slot else None}
    if include_status:
        ok_rate, reason, meta = check_rate_guard(bindings, target_public_dt=next_slot, max_submissions_per_24h=max_submissions_per_24h, min_interval_minutes=min_interval_minutes)
        base.update(published_count=len(bindings), latest_pillar=stats["latest_pillar"], rate_guard={"ok": ok_rate, "reason": reason, **meta}, eligible_queue_count=plan["eligible_count"], by_pillar_counts=plan["by_pillar_counts"], next_candidate=plan["selected"]["item_id"] if plan["selected"] else None, pin_due_count=len(select_pin_eligible(bindings)), outbox_pending=provider.pending_outbox_count())
    return base, plan

class MultiAccountBilibiliSupervisor:
    """Supervises multiple isolated Bilibili accounts in one lightweight process."""

    def __init__(
        self, *, accounts: list[dict[str, Any]], state_dir: Path, worker_node: str = "pub-bili",
        biliup_bin: str = "", hub_url: str = "", hub_token: str = "", allowed_hours_spec: str = "9-22",
        slot_hour: int = 18, slot_minute: int = 0, max_submissions_per_24h: int = 8, min_interval_minutes: float = 25.0,
        line: str = "", submit: str = "",
        provider_factory: Callable[[dict[str, Any], Path], tuple[Any, StewardOutbox | None]] | None = None,
        runner_factory: Callable[[dict[str, Any]], BiliupRunner] | None = None,
    ) -> None:
        self.accounts = list(accounts)
        self.standby_accounts, self.active_accounts = [a for a in self.accounts if a["is_standby"]], [a for a in self.accounts if not a["is_standby"]]
        self.state_dir, self.worker_node = Path(state_dir).expanduser(), str(worker_node or "pub-bili").strip()
        self._outboxes: list[StewardOutbox] = []
        self._workers: list[tuple[dict[str, Any], BilibiliStewardDaemon]] = []
        for acct in self.active_accounts:
            aid, acct_state = acct["account_id"], self.state_dir / "accounts" / acct["account_id"]
            acct_state.mkdir(parents=True, exist_ok=True)
            if provider_factory is not None:
                provider, outbox = provider_factory(acct, acct_state)
            else:
                client = MatrixHubClient(base_url=hub_url or None, bearer_token=hub_token or None)
                outbox = StewardOutbox(acct_state / "steward-outbox.sqlite", client)
                provider = MatrixHttpTaskProvider(account_id=aid, channel_id=acct["channel_id"], target_platform="bilibili", hub_client=client, outbox=outbox, account_dir=acct.get("account_dir"))
            if outbox is not None:
                self._outboxes.append(outbox)
            runner = runner_factory(acct) if runner_factory is not None else BiliupRunner(biliup_bin=biliup_bin or default_biliup_bin(), cookie_file=acct["cookie_file"])
            rg = acct.get("rate_guard") or {}
            self._workers.append((acct, BilibiliStewardDaemon(
                provider=provider, runner=runner, account_id=aid, worker_node=f"{self.worker_node}:{aid}",
                state_dir=acct_state, allowed_hours_spec=allowed_hours_spec, slot_hour=slot_hour, slot_minute=slot_minute,
                max_submissions_per_24h=int(rg.get("max_submissions_per_24h") or max_submissions_per_24h),
                min_interval_minutes=float(rg.get("min_interval_minutes") or min_interval_minutes),
                line=line, submit=submit, pillar_order=acct.get("pillar_order"), pillar_hints=acct.get("pillar_hints"),
            )))

    def close(self) -> None:
        for ob in self._outboxes:
            try: ob.close()
            except Exception: pass
        self._outboxes.clear()

    def _map_accounts(self, fn: Callable[[dict[str, Any], BilibiliStewardDaemon], dict[str, Any]], *, should_stop: Callable[[], bool] | None = None) -> dict[str, Any]:
        rows: list[dict[str, Any]] = [
            {"account_id": a["account_id"], "display_name": a["display_name"], "mode": "standby", "enabled": False, "status": a["status"], "activation_gate": a["activation_gate"], "uid_configured": bool(a["uid"]), "cookie_file": str(a["cookie_file"]), "cookie_present": Path(a["cookie_file"]).is_file()}
            for a in self.standby_accounts
        ]
        for acct, d in self._workers:
            aid = acct["account_id"]
            if should_stop is not None and should_stop():
                rows.append({"account_id": aid, "mode": "active", "enabled": True, "action": "skipped", "reason": "draining_sigterm"}); continue
            try:
                rows.append({"account_id": aid, "mode": "active", "enabled": True, **fn(acct, d)})
            except Exception as exc:
                rows.append({"account_id": aid, "mode": "active", "enabled": True, "ok": False, "error": str(exc)[:240]})
        return {"ok": True, "mode": "multi-account", "active_count": len(self.active_accounts), "standby_count": len(self.standby_accounts), "accounts": rows}

    def status_all(self) -> dict[str, Any]:
        return self._map_accounts(lambda a, d: {"display_name": a["display_name"], "channel_id": a["channel_id"], **inspect_account_plan(d.provider, pillar_order=d.pillar_order, pillar_hints=d.pillar_hints, slot_hour=d.slot_hour, slot_minute=d.slot_minute, include_status=True, max_submissions_per_24h=d.max_submissions_per_24h, min_interval_minutes=d.min_interval_minutes)[0]})
    def plan_all(self) -> dict[str, Any]:
        def _one(_a: dict[str, Any], d: BilibiliStewardDaemon) -> dict[str, Any]:
            base, plan = inspect_account_plan(d.provider, pillar_order=d.pillar_order, pillar_hints=d.pillar_hints, slot_hour=d.slot_hour, slot_minute=d.slot_minute)
            return {"next_open_slot": base["next_open_slot"], **plan}
        return self._map_accounts(_one)
    def run_once_all(self, *, dry_run: bool = False, should_stop: Callable[[], bool] | None = None) -> dict[str, Any]:
        return self._map_accounts(lambda _a, d: d.run_once(dry_run=dry_run), should_stop=should_stop)
    def pin_pending_all(self) -> dict[str, Any]:
        return self._map_accounts(lambda _a, d: d.run_pin_pending())
    def sync_metrics_all(self) -> dict[str, Any]:
        return self._map_accounts(lambda _a, d: {"ok": d._sync_metrics_if_due(force=True), "metrics_path": str(d.metrics_path)})
    def flush_all_outboxes(self) -> int:
        flushed = 0
        for _acct, d in self._workers:
            try: d.provider.flush_outbox(); flushed += 1
            except Exception: pass
        return flushed
    def serve_forever(self, *, poll_interval_sec: float = 60.0, stop_event: threading.Event | None = None) -> int:
        return run_poll_loop(lambda ev: {**self.run_once_all(dry_run=False, should_stop=ev.is_set), "ts": dt.datetime.now(CST).isoformat(timespec="seconds")}, poll_interval_sec=poll_interval_sec, stop_event=stop_event, on_exit=self.flush_all_outboxes)
