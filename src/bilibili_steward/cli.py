"""CLI entry point (`bili-ops`)."""
from __future__ import annotations

import argparse, json, os
from pathlib import Path
from typing import Any
from .biliup_runner import BiliupRunner
from .daemon import BilibiliStewardDaemon
from .hub_client import MatrixHubClient
from .multi_account import MultiAccountBilibiliSupervisor, default_accounts_root, default_biliup_bin, discover_bilibili_accounts, inspect_account_plan
from .outbox import StewardOutbox
from .providers import LocalQueueTaskProvider, MatrixHttpTaskProvider, TaskProvider

_SUBCOMMANDS = (
    ("status", "Show bindings, rate-guard window, and queue depth"),
    ("plan", "Preview next open slot and 4-pillar round-robin candidate"),
    ("publish-once", "Execute one deterministic daemon tick"),
    ("pin-pending", "Idempotently pin source comments for live unpinned items"),
    ("sync-metrics", "Pull creator analytics snapshot via biliup"),
    ("daemon", "Run continuous publishing/pinning/metrics loop"),
)

def _build_provider(args: argparse.Namespace, state_dir: Path, *, account_dir: Path | None = None) -> tuple[TaskProvider, StewardOutbox | None]:
    if args.provider == "local-queue":
        if not args.queue:
            raise ValueError("--queue is required when --provider local-queue")
        return LocalQueueTaskProvider(Path(args.queue).expanduser()), None
    client = MatrixHubClient(base_url=args.hub_url or None, bearer_token=args.hub_token or None)
    outbox = StewardOutbox(state_dir / "steward-outbox.sqlite", client)
    return MatrixHttpTaskProvider(account_id=args.account, channel_id=args.channel_id, target_platform="bilibili", hub_client=client, outbox=outbox, account_dir=account_dir), outbox

def _add_common_args(p: argparse.ArgumentParser) -> None:
    for flags, kw in (
        (("--provider",), dict(choices=["matrix-http", "local-queue"], default="matrix-http")),
        (("--account",), dict(default="default")),
        (("--accounts",), dict(default="", help="Multi-account mode: 'auto' or comma-separated account IDs")),
        (("--accounts-root",), dict(default="", help="Directory containing <account_id>/account.json")),
        (("--channel-id",), dict(default="bilibili-longform")), (("--hub-url",), dict(default="")),
        (("--hub-token",), dict(default="")), (("--queue",), dict(default="")), (("--state-dir",), dict(default="")),
        (("--biliup-bin",), dict(default=default_biliup_bin())),
        (("--cookie-file",), dict(default=str(Path.home() / ".local/share/bilibili-steward/cookies.json"))),
        (("--worker-node",), dict(default="pub-bili")), (("--allowed-hours-cst",), dict(default="9-22")),
        (("--slot-hour",), dict(type=int, default=18)), (("--slot-minute",), dict(type=int, default=0)),
        (("--max-per-24h",), dict(type=int, default=8)), (("--min-interval-min",), dict(type=float, default=25.0)),
        (("--line",), dict(default="")), (("--submit",), dict(default="")),
    ):
        p.add_argument(*flags, **kw)

def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="bili-ops", description="OPL Bilibili longform publishing steward")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name, help_text in (*_SUBCOMMANDS, ("comments", "Read-only comment listing for downstream AI comment agents")):
        sp = sub.add_parser(name, help=help_text); _add_common_args(sp)
        if name == "publish-once":
            sp.add_argument("--dry-run", action="store_true")
        elif name == "daemon":
            sp.add_argument("--poll-interval-sec", type=float, default=60.0)
        elif name == "comments":
            sp.add_argument("--bvid", required=True)
    return ap

def _emit(doc: dict[str, Any]) -> None:
    print(json.dumps(doc, ensure_ascii=False, indent=2))

def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    state_dir = Path(args.state_dir or os.environ.get("BILI_OPS_STATE_DIR") or (Path.home() / ".local/share/bilibili-steward")).expanduser()
    accts_root = Path(args.accounts_root).expanduser() if args.accounts_root else default_accounts_root()
    common = dict(worker_node=args.worker_node, allowed_hours_spec=args.allowed_hours_cst, slot_hour=args.slot_hour, slot_minute=args.slot_minute, max_submissions_per_24h=args.max_per_24h, min_interval_minutes=args.min_interval_min, line=args.line, submit=args.submit)
    if (accounts_arg := str(getattr(args, "accounts", "") or "").strip()) and args.cmd != "comments":
        req = None if accounts_arg.lower() == "auto" else [x.strip() for x in accounts_arg.split(",") if x.strip()]
        sup = MultiAccountBilibiliSupervisor(accounts=discover_bilibili_accounts(accts_root, requested=req), state_dir=state_dir, biliup_bin=args.biliup_bin, hub_url=args.hub_url or "", hub_token=args.hub_token or "", **common)
        try:
            if args.cmd == "daemon":
                return sup.serve_forever(poll_interval_sec=args.poll_interval_sec)
            handlers = {"status": sup.status_all, "plan": sup.plan_all, "pin-pending": sup.pin_pending_all, "sync-metrics": sup.sync_metrics_all, "publish-once": lambda: sup.run_once_all(dry_run=bool(args.dry_run))}
            if args.cmd not in handlers:
                return 1
            _emit(res := handlers[args.cmd]())
            return (0 if all(a.get("ok", True) for a in res.get("accounts", [])) else 1) if args.cmd == "sync-metrics" else 0
        finally:
            sup.close()
    meta: dict[str, Any] = {}
    if accts_root.is_dir() and args.account and args.account != "default":
        try:
            meta = (discover_bilibili_accounts(accts_root, requested=[args.account]) or [{}])[0]
        except Exception:
            pass
    provider, outbox = _build_provider(args, state_dir, account_dir=meta.get("account_dir"))
    runner = BiliupRunner(biliup_bin=args.biliup_bin, cookie_file=args.cookie_file)
    try:
        if args.cmd in ("status", "plan"):
            base, plan = inspect_account_plan(provider, pillar_order=meta.get("pillar_order"), pillar_hints=meta.get("pillar_hints"), slot_hour=args.slot_hour, slot_minute=args.slot_minute, include_status=(args.cmd == "status"), max_submissions_per_24h=args.max_per_24h, min_interval_minutes=args.min_interval_min)
            _emit({"ok": True, "provider": provider.name, "account_id": args.account, "channel_id": args.channel_id, **base} if args.cmd == "status" else {"ok": True, **base, **plan})
            return 0
        if args.cmd == "comments":
            _emit(runner.list_comments(args.bvid)); return 0
        daemon = BilibiliStewardDaemon(provider=provider, runner=runner, account_id=args.account, state_dir=state_dir, pillar_order=meta.get("pillar_order"), pillar_hints=meta.get("pillar_hints"), **common)
        if args.cmd == "daemon":
            return daemon.serve_forever(poll_interval_sec=args.poll_interval_sec)
        if args.cmd == "sync-metrics":
            ok = daemon._sync_metrics_if_due(force=True)
            print(json.dumps({"ok": ok, "metrics_path": str(daemon.metrics_path)}, ensure_ascii=False))
            return 0 if ok else 1
        if args.cmd in ("pin-pending", "publish-once"):
            _emit(daemon.run_pin_pending() if args.cmd == "pin-pending" else daemon.run_once(dry_run=bool(args.dry_run))); return 0
        return 1
    finally:
        if outbox is not None:
            outbox.close()

if __name__ == "__main__":
    raise SystemExit(main())
