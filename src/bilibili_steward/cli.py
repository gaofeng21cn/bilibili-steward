"""CLI entry point (`bili-ops`)."""
from __future__ import annotations

import argparse
import json
import os
import shutil
from pathlib import Path
from typing import Any

from .biliup_runner import BiliupRunner
from .daemon import BilibiliStewardDaemon
from .hub_client import MatrixHubClient
from .multi_account import (
    MultiAccountBilibiliSupervisor,
    default_accounts_root,
    discover_bilibili_accounts,
)
from .outbox import StewardOutbox
from .providers import LocalQueueTaskProvider, MatrixHttpTaskProvider, TaskProvider
from .scheduler import (
    check_rate_guard,
    find_next_open_slot,
    select_next_candidate,
    select_pin_eligible,
    summarize_published_bindings,
)


def _default_state_dir() -> Path:
    return Path(os.environ.get("BILI_OPS_STATE_DIR") or (Path.home() / ".local/share/bilibili-steward")).expanduser()


def _build_provider(
    args: argparse.Namespace,
    state_dir: Path,
    *,
    account_dir: Path | None = None,
) -> tuple[TaskProvider, StewardOutbox | None]:
    if args.provider == "local-queue":
        if not args.queue:
            raise ValueError("--queue is required when --provider local-queue")
        return LocalQueueTaskProvider(Path(args.queue).expanduser()), None
    client = MatrixHubClient(base_url=args.hub_url or None, bearer_token=args.hub_token or None)
    outbox = StewardOutbox(state_dir / "steward-outbox.sqlite", client)
    return (
        MatrixHttpTaskProvider(
            account_id=args.account,
            channel_id=args.channel_id,
            target_platform="bilibili",
            hub_client=client,
            outbox=outbox,
            account_dir=account_dir,
        ),
        outbox,
    )


def _add_common_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--provider", choices=["matrix-http", "local-queue"], default="matrix-http")
    p.add_argument("--account", default="default")
    p.add_argument("--accounts", default="", help="Multi-account mode: 'auto' or comma-separated account IDs")
    p.add_argument("--accounts-root", default="", help="Directory containing <account_id>/account.json")
    p.add_argument("--channel-id", default="bilibili-longform")
    p.add_argument("--hub-url", default="")
    p.add_argument("--hub-token", default="")
    p.add_argument("--queue", default="")
    p.add_argument("--state-dir", default="")
    default_biliup_bin = (
        str(os.environ.get("BILI_OPS_BILIUP_BIN") or "").strip()
        or shutil.which("biliup")
        or str(Path.home() / ".local/bin/biliup")
    )
    p.add_argument("--biliup-bin", default=default_biliup_bin)
    p.add_argument("--cookie-file", default=str(Path.home() / ".local/share/bilibili-steward/cookies.json"))
    p.add_argument("--worker-node", default="pub-bili")
    p.add_argument("--allowed-hours-cst", default="9-22")
    p.add_argument("--slot-hour", type=int, default=18)
    p.add_argument("--slot-minute", type=int, default=0)
    p.add_argument("--max-per-24h", type=int, default=8)
    p.add_argument("--min-interval-min", type=float, default=25.0)
    p.add_argument("--line", default="")
    p.add_argument("--submit", default="")


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="bili-ops", description="OPL Bilibili longform publishing steward")
    sub = ap.add_subparsers(dest="cmd", required=True)

    for name, help_text in (
        ("status", "Show bindings, rate-guard window, and queue depth"),
        ("plan", "Preview next open slot and 4-pillar round-robin candidate"),
        ("publish-once", "Execute one deterministic daemon tick"),
        ("pin-pending", "Idempotently pin source comments for live unpinned items"),
        ("sync-metrics", "Pull creator analytics snapshot via biliup"),
        ("daemon", "Run continuous publishing/pinning/metrics loop"),
    ):
        sp = sub.add_parser(name, help=help_text)
        _add_common_args(sp)
        if name == "publish-once":
            sp.add_argument("--dry-run", action="store_true")
        if name == "daemon":
            sp.add_argument("--poll-interval-sec", type=float, default=60.0)

    cm = sub.add_parser("comments", help="Read-only comment listing for downstream AI comment agents")
    _add_common_args(cm)
    cm.add_argument("--bvid", required=True)
    return ap


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    state_dir = Path(args.state_dir).expanduser() if args.state_dir else _default_state_dir()
    accounts_arg = str(getattr(args, "accounts", "") or "").strip()
    if accounts_arg and args.cmd != "comments":
        accts_root = Path(args.accounts_root).expanduser() if args.accounts_root else default_accounts_root()
        req_list = None if accounts_arg.lower() == "auto" else [x.strip() for x in accounts_arg.split(",") if x.strip()]
        accts = discover_bilibili_accounts(accts_root, requested=req_list)
        sup = MultiAccountBilibiliSupervisor(
            accounts=accts,
            state_dir=state_dir,
            worker_node=args.worker_node,
            biliup_bin=args.biliup_bin,
            hub_url=args.hub_url or "",
            hub_token=args.hub_token or "",
            allowed_hours_spec=args.allowed_hours_cst,
            slot_hour=args.slot_hour,
            slot_minute=args.slot_minute,
            max_submissions_per_24h=args.max_per_24h,
            min_interval_minutes=args.min_interval_min,
            line=args.line,
            submit=args.submit,
        )
        try:
            if args.cmd == "status":
                print(json.dumps(sup.status_all(), ensure_ascii=False, indent=2))
                return 0
            if args.cmd == "plan":
                print(json.dumps(sup.plan_all(), ensure_ascii=False, indent=2))
                return 0
            if args.cmd == "pin-pending":
                print(json.dumps(sup.pin_pending_all(), ensure_ascii=False, indent=2))
                return 0
            if args.cmd == "sync-metrics":
                res = sup.sync_metrics_all()
                print(json.dumps(res, ensure_ascii=False, indent=2))
                return 0 if all(a.get("ok", True) for a in res.get("accounts", [])) else 1
            if args.cmd == "publish-once":
                print(json.dumps(sup.run_once_all(dry_run=bool(args.dry_run)), ensure_ascii=False, indent=2))
                return 0
            if args.cmd == "daemon":
                return sup.serve_forever(poll_interval_sec=args.poll_interval_sec)
            return 1
        finally:
            sup.close()

    accts_root_single = Path(args.accounts_root).expanduser() if args.accounts_root else default_accounts_root()
    single_pillar_order: tuple[str, ...] | None = None
    single_pillar_hints: dict[str, tuple[str, ...]] | None = None
    single_account_dir: Path | None = None
    if accts_root_single.is_dir() and args.account and args.account != "default":
        try:
            matched_accts = discover_bilibili_accounts(accts_root_single, requested=[args.account])
            if matched_accts:
                single_pillar_order = matched_accts[0].get("pillar_order")
                single_pillar_hints = matched_accts[0].get("pillar_hints")
                single_account_dir = matched_accts[0].get("account_dir")
        except Exception:
            pass

    provider, outbox = _build_provider(args, state_dir, account_dir=single_account_dir)
    runner = BiliupRunner(biliup_bin=args.biliup_bin, cookie_file=args.cookie_file)
    pillar_kwargs: dict[str, Any] = (
        {"pillar_order": single_pillar_order, "pillar_hints": single_pillar_hints}
        if single_pillar_order
        else {}
    )
    try:
        if args.cmd == "status":
            bindings = provider.list_bindings()
            stats = summarize_published_bindings(bindings, **pillar_kwargs)
            next_slot = find_next_open_slot(stats["occupied_dates"], slot_hour=args.slot_hour, slot_minute=args.slot_minute)
            ok_rate, reason, meta = check_rate_guard(
                bindings,
                target_public_dt=next_slot,
                max_submissions_per_24h=args.max_per_24h,
                min_interval_minutes=args.min_interval_min,
            )
            cands = provider.peek_candidates(action_kinds=["publish_new"], limit=256)
            plan = select_next_candidate(cands, latest_pillar=stats["latest_pillar"], **pillar_kwargs)
            pin_due = select_pin_eligible(bindings)
            out: dict[str, Any] = {
                "ok": True,
                "provider": provider.name,
                "account_id": args.account,
                "channel_id": args.channel_id,
                "published_count": len(bindings),
                "latest_occupied_date": stats["latest_occupied_date"].isoformat() if stats["latest_occupied_date"] else None,
                "latest_pillar": stats["latest_pillar"],
                "next_open_slot": next_slot.isoformat(timespec="seconds") if next_slot else None,
                "rate_guard": {"ok": ok_rate, "reason": reason, **meta},
                "eligible_queue_count": plan["eligible_count"],
                "by_pillar_counts": plan["by_pillar_counts"],
                "next_candidate": plan["selected"]["item_id"] if plan["selected"] else None,
                "pin_due_count": len(pin_due),
                "outbox_pending": provider.pending_outbox_count(),
            }
            print(json.dumps(out, ensure_ascii=False, indent=2))
            return 0

        if args.cmd == "plan":
            bindings = provider.list_bindings()
            stats = summarize_published_bindings(bindings, **pillar_kwargs)
            next_slot = find_next_open_slot(stats["occupied_dates"], slot_hour=args.slot_hour, slot_minute=args.slot_minute)
            cands = provider.peek_candidates(action_kinds=["publish_new"], limit=256)
            plan = select_next_candidate(cands, latest_pillar=stats["latest_pillar"], **pillar_kwargs)
            print(
                json.dumps(
                    {
                        "ok": True,
                        "latest_occupied_date": stats["latest_occupied_date"].isoformat() if stats["latest_occupied_date"] else None,
                        "next_open_slot": next_slot.isoformat(timespec="seconds") if next_slot else None,
                        **plan,
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0

        if args.cmd == "comments":
            print(json.dumps(runner.list_comments(args.bvid), ensure_ascii=False, indent=2))
            return 0

        daemon = BilibiliStewardDaemon(
            provider=provider,
            runner=runner,
            account_id=args.account,
            worker_node=args.worker_node,
            state_dir=state_dir,
            allowed_hours_spec=args.allowed_hours_cst,
            slot_hour=args.slot_hour,
            slot_minute=args.slot_minute,
            max_submissions_per_24h=args.max_per_24h,
            min_interval_minutes=args.min_interval_min,
            line=args.line,
            submit=args.submit,
            pillar_order=single_pillar_order,
            pillar_hints=single_pillar_hints,
        )
        if args.cmd == "pin-pending":
            print(json.dumps(daemon.run_pin_pending(), ensure_ascii=False, indent=2))
            return 0
        if args.cmd == "sync-metrics":
            ok = daemon._sync_metrics_if_due(force=True)
            print(json.dumps({"ok": ok, "metrics_path": str(daemon.metrics_path)}, ensure_ascii=False))
            return 0 if ok else 1
        if args.cmd == "publish-once":
            res = daemon.run_once(dry_run=bool(args.dry_run))
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0
        if args.cmd == "daemon":
            return daemon.serve_forever(poll_interval_sec=args.poll_interval_sec)
        return 1
    finally:
        if outbox is not None:
            outbox.close()


if __name__ == "__main__":
    raise SystemExit(main())
