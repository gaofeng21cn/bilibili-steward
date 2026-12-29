"""Unit tests for multi-account Bilibili supervisor and standby isolation."""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from bilibili_steward.cli import main as cli_main
from bilibili_steward.multi_account import (
    MultiAccountBilibiliSupervisor,
    discover_bilibili_accounts,
)


class _FakeProvider:
    name = "fake"

    def __init__(self, account_id: str, *, fail_on_list: bool = False) -> None:
        self.account_id = account_id
        self.fail_on_list = fail_on_list
        self.claims = 0
        self.heartbeats = 0

    def list_bindings(self):
        if self.fail_on_list:
            raise RuntimeError("simulated_account_a_failure")
        return []

    def peek_candidates(self, *, action_kinds, limit=64):
        return [
            {
                "episode_key": f"{self.account_id}:bilibili-longform:ep01",
                "item_id": "ep01",
                "title": "Demo",
                "pillar_id": "science",
                "source_mode": "bilibili_native",
            }
        ]

    def claim_item(self, cand, *, worker_node, ttl_sec=1200):
        self.claims += 1
        return None

    def pending_outbox_count(self):
        return 0

    def flush_outbox(self):
        return 0

    def send_node_heartbeat(self, *, worker_node, slots, status="online"):
        self.heartbeats += 1


class _FakeRunner:
    def __init__(self) -> None:
        self.uploads = 0

    def fetch_analytics_overview(self):
        return {"ok": True, "overview": {}}

    def upload_video(self, **kwargs):
        self.uploads += 1
        return {"ok": False}


class TestMultiAccountSupervisor(unittest.TestCase):
    def _seed_accounts(self, root: Path) -> None:
        for aid, bili_cfg in (
            ("acct-standby", {"status": "reserved_standby", "enabled": False, "activation_gate": "bind_first", "uid": ""}),
            ("acct-a", {"status": "active", "enabled": True, "uid": "1001", "cookie_file": str(root / "a.json")}),
            ("acct-b", {"status": "active", "enabled": True, "uid": "1002", "cookie_file": str(root / "b.json")}),
            ("acct-xhs-only", {}),
        ):
            d = root / aid
            d.mkdir(parents=True)
            plats = {"xiaohongshu": {"enabled": True}}
            if bili_cfg:
                plats["bilibili"] = bili_cfg
            (d / "account.json").write_text(json.dumps({"account_id": aid, "platforms": plats}), encoding="utf-8")

    def test_discovery_and_standby_isolation_and_fault_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "accounts"
            state = Path(td) / "state"
            self._seed_accounts(root)

            accts = discover_bilibili_accounts(root)
            self.assertEqual([a["account_id"] for a in accts], ["acct-a", "acct-b", "acct-standby"])
            standby = [a for a in accts if a["is_standby"]]
            self.assertEqual([a["account_id"] for a in standby], ["acct-standby"])

            providers: dict[str, _FakeProvider] = {}
            runners: dict[str, _FakeRunner] = {}

            def mk_prov(acct, acct_state):
                p = _FakeProvider(acct["account_id"], fail_on_list=(acct["account_id"] == "acct-a"))
                providers[acct["account_id"]] = p
                return p, None

            def mk_run(acct):
                r = _FakeRunner()
                runners[acct["account_id"]] = r
                return r

            sup = MultiAccountBilibiliSupervisor(
                accounts=accts,
                state_dir=state,
                provider_factory=mk_prov,
                runner_factory=mk_run,
            )
            try:
                res = sup.run_once_all(dry_run=False)
                self.assertEqual(res["active_count"], 2)
                self.assertEqual(res["standby_count"], 1)
                by_id = {r["account_id"]: r for r in res["accounts"]}
                self.assertEqual(by_id["acct-standby"]["mode"], "standby")
                self.assertNotIn("acct-standby", providers)
                self.assertNotIn("acct-standby", runners)
                self.assertFalse(by_id["acct-a"]["ok"])
                self.assertIn("simulated_account_a_failure", by_id["acct-a"]["error"])
                # acct-b must continue cleanly despite acct-a failure, with isolated state dir
                self.assertEqual(by_id["acct-b"]["mode"], "active")
                self.assertTrue((state / "accounts" / "acct-a").is_dir())
                self.assertTrue((state / "accounts" / "acct-b").is_dir())
                self.assertEqual(providers["acct-b"].heartbeats, 1)
            finally:
                sup.close()

    def test_cli_status_accounts_auto(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "accounts"
            (root / "dr-mie").mkdir(parents=True)
            (root / "dr-mie" / "account.json").write_text(
                json.dumps({"account_id": "dr-mie", "platforms": {"bilibili": {"status": "reserved_standby", "enabled": False}}}),
                encoding="utf-8",
            )
            with patch("builtins.print") as mock_print:
                rc = cli_main(["status", "--accounts", "auto", "--accounts-root", str(root), "--state-dir", str(Path(td) / "st")])
            self.assertEqual(rc, 0)
            payload = json.loads(mock_print.call_args[0][0])
            self.assertEqual(payload["mode"], "multi-account")
            self.assertEqual(payload["active_count"], 0)
            self.assertEqual(payload["standby_count"], 1)
            self.assertEqual(payload["accounts"][0]["mode"], "standby")


if __name__ == "__main__":
    unittest.main()
