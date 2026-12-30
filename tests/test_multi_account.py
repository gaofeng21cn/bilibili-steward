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

    def __init__(
        self,
        account_id: str,
        *,
        fail_on_list: bool = False,
        bindings: list[dict] | None = None,
        candidates: list[dict] | None = None,
    ) -> None:
        self.account_id = account_id
        self.fail_on_list = fail_on_list
        self._bindings = list(bindings or [])
        self._candidates = list(
            candidates
            if candidates is not None
            else [
                {
                    "episode_key": f"{self.account_id}:bilibili-longform:ep01",
                    "item_id": "ep01",
                    "title": "Demo",
                    "pillar_id": "science",
                    "source_mode": "bilibili_native",
                }
            ]
        )
        self.claims = 0
        self.heartbeats = 0

    def list_bindings(self):
        if self.fail_on_list:
            raise RuntimeError("simulated_account_a_failure")
        return list(self._bindings)

    def peek_candidates(self, *, action_kinds, limit=64):
        if "publish_new" not in (action_kinds or []):
            return []
        return list(self._candidates)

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

    def test_custom_per_account_medical_pillar_rotation_and_flagship_priority(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "accounts"
            state = Path(td) / "state"
            (root / "dr-mie").mkdir(parents=True)
            (root / "dr-mie" / "account.json").write_text(
                json.dumps(
                    {
                        "account_id": "dr-mie",
                        "platforms": {
                            "bilibili": {
                                "status": "active",
                                "enabled": True,
                                "uid": "109057893",
                                "pillar_order": [
                                    "M1_medical_detective",
                                    "M2_body_bug_standup",
                                    "M4_cantonese_bilingual_special",
                                    "M3_endocrine_family_bible",
                                ],
                                "pillars": [
                                    {"pillar_id": "M1_medical_detective", "series_hints": ["_n01_", "_n05_", "clinical_detective"]},
                                    {"pillar_id": "M2_body_bug_standup", "series_hints": ["_n02_", "_n03_", "_n04_", "standup"]},
                                    {"pillar_id": "M4_cantonese_bilingual_special", "series_hints": ["_y0", "_e0", "cantonese_", "bilingual_"]},
                                    {"pillar_id": "M3_endocrine_family_bible", "series_hints": ["_l0", "_l1", "checkup_", "child_growth"]},
                                ],
                            }
                        },
                    }
                ),
                encoding="utf-8",
            )
            accts = discover_bilibili_accounts(root)
            self.assertEqual(
                accts[0]["pillar_order"],
                (
                    "M1_medical_detective",
                    "M2_body_bug_standup",
                    "M4_cantonese_bilingual_special",
                    "M3_endocrine_family_bible",
                ),
            )

            # Simulate l01 (2026-12-31) and l02 (2027-01-01) already scheduled under episode_key only (series_id='bilibili-longform')
            bindings = [
                {
                    "episode_key": "dr-mie:bilibili-longform:drmie_l01_checkup_cancer_screening",
                    "series_id": "bilibili-longform",
                    "live_state": "published",
                    "note_id": "BV1jY2yzHEve",
                    "published_at": "2026-12-30T17:19:38+08:00",
                    "scheduled_publish_at": "2026-12-31T18:00:00+08:00",
                },
                {
                    "episode_key": "dr-mie:bilibili-longform:drmie_l02_child_growth_puberty_obesity",
                    "series_id": "bilibili-longform",
                    "live_state": "published",
                    "note_id": "BV1bN2yz6Eea",
                    "published_at": "2026-12-30T17:45:50+08:00",
                    "scheduled_publish_at": "2027-01-01T18:00:00+08:00",
                },
            ]
            cands = [
                {"episode_key": "dr-mie:bilibili-longform:drmie_l03_sleep_and_dementia_care", "item_id": "drmie_l03_sleep_and_dementia_care"},
                {"episode_key": "dr-mie:bilibili-longform:drmie_e01_bilingual_nodules", "item_id": "drmie_e01_bilingual_nodules"},
                {"episode_key": "dr-mie:bilibili-longform:drmie_y01_cantonese_elder_care_s01_s02", "item_id": "drmie_y01_cantonese_elder_care_s01_s02"},
                {"episode_key": "dr-mie:bilibili-longform:drmie_n02_body_bug_standup_s01", "item_id": "drmie_n02_body_bug_standup_s01"},
                {"episode_key": "dr-mie:bilibili-longform:drmie_n01_clinical_detective_storyteller_s01", "item_id": "drmie_n01_clinical_detective_storyteller_s01"},
            ]

            sup = MultiAccountBilibiliSupervisor(
                accounts=accts,
                state_dir=state,
                provider_factory=lambda a, _s: (_FakeProvider(a["account_id"], bindings=bindings, candidates=cands), None),
                runner_factory=lambda _a: _FakeRunner(),
            )
            try:
                plan = sup.plan_all()
                acct_plan = plan["accounts"][0]
                # Latest published is l02 -> M3_endocrine_family_bible -> wraps immediately to M1_medical_detective (drmie_n01)!
                self.assertEqual(acct_plan["latest_pillar"], "M3_endocrine_family_bible")
                self.assertEqual(acct_plan["selected"]["item_id"], "drmie_n01_clinical_detective_storyteller_s01")
                self.assertEqual(acct_plan["selected"]["pillar_id"], "M1_medical_detective")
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
