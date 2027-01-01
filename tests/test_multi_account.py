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

    def peek_candidates(self, *, action_kinds, limit=256):
        if "publish_new" not in (action_kinds or []):
            return []
        return list(self._candidates)[:limit]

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

    def test_wave_barrier_and_unlock_order_with_matrix_http_local_meta(self) -> None:
        from bilibili_steward.outbox import StewardOutbox
        from bilibili_steward.providers import MatrixHttpTaskProvider
        from bilibili_steward.scheduler import select_next_candidate

        pillar_order = (
            "M2_body_bug_standup",
            "M1_medical_detective",
            "M4_cantonese_bilingual_special",
            "M3_endocrine_family_bible",
        )
        wave1_remaining = [
            ("drmie_l03_sleep_and_dementia_care", "M3_endocrine_family_bible"),
            ("drmie_n03_quackery_archaeology_standup_s01", "M2_body_bug_standup"),
            ("drmie_n05_everyday_physiology_lab_s107", "M1_medical_detective"),
            ("drmie_y02_cantonese_teahouse_storyteller_s03", "M4_cantonese_bilingual_special"),
            ("drmie_l04_myopia_and_oral_health", "M3_endocrine_family_bible"),
            ("drmie_n04_evolutionary_body_guide_duet_s01", "M2_body_bug_standup"),
            ("drmie_l05_osteoarthritis_and_axspa", "M3_endocrine_family_bible"),
            ("drmie_l06_home_first_aid_eye_ent", "M3_endocrine_family_bible"),
            ("drmie_l07_adult_vaccines_home_medbox", "M3_endocrine_family_bible"),
        ]
        wave2_handbooks = [
            ("drmie_m04_hashimoto_hypothyroidism_and_graves_hyperthyroidism", 1),
            ("drmie_m03_thyroid_nodules_tirads_and_function_report", 2),
            ("drmie_m02_t2d_remission_cgm_and_hypoglycemia", 3),
            ("drmie_m06_osteoporosis_calcium_vitamin_d_and_sarcopenia", 4),
            ("drmie_m07_pcos_menstrual_endocrine_and_reproductive_health", 5),
            ("drmie_m05_visceral_fat_masld_and_scientific_weight_loss", 6),
            ("drmie_m01_insulin_resistance_prediabetes_reversal", 7),
            ("drmie_m08_cardiorenal_metabolic_axis_bp_lipids_uric_acid", 8),
        ]

        with tempfile.TemporaryDirectory() as td:
            acct_dir = Path(td) / "accounts" / "dr-mie"
            bili_dir = acct_dir / "bilibili"
            bili_dir.mkdir(parents=True)
            for wid, pid in wave1_remaining:
                (bili_dir / f"{wid}.bili.json").write_text(
                    json.dumps({"work_id": wid, "pillar_id": pid, "wave_id": "Wave 1"}),
                    encoding="utf-8",
                )
            for wid, uo in wave2_handbooks:
                (bili_dir / f"{wid}.bili.json").write_text(
                    json.dumps(
                        {
                            "work_id": wid,
                            "pillar_id": "M3_endocrine_family_bible",
                            "wave_id": "Wave 2",
                            "unlock_order": uo,
                        }
                    ),
                    encoding="utf-8",
                )

            class _StubHub:
                configured = True

                def get_json(self, route: str, params: dict | None = None):
                    if route == "/v1/leases/peek":
                        leases = [
                            {
                                "episode_key": f"dr-mie:bilibili-longform:{wid}",
                                "action_kind": "publish_new",
                                "input_payload": {"item_id": wid},
                            }
                            for wid in (
                                [w for w, _ in reversed(wave2_handbooks)]
                                + [w for w, _ in reversed(wave1_remaining)]
                            )
                        ]
                        return 200, {"ok": True, "leases": leases}
                    return 200, {"ok": True, "items": []}

                def post_json(self, route: str, payload: dict):
                    return 200, {"ok": True}

            ob = StewardOutbox(Path(td) / "ob.sqlite", _StubHub())  # type: ignore[arg-type]
            try:
                prov = MatrixHttpTaskProvider(
                    account_id="dr-mie",
                    hub_client=_StubHub(),  # type: ignore[arg-type]
                    outbox=ob,
                    account_dir=acct_dir,
                )
                pool = prov.peek_candidates(action_kinds=["publish_new"], limit=256)
                self.assertEqual(len(pool), 17)

                drained: list[str] = []
                cur_pillar: str | None = "M4_cantonese_bilingual_special"
                rem = list(pool)
                while rem:
                    p = select_next_candidate(rem, latest_pillar=cur_pillar, pillar_order=pillar_order)
                    sel = p["selected"]
                    self.assertIsNotNone(sel)
                    drained.append(sel["item_id"])
                    cur_pillar = sel["pillar_id"]
                    rem = [c for c in rem if c["item_id"] != sel["item_id"]]

                self.assertEqual(
                    drained,
                    [w for w, _ in wave1_remaining] + [w for w, _ in wave2_handbooks],
                )
            finally:
                ob.close()

    def test_peek_candidates_256_window_preserves_native_flagship_beyond_64(self) -> None:
        from bilibili_steward.outbox import StewardOutbox
        from bilibili_steward.providers import MatrixHttpTaskProvider
        from bilibili_steward.scheduler import select_next_candidate

        pillar_order = (
            "P1_archaeology_forensics",
            "P2_engineering_urban",
            "P3_everyday_material_culture",
            "P4_institution_society",
            "P5_language_script",
        )
        omnibus_ids = [f"bili_{i:03d}_series_s01" for i in range(14, 87)]
        native_id = "native_003_urban_infrastructure_28m"
        all_work_ids = omnibus_ids + [native_id]
        self.assertEqual(len(all_work_ids), 74)

        with tempfile.TemporaryDirectory() as td:
            acct_dir = Path(td) / "accounts" / "sample-studio"
            bili_dir = acct_dir / "bilibili"
            bili_dir.mkdir(parents=True)
            for idx, wid in enumerate(omnibus_ids):
                pid = pillar_order[idx % len(pillar_order)]
                (bili_dir / f"{wid}.bili.json").write_text(
                    json.dumps(
                        {
                            "work_id": wid,
                            "pillar_id": pid,
                            "composition_mode": "reauthored_omnibus",
                        }
                    ),
                    encoding="utf-8",
                )
            (bili_dir / f"{native_id}.bili.json").write_text(
                json.dumps(
                    {
                        "work_id": native_id,
                        "pillar_id": "P2_engineering_urban",
                        "composition_mode": "bilibili_native",
                    }
                ),
                encoding="utf-8",
            )

            observed_limits: list[int] = []

            class _StubHub74:
                configured = True

                def get_json(self, route: str, params: dict | None = None):
                    if route == "/v1/leases/peek":
                        lim = int((params or {}).get("limit") or 2)
                        observed_limits.append(lim)
                        leases = [
                            {
                                "episode_key": f"sample-studio:bilibili-longform:{wid}",
                                "action_kind": "publish_new",
                                "input_payload": {"item_id": wid},
                            }
                            for wid in all_work_ids[:lim]
                        ]
                        return 200, {"ok": True, "leases": leases}
                    return 200, {"ok": True, "items": []}

                def post_json(self, route: str, payload: dict):
                    return 200, {"ok": True}

            ob = StewardOutbox(Path(td) / "ob74.sqlite", _StubHub74())  # type: ignore[arg-type]
            try:
                prov = MatrixHttpTaskProvider(
                    account_id="sample-studio",
                    hub_client=_StubHub74(),  # type: ignore[arg-type]
                    outbox=ob,
                    account_dir=acct_dir,
                )
                pool = prov.peek_candidates(action_kinds=["publish_new"])
                self.assertEqual(observed_limits, [256])
                self.assertEqual(len(pool), 74)

                prov.peek_candidates(action_kinds=["publish_new"], limit=500)
                self.assertEqual(observed_limits[-1], 256)

                plan = select_next_candidate(
                    pool,
                    latest_pillar="P1_archaeology_forensics",
                    pillar_order=pillar_order,
                )
                self.assertEqual(plan["eligible_count"], 74)
                self.assertIsNotNone(plan["selected"])
                self.assertEqual(plan["selected"]["item_id"], native_id)
                self.assertEqual(plan["selected"]["pillar_id"], "P2_engineering_urban")
            finally:
                ob.close()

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

    def test_tmpfs_stage_dir_override_and_sigterm_graceful_drain(self) -> None:
        import os
        import threading

        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "accounts"
            state = Path(td) / "state"
            tmpfs_stage = Path(td) / "bili-stage-tmpfs"
            self._seed_accounts(root)
            accts = discover_bilibili_accounts(root)

            stop_ev = threading.Event()
            flush_counts: dict[str, int] = {"acct-a": 0, "acct-b": 0}
            list_calls: list[str] = []

            class _DrainProvider(_FakeProvider):
                def list_bindings(self):
                    list_calls.append(self.account_id)
                    if self.account_id == "acct-a":
                        stop_ev.set()
                    return []

                def flush_outbox(self):
                    flush_counts[self.account_id] = flush_counts.get(self.account_id, 0) + 1
                    return {"delivered": 0}

            with patch.dict(os.environ, {"BILI_OPS_STAGE_DIR": str(tmpfs_stage)}):
                sup = MultiAccountBilibiliSupervisor(
                    accounts=accts,
                    state_dir=state,
                    provider_factory=lambda a, _s: (_DrainProvider(a["account_id"]), None),
                    runner_factory=lambda _a: _FakeRunner(),
                )
                try:
                    for acct, daemon in sup._workers:
                        self.assertEqual(daemon.scratch_dir, tmpfs_stage / acct["account_id"])
                        self.assertTrue(daemon.scratch_dir.is_dir())
                    with patch("builtins.print"):
                        rc = sup.serve_forever(poll_interval_sec=60.0, stop_event=stop_ev)
                    self.assertEqual(rc, 0)
                    self.assertEqual(list_calls, ["acct-a"])
                    self.assertGreaterEqual(flush_counts["acct-a"], 2)
                    self.assertEqual(flush_counts["acct-b"], 1)
                finally:
                    sup.close()


if __name__ == "__main__":
    unittest.main()
