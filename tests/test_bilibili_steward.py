"""Unit tests for bilibili-steward scheduler, outbox, runner, and daemon."""
from __future__ import annotations

import datetime as dt
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from bilibili_steward.biliup_runner import BiliupRunner
from bilibili_steward.daemon import BilibiliStewardDaemon
from bilibili_steward.outbox import StewardOutbox
from bilibili_steward.providers import LocalQueueTaskProvider
from bilibili_steward.scheduler import (
    CST,
    check_rate_guard,
    find_next_open_slot,
    resolve_replace_video_dtime,
    select_next_candidate,
    select_pin_eligible,
)


class _FakeHub:
    def __init__(self, fail_first: bool = False) -> None:
        self.configured = True
        self.fail_first = fail_first
        self.calls: list[tuple[str, dict]] = []

    def post_json(self, path: str, payload: dict) -> tuple[int, dict]:
        self.calls.append((path, payload))
        if self.fail_first:
            self.fail_first = False
            return 0, {"ok": False, "error": "network_down"}
        return 200, {"ok": True}


class TestBilibiliSteward(unittest.TestCase):
    def test_slot_window_and_rolling_24h_guard(self) -> None:
        now = dt.datetime(2026, 12, 26, 19, 0, tzinfo=CST)
        occupied = {dt.date(2026, 12, 24) + dt.timedelta(days=i) for i in range(17)}
        slot = find_next_open_slot(occupied, now_dt=now)
        self.assertIsNotNone(slot)
        self.assertEqual(slot.isoformat(timespec="seconds"), "2027-01-10T18:00:00+08:00")
        self.assertIsNone(find_next_open_slot(occupied | {dt.date(2027, 1, 10)}, now_dt=now))

        bindings = [
            {
                "live_state": "published",
                "published_at": (now - dt.timedelta(hours=i + 1)).isoformat(timespec="seconds"),
                "scheduled_publish_at": (dt.datetime(2027, 1, 1 + i, 18, 0, tzinfo=CST)).isoformat(timespec="seconds"),
            }
            for i in range(8)
        ]
        ok, reason, meta = check_rate_guard(bindings, now_dt=now, max_submissions_per_24h=8)
        self.assertFalse(ok)
        self.assertIn("rolling_24h_submission_cap_reached", reason)
        self.assertEqual(meta["rolling_24h_submissions"], 8)

    def test_round_robin_pillars_and_native_priority(self) -> None:
        cands = [
            {"item_id": "bili_019_linguistic_s02"},
            {"item_id": "bili_018_linguistic_s01"},
            {"item_id": "bili_042_modern_pseudomyths_s01"},
            {"item_id": "native_001_history_of_timekeeping_30m", "composition_mode": "bilibili_native"},
            {"item_id": "bili_050_financial_ledger_s01"},
            {"item_id": "bili_028_americas_myth_s01"},
        ]
        p1 = select_next_candidate(cands, latest_pillar="P3_myth_civilization")
        self.assertEqual(p1["selected"]["item_id"], "bili_018_linguistic_s01")
        p2 = select_next_candidate(
            [c for c in cands if c["item_id"] != "bili_018_linguistic_s01"],
            latest_pillar="P1_language_fieldwork",
        )
        self.assertEqual(p2["selected"]["item_id"], "native_001_history_of_timekeeping_30m")

    def test_generic_longform_track_rotation_and_numeric_order(self) -> None:
        cands = [
            {"item_id": "acct_e02_bilingual_pressure"},
            {"item_id": "acct_e01_bilingual_report"},
            {"item_id": "acct_y01_cantonese_guide"},
            {"item_id": "acct_l10_fever_home"},
            {"item_id": "acct_l09_mens_health"},
            {"item_id": "acct_l02_growth"},
            {"item_id": "acct_l01_checkup"},
        ]
        order: list[str] = []
        latest_pillar: str | None = None
        remaining = list(cands)
        while remaining:
            plan = select_next_candidate(remaining, latest_pillar=latest_pillar)
            sel = plan["selected"]
            assert sel is not None
            order.append(sel["item_id"])
            latest_pillar = sel["pillar_id"]
            remaining = [c for c in remaining if c["item_id"] != sel["item_id"]]
        self.assertEqual(
            order,
            [
                "acct_l01_checkup",
                "acct_l02_growth",
                "acct_e01_bilingual_report",
                "acct_y01_cantonese_guide",
                "acct_l09_mens_health",
                "acct_l10_fever_home",
                "acct_e02_bilingual_pressure",
            ],
        )

    def test_pin_eligible_and_idempotent_rpid_reuse(self) -> None:
        now = dt.datetime(2026, 12, 25, 18, 10, tzinfo=CST)
        bindings = [
            {"episode_key": "a", "live_state": "published", "note_id": "BV111", "pinned_comment_status": "pinned"},
            {"episode_key": "b", "live_state": "published", "note_id": "BV222", "scheduled_publish_at": "2026-12-25T18:05:00+08:00"},
            {"episode_key": "c", "live_state": "published", "note_id": "BV333", "scheduled_publish_at": "2026-12-25T18:00:00+08:00"},
        ]
        self.assertEqual([x["episode_key"] for x in select_pin_eligible(bindings, now_dt=now)], ["c"])

        calls: list[list[str]] = []

        def _fake_run(cmd: list[str], **_kw) -> subprocess.CompletedProcess[str]:
            calls.append(cmd)
            return subprocess.CompletedProcess(cmd, 0, stdout='{"success": true}', stderr="")

        runner = BiliupRunner(biliup_bin="biliup", cookie_file="/tmp/none.json", pin_initial_delay_sec=0, pin_retry_delay_sec=0)
        with mock.patch("bilibili_steward.biliup_runner.subprocess.run", side_effect=_fake_run):
            res = runner.pin_comment(bvid="BV333", comment_text="refs", existing_rpid="12345678")
        self.assertTrue(res["pinned"])
        self.assertTrue(res["reused_existing_rpid"])
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][3:5], ["comment", "top"])

    def test_outbox_crash_safe_retry_and_dedupe(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            hub = _FakeHub(fail_first=True)
            ob = StewardOutbox(Path(td) / "outbox.sqlite", hub)  # type: ignore[arg-type]
            try:
                r1 = ob.enqueue_and_flush(idempotency_key="k1", route="/v1/live-bindings/ack", payload={"a": 1})
                self.assertEqual(r1["retried"], 1)
                self.assertEqual(ob.pending_count(), 1)
                r2 = ob.flush_pending(ignore_retry_schedule=True)
                self.assertEqual(r2["delivered"], 1)
                self.assertEqual(ob.pending_count(), 0)
                # Duplicate key is ignored
                ob.enqueue(idempotency_key="k1", route="/v1/live-bindings/ack", payload={"a": 2})
                self.assertEqual(ob.pending_count(), 0)
            finally:
                ob.close()

    def test_local_queue_daemon_end_to_end_and_risk_cooldown(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            vid = root / "v.mp4"
            cov = root / "c.jpg"
            man = root / "manifest.json"
            q = root / "queue.json"
            vid.write_bytes(b"v")
            cov.write_bytes(b"c")
            man.write_text(
                json.dumps({"title": "Demo", "desc": "D", "dynamic": "Dyn", "tags": ["t"], "tid": 228, "copyright": 1}),
                encoding="utf-8",
            )
            q.write_text(
                json.dumps(
                    {
                        "items": [
                            {
                                "work_id": "bili_018_linguistic_s01",
                                "episode_key": "demo:bili:bili_018",
                                "live_state": "unpublished",
                                "publish_approved": True,
                                "video_path": str(vid),
                                "cover_path": str(cov),
                                "manifest_path": str(man),
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            prov = LocalQueueTaskProvider(q)
            runner = BiliupRunner(biliup_bin="biliup", cookie_file="/tmp/none.json")
            daemon = BilibiliStewardDaemon(
                provider=prov,
                runner=runner,
                account_id="demo",
                state_dir=root / "state",
                allowed_hours_spec="0-24",
            )
            with mock.patch.object(
                runner,
                "upload_video",
                return_value={"ok": False, "error_code": "21566", "is_rate_limit": True, "is_auth_error": False, "error": "too frequent"},
            ), mock.patch.object(runner, "fetch_analytics_overview", return_value={"ok": True, "overview": {}}):
                s1 = daemon.run_once(now_dt=dt.datetime(2026, 12, 26, 19, 0, tzinfo=CST))
            self.assertEqual(s1["publish_result"]["error_code"], "21566")
            self.assertIsNotNone(daemon.cooldown_until)

            # Second tick inside cooldown skips upload cleanly
            s2 = daemon.run_once(now_dt=dt.datetime(2026, 12, 26, 19, 5, tzinfo=CST))
            self.assertTrue(str(s2["publish_result"]["reason"]).startswith("cooldown_until:"))

    def test_resolve_replace_video_dtime_branches(self) -> None:
        now = dt.datetime(2026, 12, 29, 18, 0, tzinfo=CST)
        # No scheduled timestamp -> immediate (omit dtime)
        ts, iso, status = resolve_replace_video_dtime({}, now_dt=now)
        self.assertEqual((ts, iso, status), (None, None, "immediate"))
        # Already released -> omit dtime even without publish_mode
        ts, iso, status = resolve_replace_video_dtime(
            {"scheduled_publish_at": "2026-12-25T18:00:00+08:00"}, now_dt=now
        )
        self.assertEqual(status, "already_released")
        self.assertIsNone(ts)
        # Inside [now+4h, now+15d] -> preserve dtime even without publish_mode
        sched = dt.datetime(2027, 1, 3, 18, 0, tzinfo=CST)
        ts, iso, status = resolve_replace_video_dtime(
            {"scheduled_publish_at": sched.isoformat(timespec="seconds")}, now_dt=now
        )
        self.assertEqual(status, "preserved_scheduled")
        self.assertEqual(ts, int(sched.timestamp()))
        # Inside (now, now+4h) -> defer
        ts, iso, status = resolve_replace_video_dtime(
            {"scheduled_publish_at": "2026-12-29T20:00:00+08:00"}, now_dt=now
        )
        self.assertEqual(status, "defer_outside_edit_window")
        self.assertIsNone(ts)
        # Beyond now+15d -> defer
        ts, iso, status = resolve_replace_video_dtime(
            {"scheduled_publish_at": "2027-01-20T18:00:00+08:00"}, now_dt=now
        )
        self.assertEqual(status, "defer_outside_edit_window")
        self.assertIsNone(ts)

    def test_swap_video_drains_when_window_full_and_defers_near_release(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            vid = root / "new.mp4"
            man = root / "manifest.json"
            q = root / "queue.json"
            vid.write_bytes(b"new-mp4")
            man.write_text(
                json.dumps({"title": "Swap Demo", "desc": "Desc", "dynamic": "Dyn", "tags": ["a"], "tid": 228, "copyright": 1}),
                encoding="utf-8",
            )
            now = dt.datetime(2026, 12, 29, 18, 0, tzinfo=CST)
            # Fill all 16 upcoming dates so publish_new hits window_15d_full
            published_items = [
                {
                    "work_id": f"pub_{i}",
                    "episode_key": f"demo:bili:pub_{i}",
                    "live_state": "published",
                    "note_id": f"BV1PUB{i:05d}",
                    "published_at": "2026-12-28T10:00:00+08:00",
                    "scheduled_publish_at": (now + dt.timedelta(days=i)).replace(hour=18, minute=0).isoformat(timespec="seconds"),
                }
                for i in range(16)
            ]
            q.write_text(
                json.dumps(
                    {
                        "items": [
                            *published_items,
                            {
                                "work_id": "swap_defer",
                                "episode_key": "demo:bili:swap_defer",
                                "action_kind": "swap_video",
                                "live_state": "unpublished",
                                "publish_approved": True,
                                "video_path": str(vid),
                                "video_sha256": "deadbeef12345678",
                                "manifest_path": str(man),
                                "live_binding": {
                                    "note_id": "BV1DEFER0001",
                                    "scheduled_publish_at": "2026-12-29T20:00:00+08:00",
                                    "published_at": "2026-12-24T12:00:00+08:00",
                                    "live_cover_sha256": "origcov111",
                                },
                            },
                            {
                                "work_id": "swap_live",
                                "episode_key": "demo:bili:swap_live",
                                "action_kind": "swap_video",
                                "live_state": "unpublished",
                                "publish_approved": True,
                                "video_path": str(vid),
                                "video_sha256": "abcdef1234567890",
                                "manifest_path": str(man),
                                "live_binding": {
                                    "note_id": "BV1LIVE00002",
                                    "scheduled_publish_at": "2027-01-03T18:00:00+08:00",
                                    "published_at": "2026-12-24T12:00:00+08:00",
                                    "live_cover_sha256": "origcov222",
                                },
                            },
                        ]
                    }
                ),
                encoding="utf-8",
            )
            prov = LocalQueueTaskProvider(q)
            acks: list[dict] = []
            orig_ack = prov.record_publish_ack
            def _cap_ack(payload: dict) -> dict:
                acks.append(payload)
                return orig_ack(payload)
            prov.record_publish_ack = _cap_ack  # type: ignore[method-assign]

            runner = BiliupRunner(biliup_bin="biliup", cookie_file="/tmp/none.json")
            daemon = BilibiliStewardDaemon(
                provider=prov,
                runner=runner,
                account_id="demo",
                state_dir=root / "state",
                allowed_hours_spec="0-24",
                min_swap_interval_sec=0.0,
            )
            with mock.patch.object(
                runner,
                "replace_video",
                return_value={"ok": True, "bvid": "BV1LIVE00002", "aid": 12345, "filename": "f1", "cover_url": "https://i0.hdslb.com/c.jpg"},
            ) as rep_mock, mock.patch.object(runner, "fetch_analytics_overview", return_value={"ok": True, "overview": {}}):
                s = daemon.run_once(now_dt=now)

            self.assertIsNone(s["next_open_slot"])
            self.assertEqual(s["swap_pending"], 2)
            self.assertEqual(s["swap_result"]["action"], "swapped")
            self.assertEqual(s["swap_result"]["bvid"], "BV1LIVE00002")
            self.assertEqual(s["swap_result"]["dtime_status"], "preserved_scheduled")
            self.assertEqual(s["publish_result"]["reason"], "yielded_to_swap_video")
            self.assertEqual(rep_mock.call_count, 1)
            self.assertEqual(acks[0]["action_kind"], "swap_video")
            self.assertEqual(acks[0]["idempotency_key"], "bili-swap:demo:bili:swap_live:BV1LIVE00002:abcdef1234567890")
            self.assertEqual(acks[0]["live_video_sha256"], "abcdef1234567890")
            self.assertEqual(acks[0]["live_cover_sha256"], "origcov222")
            self.assertEqual(acks[0]["published_at"], "2026-12-24T12:00:00+08:00")
            self.assertEqual(acks[0]["scheduled_publish_at"], "2027-01-03T18:00:00+08:00")

    def test_swap_video_21566_triggers_cooldown(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            vid = root / "new.mp4"
            man = root / "manifest.json"
            q = root / "queue.json"
            vid.write_bytes(b"v")
            man.write_text(
                json.dumps({"title": "Swap Risk", "desc": "D", "dynamic": "", "tags": ["t"], "tid": 228, "copyright": 1}),
                encoding="utf-8",
            )
            q.write_text(
                json.dumps(
                    {
                        "items": [
                            {
                                "work_id": "swap_r",
                                "episode_key": "demo:bili:swap_r",
                                "action_kind": "swap_video",
                                "live_state": "unpublished",
                                "publish_approved": True,
                                "video_path": str(vid),
                                "video_sha256": "aaa111222333",
                                "manifest_path": str(man),
                                "live_binding": {"note_id": "BV1RISK00001"},
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            prov = LocalQueueTaskProvider(q)
            runner = BiliupRunner(biliup_bin="biliup", cookie_file="/tmp/none.json")
            daemon = BilibiliStewardDaemon(
                provider=prov,
                runner=runner,
                account_id="demo",
                state_dir=root / "state",
                allowed_hours_spec="0-24",
            )
            with mock.patch.object(
                runner,
                "replace_video",
                return_value={"ok": False, "error_code": "21566", "is_rate_limit": True, "is_auth_error": False, "error": "too frequent"},
            ), mock.patch.object(runner, "fetch_analytics_overview", return_value={"ok": True, "overview": {}}):
                s1 = daemon.run_once(now_dt=dt.datetime(2026, 12, 29, 18, 0, tzinfo=CST))
            self.assertEqual(s1["swap_result"]["error_code"], "21566")
            self.assertIsNotNone(daemon.cooldown_until)
            s2 = daemon.run_once(now_dt=dt.datetime(2026, 12, 29, 18, 5, tzinfo=CST))
            self.assertTrue(str(s2["swap_result"]["reason"]).startswith("cooldown_until:"))

    def test_runner_replace_cover_branches_and_risk_code(self) -> None:
        runner = BiliupRunner(biliup_bin="biliup", cookie_file="/tmp/none.json")
        calls: list[list[str]] = []

        def _fake_live(cmd: list[str], **_kw) -> subprocess.CompletedProcess[str]:
            calls.append(cmd)
            if "upload-cover" in cmd:
                return subprocess.CompletedProcess(cmd, 0, stdout='{"success": true, "data": {"url": "//i0.hdslb.com/bfs/archive/new.jpg"}}', stderr="")
            return subprocess.CompletedProcess(cmd, 0, stdout='{"success": true, "data": {"result": {"code": 0}}}', stderr="")

        with mock.patch("bilibili_steward.biliup_runner.subprocess.run", side_effect=_fake_live):
            res_live = runner.replace_cover(bvid="BV1COVERLIVE1", cover_path=Path("/tmp/c.jpg"))
        self.assertTrue(res_live["ok"])
        self.assertEqual(res_live["cover_url"], "https://i0.hdslb.com/bfs/archive/new.jpg")
        self.assertNotIn("--dtime", calls[1])

        calls.clear()
        with mock.patch("bilibili_steward.biliup_runner.subprocess.run", side_effect=_fake_live):
            res_sched = runner.replace_cover(bvid="BV1COVERSCHD1", cover_path=Path("/tmp/c.jpg"), dtime_ts=1799316000)
        self.assertTrue(res_sched["ok"])
        self.assertIn("--dtime", calls[1])
        self.assertIn("1799316000", calls[1])

        def _fake_risk(cmd: list[str], **_kw) -> subprocess.CompletedProcess[str]:
            if "upload-cover" in cmd:
                return subprocess.CompletedProcess(cmd, 0, stdout='{"success": true, "data": {"url": "https://i0.hdslb.com/c.jpg"}}', stderr="")
            return subprocess.CompletedProcess(cmd, 0, stdout='{"success": true, "data": {"result": {"code": 21566, "message": "投稿过于频繁"}}}', stderr="")

        with mock.patch("bilibili_steward.biliup_runner.subprocess.run", side_effect=_fake_risk):
            res_risk = runner.replace_cover(bvid="BV1COVERRISK1", cover_path=Path("/tmp/c.jpg"))
        self.assertFalse(res_risk["ok"])
        self.assertEqual(res_risk["error_code"], "21566")
        self.assertTrue(res_risk["is_rate_limit"])

    def test_swap_cover_drains_when_window_full_cover_only_and_yields_to_swap_video(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cov = root / "cover.jpg"
            man = root / "manifest.json"
            q = root / "queue.json"
            cov.write_bytes(b"new-jpg")
            man.write_text(
                json.dumps({"title": "Cover Demo", "desc": "Desc", "dynamic": "Dyn", "tags": ["a"], "tid": 228, "copyright": 1}),
                encoding="utf-8",
            )
            now = dt.datetime(2026, 12, 29, 20, 45, tzinfo=CST)
            published_items = [
                {
                    "work_id": f"pub_{i}",
                    "episode_key": f"demo:bili:pub_{i}",
                    "live_state": "published",
                    "note_id": f"BV1PUB{i:05d}",
                    "published_at": "2026-12-28T10:00:00+08:00",
                    "scheduled_publish_at": (now + dt.timedelta(days=i)).replace(hour=18, minute=0).isoformat(timespec="seconds"),
                }
                for i in range(16)
            ]
            q.write_text(
                json.dumps(
                    {
                        "items": [
                            *published_items,
                            {
                                "work_id": "cov_defer",
                                "episode_key": "demo:bili:cov_defer",
                                "action_kind": "swap_cover",
                                "live_state": "unpublished",
                                "publish_approved": True,
                                "cover_path": str(cov),
                                "cover_sha256": "defercov1111",
                                "manifest_path": str(man),
                                "live_binding": {
                                    "note_id": "BV1COVDEFER1",
                                    "scheduled_publish_at": "2026-12-29T22:00:00+08:00",
                                    "live_video_sha256": "origvid111",
                                },
                            },
                            {
                                "work_id": "cov_sched",
                                "episode_key": "demo:bili:cov_sched",
                                "action_kind": "swap_cover",
                                "live_state": "unpublished",
                                "publish_approved": True,
                                "cover_path": str(cov),
                                "cover_sha256": "newcov1234567890",
                                "manifest_path": str(man),
                                "live_binding": {
                                    "note_id": "BV1COVSCHED2",
                                    "scheduled_publish_at": "2027-01-07T18:00:00+08:00",
                                    "published_at": "2026-12-25T10:00:00+08:00",
                                    "live_video_sha256": "origvid222",
                                },
                            },
                        ]
                    }
                ),
                encoding="utf-8",
            )
            prov = LocalQueueTaskProvider(q)
            acks: list[dict] = []
            orig_ack = prov.record_publish_ack
            def _cap_ack(payload: dict) -> dict:
                acks.append(payload)
                return orig_ack(payload)
            prov.record_publish_ack = _cap_ack  # type: ignore[method-assign]

            runner = BiliupRunner(biliup_bin="biliup", cookie_file="/tmp/none.json")
            daemon = BilibiliStewardDaemon(
                provider=prov,
                runner=runner,
                account_id="demo",
                state_dir=root / "state",
                allowed_hours_spec="0-24",
                min_swap_interval_sec=0.0,
            )
            with mock.patch.object(
                runner,
                "replace_cover",
                return_value={"ok": True, "bvid": "BV1COVSCHED2", "cover_url": "https://i0.hdslb.com/new.jpg", "dtime": 1799316000},
            ) as rep_mock, mock.patch.object(runner, "fetch_analytics_overview", return_value={"ok": True, "overview": {}}):
                s = daemon.run_once(now_dt=now)

            self.assertIsNone(s["next_open_slot"])
            self.assertEqual(s["swap_cover_pending"], 2)
            self.assertEqual(s["swap_cover_result"]["action"], "swapped")
            self.assertEqual(s["swap_cover_result"]["bvid"], "BV1COVSCHED2")
            self.assertEqual(s["swap_cover_result"]["dtime_status"], "preserved_scheduled")
            self.assertEqual(s["publish_result"]["reason"], "yielded_to_swap_cover")
            self.assertEqual(rep_mock.call_count, 1)
            self.assertEqual(acks[0]["action_kind"], "swap_cover")
            self.assertEqual(acks[0]["idempotency_key"], "bili-swap-cover:demo:bili:cov_sched:BV1COVSCHED2:newcov1234567890")
            self.assertEqual(acks[0]["live_video_sha256"], "origvid222")
            self.assertEqual(acks[0]["live_cover_sha256"], "newcov1234567890")
            self.assertEqual(acks[0]["published_at"], "2026-12-25T10:00:00+08:00")
            self.assertEqual(acks[0]["scheduled_publish_at"], "2027-01-07T18:00:00+08:00")

            # Also verify swap_cover yields when a swap_video executes in the same tick
            vid = root / "v.mp4"
            vid.write_bytes(b"v")
            q_doc = json.loads(q.read_text(encoding="utf-8"))
            q_doc["items"].append(
                {
                    "work_id": "vid_first",
                    "episode_key": "demo:bili:vid_first",
                    "action_kind": "swap_video",
                    "live_state": "unpublished",
                    "publish_approved": True,
                    "video_path": str(vid),
                    "video_sha256": "vidsha999",
                    "manifest_path": str(man),
                    "live_binding": {"note_id": "BV1VIDFIRST1", "live_cover_sha256": "keepcov"},
                }
            )
            q.write_text(json.dumps(q_doc), encoding="utf-8")
            with mock.patch.object(
                runner,
                "replace_video",
                return_value={"ok": True, "bvid": "BV1VIDFIRST1", "aid": 1, "filename": "f1", "cover_url": "https://i0.hdslb.com/c.jpg"},
            ), mock.patch.object(runner, "replace_cover") as cov_mock, mock.patch.object(
                runner, "fetch_analytics_overview", return_value={"ok": True, "overview": {}}
            ):
                s2 = daemon.run_once(now_dt=now)
            self.assertEqual(s2["swap_result"]["action"], "swapped")
            self.assertEqual(s2["swap_cover_result"]["reason"], "yielded_to_swap_video")
            self.assertEqual(s2["publish_result"]["reason"], "yielded_to_swap_video")
            self.assertEqual(cov_mock.call_count, 0)

    def test_container_cookie_dir_resolution_and_biliup_env(self) -> None:
        from bilibili_steward.cli import build_parser
        from bilibili_steward.multi_account import resolve_account_cookie_path

        with tempfile.TemporaryDirectory() as td:
            cdir = Path(td)
            p1 = cdir / "dr-mie.json"
            p1.write_text("{}", encoding="utf-8")
            p2 = cdir / "bilibili_cookies_traveling_anthropologist.json"
            p2.write_text("{}", encoding="utf-8")
            p3 = cdir / "custom_legacy.json"
            p3.write_text("{}", encoding="utf-8")

            import os

            with mock.patch.dict(os.environ, {"BILI_OPS_COOKIES_DIR": str(cdir), "BILI_OPS_BILIUP_BIN": "/usr/local/bin/biliup"}, clear=False):
                self.assertEqual(resolve_account_cookie_path("dr-mie", "~/.config/opl/ignored.json"), p1)
                self.assertEqual(resolve_account_cookie_path("traveling-anthropologist", "~/.local/share/x.json"), p2)
                self.assertEqual(resolve_account_cookie_path("other-acct", "/some/dir/custom_legacy.json"), p3)
                self.assertEqual(resolve_account_cookie_path("missing-acct", ""), cdir / "missing-acct.json")

                args = build_parser().parse_args(["status"])
                self.assertEqual(args.biliup_bin, "/usr/local/bin/biliup")

    def test_invariants_outbox_future_rate_guard_idempotency_and_manifest(self) -> None:
        import concurrent.futures as cf
        import hashlib
        from bilibili_steward.outbox import StewardOutbox
        from bilibili_steward.providers import MatrixHttpTaskProvider
        from bilibili_steward.scheduler import check_rate_guard

        # INV-S10-01 + INV-S05-14: transient 400 episode_not_found remains pending and retries to delivered;
        # terminal delivered row cannot be regressed by late 4xx/5xx; concurrent flush sends once.
        class _SeqHub:
            configured = True

            def __init__(self, responses):
                self._responses = list(responses)
                self.calls = 0

            def post_json(self, _route, _payload):
                self.calls += 1
                idx = min(self.calls - 1, len(self._responses) - 1)
                return self._responses[idx]

        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "outbox.sqlite"
            hub = _SeqHub([
                (400, {"ok": False, "error": "BAD_REQUEST:episode_not_found:demo:s:1"}),
                (200, {"ok": True}),
                (409, {"ok": False, "error": "CONFLICT:late_conflict"}),
            ])
            ob = StewardOutbox(db, hub)  # type: ignore[arg-type]
            ob.enqueue(idempotency_key="k1", route="/v1/live-bindings/ack", payload={"episode_key": "demo:s:1"})
            s1 = ob.flush_pending(ignore_retry_schedule=True)
            self.assertEqual((s1["retried"], s1["failed_permanent"], ob.pending_count()), (1, 0, 1))
            s2 = ob.flush_pending(ignore_retry_schedule=True)
            self.assertEqual((s2["delivered"], ob.pending_count()), (1, 0))
            ob.close()

            # Concurrent flush via two StewardOutbox handles serialized by flock -> single POST
            db2 = Path(td) / "outbox_conc.sqlite"
            hub2 = _SeqHub([(200, {"ok": True})])
            ob_seed = StewardOutbox(db2, hub2)  # type: ignore[arg-type]
            ob_seed.enqueue(idempotency_key="kc", route="/v1/live-bindings/ack", payload={"episode_key": "demo:s:c"})
            ob_seed.close()

            def _worker_flush() -> dict[str, int]:
                ob_w = StewardOutbox(db2, hub2)  # type: ignore[arg-type]
                try:
                    return ob_w.flush_pending(ignore_retry_schedule=True)
                finally:
                    ob_w.close()

            with cf.ThreadPoolExecutor(max_workers=2) as pool:
                futs = [pool.submit(_worker_flush), pool.submit(_worker_flush)]
                res = [f.result() for f in futs]
            self.assertEqual(hub2.calls, 1)
            self.assertEqual(sum(r["delivered"] for r in res), 1)

        # INV-S05-15: future published_at does not block when rolling_count == 0
        now = dt.datetime(2027, 1, 1, 12, 0, tzinfo=CST)
        ok, reason, meta = check_rate_guard(
            [{"live_state": "published", "published_at": (now + dt.timedelta(minutes=5)).isoformat(timespec="seconds")}],
            now_dt=now,
        )
        self.assertTrue(ok, reason)
        self.assertEqual(meta["rolling_24h_submissions"], 0)
        self.assertEqual(meta["ignored_future_submissions"], 1)

        # INV-S10-03 + INV-S10-04: deterministic 24-hex fallback key, immutable manifest SHA check, tmpdir cleanup
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            scratch = root / "scratch"
            scratch.mkdir()
            ob = StewardOutbox(root / "o.sqlite", _SeqHub([(200, {"ok": True})]))  # type: ignore[arg-type]
            manifest_bytes = json.dumps({"files": {"v.mp4": {"sha256": "a" * 64}, "cover.jpg": {"sha256": "b" * 64}}}).encode("utf-8")
            good_sha = hashlib.sha256(manifest_bytes).hexdigest()

            class _FakeHub:
                configured = True

                def post_json(self, _r, _p):
                    return 200, {"ok": True}

                def fetch_artifact_json(self, _uri):
                    return 200, json.loads(manifest_bytes.decode("utf-8"))

                def download_artifact_to_file(self, rel_uri, dst_path, *, expected_sha256=None):
                    if rel_uri.endswith("rev_001.json"):
                        dst_path.write_bytes(manifest_bytes)
                        actual = hashlib.sha256(manifest_bytes).hexdigest()
                        if expected_sha256 and actual != expected_sha256:
                            return {"ok": False, "error": "sha256_mismatch"}
                        return {"ok": True, "sha256": actual}
                    if rel_uri.endswith("v.mp4"):
                        dst_path.write_bytes(b"vid")
                        return {"ok": True, "sha256": "a" * 64}
                    return {"ok": False, "error": "cover_404"}

            prov = MatrixHttpTaskProvider(hub_client=_FakeHub(), outbox=ob, account_id="demo")  # type: ignore[arg-type]
            r1 = prov.record_publish_ack({"episode_key": "demo:s:1", "account_id": "demo", "note_id": "BV1X", "action_kind": "publish_new"})
            r2 = prov.record_publish_ack({"episode_key": "demo:s:1", "account_id": "demo", "note_id": "BV1X", "action_kind": "publish_new"})
            self.assertEqual(r1["idempotency_key"], r2["idempotency_key"])
            self.assertTrue(r1["idempotency_key"].startswith("puback:demo:publish_new:"))
            self.assertEqual(len(r1["idempotency_key"].rsplit(":", 1)[1]), 24)

            bad_man = prov.fetch_manifest({
                "source_rel_dir": "accounts/demo/w1",
                "manifest_uri": "accounts/demo/w1/revs/rev_001.json",
                "bundle_manifest_sha256": "0" * 64,
            })
            self.assertIsNone(bad_man)
            ok_man = prov.fetch_manifest({
                "source_rel_dir": "accounts/demo/w1",
                "manifest_uri": "accounts/demo/w1/revs/rev_001.json",
                "bundle_manifest_sha256": good_sha,
            })
            self.assertIsNotNone(ok_man)
            mat = prov.materialize_media({"source_rel_dir": "accounts/demo/w1"}, ok_man, scratch)
            self.assertFalse(mat["ok"])
            self.assertEqual(list(scratch.glob("bili-stage-*")), [])
            ob.close()


if __name__ == "__main__":
    unittest.main()
