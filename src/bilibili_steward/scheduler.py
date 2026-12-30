"""Deterministic rate-guard, 15-day slot finder, and 4-pillar round-robin scheduler."""
from __future__ import annotations

import datetime as dt
import re
from typing import Any

CST = dt.timezone(dt.timedelta(hours=8))

DEFAULT_PILLAR_ORDER: tuple[str, ...] = (
    "P1_language_fieldwork",
    "P2_engineering_urban",
    "P4_institution_society",
    "P3_myth_civilization",
)

DEFAULT_PILLAR_HINTS: dict[str, tuple[str, ...]] = {
    "P1_language_fieldwork": ("polyglot_", "linguistic_", "translation_", "language_"),
    "P2_engineering_urban": (
        "black_box_", "aviation_", "rail_", "sky_and_flight", "disaster_",
        "urban_", "cinema_", "passport_", "liminal_", "cartography_",
        "fieldwork_flaneur", "epidemic_", "hygiene_", "medical_", "senses_",
        "pseudomyths", "timekeeping", "cities_smell", "forensic",
    ),
    "P4_institution_society": (
        "financial_", "guild_", "trust_", "time_ledger", "national_ethos",
        "knowledge_", "games_", "standup", "fraud_", "workplace", "office_",
        "status_tax", "passwords_and_currencies", "dual_ip",
    ),
    "P3_myth_civilization": (
        "shanhaijing", "myth", "early_china", "east_west", "greek_", "festival_",
        "archaeo", "table_and_routes", "dining_", "wardrobe_", "epic_", "frozen_",
        "geomyth", "monsters_", "ocean_", "out_of_place", "phantom_", "sacred_",
        "sub_saharan", "trans_eurasian", "americas_", "ancient_", "bargaining_",
        "demonized_", "eurasian_",
    ),
}


def parse_cst_datetime(raw: str | None) -> dt.datetime | None:
    s = str(raw or "").strip()
    if not s:
        return None
    try:
        parsed = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=CST)
    return parsed.astimezone(CST)


def parse_allowed_hours(spec: str) -> tuple[int, int]:
    """Parse `'9-22'` into `(9, 22)` inclusive start hour, exclusive end hour."""
    m = re.fullmatch(r"\s*(\d{1,2})\s*-\s*(\d{1,2})\s*", str(spec or ""))
    if not m:
        raise ValueError(f"invalid_allowed_hours:{spec!r}")
    start, end = int(m.group(1)), int(m.group(2))
    if not (0 <= start < end <= 24):
        raise ValueError(f"allowed_hours_out_of_range:{spec!r}")
    return start, end


def in_allowed_hours(now_dt: dt.datetime, allowed_hours: tuple[int, int]) -> bool:
    cur = now_dt.astimezone(CST)
    return allowed_hours[0] <= cur.hour < allowed_hours[1]


def classify_pillar(
    identifier: str,
    *,
    explicit_pillar: str | None = None,
    pillar_order: tuple[str, ...] = DEFAULT_PILLAR_ORDER,
    pillar_hints: dict[str, tuple[str, ...]] | None = None,
) -> str:
    exp = str(explicit_pillar or "").strip()
    if exp and exp in pillar_order:
        return exp
    hints = pillar_hints or DEFAULT_PILLAR_HINTS
    low = str(identifier or "").lower()
    if pillar_order == DEFAULT_PILLAR_ORDER:
        m_long = re.search(r"_l(\d+)_", low)
        if m_long:
            return "P1_language_fieldwork" if (int(m_long.group(1)) % 2 == 1) else "P2_engineering_urban"
        if "bilingual_" in low:
            return "P4_institution_society"
        if "cantonese_" in low:
            return "P3_myth_civilization"
    for pillar in pillar_order:
        if any(h in low for h in hints.get(pillar, ())):
            return pillar
    return pillar_order[-1]


def item_sort_key(item: dict[str, Any]) -> tuple[int, int, str]:
    """Prefer standalone `bilibili_native` works inside a pillar, then ascending numeric id."""
    wid = str(item.get("item_id") or item.get("work_id") or "").strip()
    mode = str(item.get("composition_mode") or "").strip().lower()
    tier = 0 if (mode == "bilibili_native" or wid.startswith("native_")) else 1
    m = re.match(r"^(?:bili|native)_(\d+)", wid)
    if not m:
        m = re.search(r"_[a-z](\d+)_", wid)
    num = int(m.group(1)) if m else 999999
    return (tier, num, wid)


def summarize_published_bindings(bindings: list[dict[str, Any]]) -> dict[str, Any]:
    """Compute occupied CST dates, rolling-24h submission timestamps, and latest pillar."""
    sub_times: list[dt.datetime] = []
    occupied_dates: set[dt.date] = set()
    latest_date: dt.date | None = None
    latest_pub_ts: dt.datetime | None = None
    latest_pillar: str | None = None

    for row in bindings:
        if str(row.get("live_state") or "") != "published":
            continue
        pub_dt = parse_cst_datetime(row.get("published_at"))
        sched_dt = parse_cst_datetime(row.get("scheduled_publish_at"))
        if pub_dt is not None:
            sub_times.append(pub_dt)
        rel_dt = sched_dt or pub_dt
        if rel_dt is None:
            continue
        d_occ = rel_dt.date()
        occupied_dates.add(d_occ)
        ident = str(row.get("item_id") or row.get("work_id") or row.get("series_id") or "")
        pillar = classify_pillar(ident, explicit_pillar=row.get("pillar_id"))
        if (
            latest_date is None
            or d_occ > latest_date
            or (
                d_occ == latest_date
                and pub_dt is not None
                and (latest_pub_ts is None or pub_dt > latest_pub_ts)
            )
        ):
            latest_date = d_occ
            latest_pub_ts = pub_dt
            latest_pillar = pillar

    sub_times.sort()
    return {
        "submission_times": sub_times,
        "occupied_dates": occupied_dates,
        "latest_occupied_date": latest_date,
        "latest_pillar": latest_pillar,
    }


def check_rate_guard(
    bindings: list[dict[str, Any]],
    *,
    now_dt: dt.datetime | None = None,
    target_public_dt: dt.datetime | None = None,
    max_submissions_per_24h: int = 8,
    min_interval_minutes: float = 25.0,
    max_public_per_day: int = 1,
) -> tuple[bool, str, dict[str, Any]]:
    """Enforce rolling 24h API submission cap + min interval + daily public release cap."""
    now = (now_dt or dt.datetime.now(CST)).astimezone(CST)
    stats = summarize_published_bindings(bindings)
    sub_times: list[dt.datetime] = stats["submission_times"]
    cutoff = now - dt.timedelta(hours=24)
    rolling_count = sum(1 for t in sub_times if cutoff < t <= now)
    meta: dict[str, Any] = {
        "rolling_24h_submissions": rolling_count,
        "max_submissions_per_24h": max_submissions_per_24h,
        "min_interval_minutes": min_interval_minutes,
        "latest_submission_at": sub_times[-1].isoformat(timespec="seconds") if sub_times else None,
    }
    if rolling_count >= max_submissions_per_24h:
        return False, f"rolling_24h_submission_cap_reached ({rolling_count}/{max_submissions_per_24h})", meta
    if sub_times:
        elapsed_min = (now - sub_times[-1]).total_seconds() / 60.0
        meta["elapsed_since_last_min"] = round(elapsed_min, 1)
        if elapsed_min < min_interval_minutes:
            return (
                False,
                f"min_submission_interval_guard ({elapsed_min:.1f}m < {min_interval_minutes:.1f}m)",
                meta,
            )
    if target_public_dt is not None:
        t_date = target_public_dt.astimezone(CST).date()
        same_day = 0
        for row in bindings:
            if str(row.get("live_state") or "") != "published":
                continue
            rel_dt = parse_cst_datetime(row.get("scheduled_publish_at")) or parse_cst_datetime(row.get("published_at"))
            if rel_dt is not None and rel_dt.date() == t_date:
                same_day += 1
        if same_day >= max_public_per_day:
            return False, f"public_release_date_conflict ({t_date.isoformat()})", meta
    return True, "ok", meta


def find_next_open_slot(
    occupied_dates: set[dt.date],
    *,
    now_dt: dt.datetime | None = None,
    slot_hour: int = 18,
    slot_minute: int = 0,
    margin_minutes: int = 15,
) -> dt.datetime | None:
    """Return earliest open daily slot strictly inside Bilibili's [now+4h+margin, now+15d-margin]."""
    now = (now_dt or dt.datetime.now(CST)).astimezone(CST)
    min_dt = now + dt.timedelta(hours=4, minutes=margin_minutes)
    max_dt = now + dt.timedelta(days=15) - dt.timedelta(minutes=margin_minutes)
    for offset in range(0, 16):
        d = now.date() + dt.timedelta(days=offset)
        cand = dt.datetime(d.year, d.month, d.day, slot_hour, slot_minute, 0, tzinfo=CST)
        if d not in occupied_dates and min_dt <= cand <= max_dt:
            return cand
    return None


def select_next_candidate(
    candidates: list[dict[str, Any]],
    *,
    latest_pillar: str | None,
    pillar_order: tuple[str, ...] = DEFAULT_PILLAR_ORDER,
) -> dict[str, Any]:
    """Select next candidate by round-robin across pillars with `bilibili_native` priority."""
    buckets: dict[str, list[dict[str, Any]]] = {p: [] for p in pillar_order}
    for cand in candidates:
        ident = str(cand.get("item_id") or cand.get("work_id") or cand.get("episode_key") or "")
        pillar = classify_pillar(ident, explicit_pillar=cand.get("pillar_id"), pillar_order=pillar_order)
        enriched = {**cand, "pillar_id": pillar}
        buckets.setdefault(pillar, []).append(enriched)
    for pillar in buckets:
        buckets[pillar].sort(key=item_sort_key)

    if latest_pillar in pillar_order:
        idx = pillar_order.index(latest_pillar)
        order = list(pillar_order[idx + 1 :] + pillar_order[: idx + 1])
    else:
        order = list(pillar_order)

    selected: dict[str, Any] | None = None
    for pillar in order:
        if buckets.get(pillar):
            selected = buckets[pillar][0]
            break

    return {
        "selected": selected,
        "pillar_order": order,
        "latest_pillar": latest_pillar,
        "eligible_count": len(candidates),
        "by_pillar_counts": {p: len(buckets.get(p) or []) for p in pillar_order},
    }


def resolve_replace_video_dtime(
    live_binding: dict[str, Any],
    *,
    now_dt: dt.datetime | None = None,
) -> tuple[int | None, str | None, str]:
    """Resolve `/x/vu/web/edit` `dtime` so replacing a scheduled archive never drops its timer.

    Returns `(dtime_ts, scheduled_iso, status)` where `status` is one of:
    - `"immediate"`: no scheduled publish timestamp (omit `dtime`)
    - `"already_released"`: scheduled timestamp is in the past (omit `dtime`)
    - `"preserved_scheduled"`: scheduled timestamp is inside `[now+4h, now+15d]` (keep `dtime`)
    - `"defer_outside_edit_window"`: scheduled timestamp is inside `(now, now+4h)` or `> now+15d`
    """
    now = (now_dt or dt.datetime.now(CST)).astimezone(CST)
    pub_mode = str(live_binding.get("publish_mode") or "").strip().lower()
    sched_raw = str(live_binding.get("scheduled_publish_at") or "").strip()
    if sched_raw and pub_mode in ("", "scheduled"):
        sched_dt = parse_cst_datetime(sched_raw)
        if sched_dt is not None:
            iso_s = sched_dt.isoformat(timespec="seconds")
            delta_sec = (sched_dt - now).total_seconds()
            if delta_sec <= 0:
                return None, iso_s, "already_released"
            if 4 * 3600 <= delta_sec <= 15 * 86400:
                return int(sched_dt.timestamp()), iso_s, "preserved_scheduled"
            return None, iso_s, "defer_outside_edit_window"
    return None, (sched_raw or None), "immediate"


def select_pin_eligible(
    bindings: list[dict[str, Any]],
    *,
    now_dt: dt.datetime | None = None,
    grace_minutes: float = 8.0,
) -> list[dict[str, Any]]:
    """Return live published items past release time (+grace) that are not yet pinned."""
    now = (now_dt or dt.datetime.now(CST)).astimezone(CST)
    grace = dt.timedelta(minutes=grace_minutes)
    out: list[dict[str, Any]] = []
    for row in bindings:
        if str(row.get("live_state") or "") != "published":
            continue
        bvid = str(row.get("note_id") or row.get("bvid") or "").strip()
        if not bvid:
            continue
        if str(row.get("pinned_comment_status") or "") == "pinned":
            continue
        sched_dt = parse_cst_datetime(row.get("scheduled_publish_at"))
        if sched_dt is not None and (sched_dt + grace) > now:
            continue
        out.append(row)
    return out
