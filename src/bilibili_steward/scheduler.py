"""Deterministic rate-guard, 15-day slot finder, and 4-pillar round-robin scheduler."""
from __future__ import annotations

import datetime as dt, re
from typing import Any

CST = dt.timezone(dt.timedelta(hours=8))
DEFAULT_PILLAR_ORDER: tuple[str, ...] = ("P1_language_fieldwork", "P2_engineering_urban", "P4_institution_society", "P3_myth_civilization")
DEFAULT_PILLAR_HINTS: dict[str, tuple[str, ...]] = {
    "P1_language_fieldwork": ("polyglot_", "linguistic_", "translation_", "language_"),
    "P2_engineering_urban": (
        "black_box_", "aviation_", "rail_", "sky_and_flight", "disaster_", "urban_", "cinema_", "passport_", "liminal_",
        "cartography_", "fieldwork_flaneur", "epidemic_", "hygiene_", "medical_", "senses_", "pseudomyths", "timekeeping", "cities_smell", "forensic",
    ),
    "P4_institution_society": (
        "financial_", "guild_", "trust_", "time_ledger", "national_ethos", "knowledge_", "games_", "standup",
        "fraud_", "workplace", "office_", "status_tax", "passwords_and_currencies", "dual_ip",
    ),
    "P3_myth_civilization": (
        "shanhaijing", "myth", "early_china", "east_west", "greek_", "festival_", "archaeo", "table_and_routes", "dining_",
        "wardrobe_", "epic_", "frozen_", "geomyth", "monsters_", "ocean_", "out_of_place", "phantom_", "sacred_",
        "sub_saharan", "trans_eurasian", "americas_", "ancient_", "bargaining_", "demonized_", "eurasian",
    ),
}

def _inp(item: dict[str, Any]) -> dict[str, Any]: return val if isinstance(val := item.get("input_payload"), dict) else {}
def _ident(item: dict[str, Any], *extra: str) -> str: return str(next((item.get(k) for k in ("item_id", "work_id", "episode_key", *extra) if item.get(k)), "") or "").strip()
def _rel_dt(row: dict[str, Any]) -> dt.datetime | None: return parse_cst_datetime(row.get("scheduled_publish_at")) or parse_cst_datetime(row.get("published_at"))

def parse_cst_datetime(raw: str | None) -> dt.datetime | None:
    if not (s := str(raw or "").strip()):
        return None
    try:
        parsed = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    return (parsed.replace(tzinfo=CST) if parsed.tzinfo is None else parsed).astimezone(CST)

def parse_allowed_hours(spec: str) -> tuple[int, int]:
    """Parse `'9-22'` into `(9, 22)` inclusive start hour, exclusive end hour."""
    if not (m := re.fullmatch(r"\s*(\d{1,2})\s*-\s*(\d{1,2})\s*", str(spec or ""))):
        raise ValueError(f"invalid_allowed_hours:{spec!r}")
    start, end = int(m.group(1)), int(m.group(2))
    if not (0 <= start < end <= 24):
        raise ValueError(f"allowed_hours_out_of_range:{spec!r}")
    return start, end

def in_allowed_hours(now_dt: dt.datetime, allowed_hours: tuple[int, int]) -> bool:
    return allowed_hours[0] <= now_dt.astimezone(CST).hour < allowed_hours[1]

def parse_account_pillar_config(bili_cfg: dict[str, Any] | None) -> tuple[tuple[str, ...] | None, dict[str, tuple[str, ...]] | None]:
    """Parse declarative `pillar_order` and `pillars`/`pillar_hints` from `platforms.bilibili`."""
    if not isinstance(bili_cfg, dict):
        return None, None
    raw_order, raw_pillars, raw_hints = bili_cfg.get("pillar_order"), bili_cfg.get("pillars"), bili_cfg.get("pillar_hints")
    order_list = [str(p).strip() for p in raw_order if str(p).strip()] if isinstance(raw_order, list) else []
    hints_map: dict[str, list[str]] = {}
    def _add(pid: str, vals: Any) -> None:
        if isinstance(vals, (list, tuple)):
            hints_map.setdefault(pid, []).extend(str(h).strip().lower() for h in vals if str(h).strip())
    for entry in (raw_pillars if isinstance(raw_pillars, list) else ()):
        if isinstance(entry, dict) and (pid := str(entry.get("pillar_id") or "").strip()):
            if not isinstance(raw_order, list) and pid not in order_list:
                order_list.append(pid)
            _add(pid, entry.get("series_hints"))
    for k, v in (raw_hints.items() if isinstance(raw_hints, dict) else ()):
        if pid := str(k).strip():
            _add(pid, v)
    dedup = tuple(dict.fromkeys(order_list))
    return (dedup, {p: tuple(dict.fromkeys(hints_map.get(p, []))) for p in dedup}) if dedup else (None, None)

def classify_pillar(
    identifier: str, *, explicit_pillar: str | None = None,
    pillar_order: tuple[str, ...] = DEFAULT_PILLAR_ORDER, pillar_hints: dict[str, tuple[str, ...]] | None = None,
) -> str:
    eff_order = pillar_order or DEFAULT_PILLAR_ORDER
    if (exp := str(explicit_pillar or "").strip()) and exp in eff_order:
        return exp
    hints, low = (pillar_hints if pillar_hints is not None else DEFAULT_PILLAR_HINTS), str(identifier or "").lower()
    if eff_order == DEFAULT_PILLAR_ORDER and pillar_hints is None:
        if m := re.search(r"_l(\d+)_", low):
            return "P1_language_fieldwork" if int(m.group(1)) % 2 == 1 else "P2_engineering_urban"
        if "bilingual_" in low:
            return "P4_institution_society"
        if "cantonese_" in low:
            return "P3_myth_civilization"
    return next((p for p in eff_order if any(h.lower() in low for h in hints.get(p, ()))), eff_order[-1])

def wave_rank_of(item: dict[str, Any]) -> int:
    """Resolve integer wave rank (`1` for Wave 1, `2` for Wave 2, etc.) with `_mXX_` fallback."""
    inp = _inp(item)
    if (raw := str(item.get("wave_id") or inp.get("wave_id") or "").strip()) and (m := re.search(r"(\d+)", raw)):
        return int(m.group(1))
    ident = _ident(item) or str(inp.get("item_id") or "").strip()
    return 2 if re.search(r"(?:^|:|_)drmie_m\d+_|_m\d+_", ident.lower()) else 1

def unlock_order_of(item: dict[str, Any]) -> int:
    """Resolve explicit intra-wave `unlock_order` (`1..N`), defaulting to `999999`."""
    raw = item.get("unlock_order") if item.get("unlock_order") is not None else _inp(item).get("unlock_order")
    try:
        return int(raw) if raw is not None and str(raw).strip() != "" else 999999
    except (TypeError, ValueError):
        return 999999

def item_sort_key(item: dict[str, Any]) -> tuple[int, int, int, int, str]:
    """Order by `(wave_rank, tier, unlock_order, numeric_id, work_id)`."""
    wid = _ident(item).rsplit(":", 1)[-1]
    mode = str(item.get("composition_mode") or _inp(item).get("composition_mode") or "").strip().lower()
    tier = 0 if (mode == "bilibili_native" or wid.startswith("native_")) else (1 if re.search(r"_[ny]\d+_", wid) else (3 if re.search(r"_e\d+_", wid) else 2))
    m = re.match(r"^(?:bili|native)_(\d+)", wid) or re.search(r"_[a-z](\d+)_", wid)
    return (wave_rank_of(item), tier, unlock_order_of(item), int(m.group(1)) if m else 999999, wid)

def summarize_published_bindings(
    bindings: list[dict[str, Any]], *, pillar_order: tuple[str, ...] = DEFAULT_PILLAR_ORDER, pillar_hints: dict[str, tuple[str, ...]] | None = None,
) -> dict[str, Any]:
    """Compute occupied CST dates, rolling-24h submission timestamps, and latest pillar."""
    eff_order, sub_times, occupied = pillar_order or DEFAULT_PILLAR_ORDER, [], set()
    latest_date = latest_pub_ts = latest_pillar = None
    for row in bindings:
        if str(row.get("live_state") or "") != "published":
            continue
        if (pub_dt := parse_cst_datetime(row.get("published_at"))) is not None:
            sub_times.append(pub_dt)
        if (rel := parse_cst_datetime(row.get("scheduled_publish_at")) or pub_dt) is None:
            continue
        occupied.add(d_occ := rel.date())
        pillar = classify_pillar(_ident(row, "series_id"), explicit_pillar=row.get("pillar_id") or _inp(row).get("pillar_id"), pillar_order=eff_order, pillar_hints=pillar_hints)
        if latest_date is None or d_occ > latest_date or (d_occ == latest_date and pub_dt is not None and (latest_pub_ts is None or pub_dt > latest_pub_ts)):
            latest_date, latest_pub_ts, latest_pillar = d_occ, pub_dt, pillar
    return {"submission_times": sorted(sub_times), "occupied_dates": occupied, "latest_occupied_date": latest_date, "latest_pillar": latest_pillar}

def check_rate_guard(
    bindings: list[dict[str, Any]], *, now_dt: dt.datetime | None = None, target_public_dt: dt.datetime | None = None,
    max_submissions_per_24h: int = 8, min_interval_minutes: float = 25.0, max_public_per_day: int = 1,
) -> tuple[bool, str, dict[str, Any]]:
    """Enforce rolling 24h API submission cap + min interval + daily public release cap."""
    now = (now_dt or dt.datetime.now(CST)).astimezone(CST)
    sub_times: list[dt.datetime] = summarize_published_bindings(bindings)["submission_times"]
    past = [t for t in sub_times if t <= now]
    rolling = sum(1 for t in past if t > now - dt.timedelta(hours=24))
    meta: dict[str, Any] = {
        "rolling_24h_submissions": rolling, "max_submissions_per_24h": max_submissions_per_24h,
        "min_interval_minutes": min_interval_minutes, "latest_submission_at": past[-1].isoformat(timespec="seconds") if past else None,
        "ignored_future_submissions": len(sub_times) - len(past),
    }
    if rolling >= max_submissions_per_24h:
        return False, f"rolling_24h_submission_cap_reached ({rolling}/{max_submissions_per_24h})", meta
    if past:
        elapsed = (now - past[-1]).total_seconds() / 60.0
        meta["elapsed_since_last_min"] = round(elapsed, 1)
        if elapsed < min_interval_minutes:
            return False, f"min_submission_interval_guard ({elapsed:.1f}m < {min_interval_minutes:.1f}m)", meta
    if target_public_dt is not None:
        t_date = target_public_dt.astimezone(CST).date()
        if sum(1 for r in bindings if str(r.get("live_state") or "") == "published" and (rel := _rel_dt(r)) is not None and rel.date() == t_date) >= max_public_per_day:
            return False, f"public_release_date_conflict ({t_date.isoformat()})", meta
    return True, "ok", meta

def find_next_open_slot(
    occupied_dates: set[dt.date], *, now_dt: dt.datetime | None = None,
    slot_hour: int = 18, slot_minute: int = 0, margin_minutes: int = 15,
) -> dt.datetime | None:
    """Return earliest open daily slot strictly inside `[now+4h+margin, now+15d-margin]`."""
    now = (now_dt or dt.datetime.now(CST)).astimezone(CST)
    min_dt, max_dt = now + dt.timedelta(hours=4, minutes=margin_minutes), now + dt.timedelta(days=15) - dt.timedelta(minutes=margin_minutes)
    for offset in range(16):
        d = now.date() + dt.timedelta(days=offset)
        if d not in occupied_dates and min_dt <= (cand := dt.datetime(d.year, d.month, d.day, slot_hour, slot_minute, 0, tzinfo=CST)) <= max_dt:
            return cand
    return None

def select_next_candidate(
    candidates: list[dict[str, Any]], *, latest_pillar: str | None,
    pillar_order: tuple[str, ...] = DEFAULT_PILLAR_ORDER, pillar_hints: dict[str, tuple[str, ...]] | None = None,
) -> dict[str, Any]:
    """Select next candidate with active-wave barrier, pillar round-robin, and `unlock_order` priority."""
    eff_order = pillar_order or DEFAULT_PILLAR_ORDER
    all_buckets: dict[str, list[dict[str, Any]]] = {p: [] for p in eff_order}
    enriched = [{**c, "pillar_id": classify_pillar(_ident(c), explicit_pillar=c.get("pillar_id") or _inp(c).get("pillar_id"), pillar_order=eff_order, pillar_hints=pillar_hints), "wave_rank": wave_rank_of(c)} for c in candidates]
    for en in enriched:
        all_buckets.setdefault(en["pillar_id"], []).append(en)
    active_wave = min((c["wave_rank"] for c in enriched), default=None)
    active_buckets: dict[str, list[dict[str, Any]]] = {p: [] for p in eff_order}
    for en in enriched:
        if active_wave is not None and en["wave_rank"] == active_wave:
            active_buckets.setdefault(en["pillar_id"], []).append(en)
    for items in active_buckets.values():
        items.sort(key=item_sort_key)
    idx = eff_order.index(latest_pillar) + 1 if latest_pillar in eff_order else 0
    order = list(eff_order[idx:] + eff_order[:idx])
    return {
        "selected": next((active_buckets[p][0] for p in order if active_buckets.get(p)), None),
        "pillar_order": order, "latest_pillar": latest_pillar, "active_wave_rank": active_wave,
        "active_wave_eligible_count": sum(len(active_buckets.get(p) or []) for p in eff_order),
        "active_wave_by_pillar_counts": {p: len(active_buckets.get(p) or []) for p in eff_order},
        "eligible_count": len(candidates), "by_pillar_counts": {p: len(all_buckets.get(p) or []) for p in eff_order},
    }

def resolve_replace_video_dtime(live_binding: dict[str, Any], *, now_dt: dt.datetime | None = None) -> tuple[int | None, str | None, str]:
    """Resolve edit `dtime`: `immediate`, `already_released`, `preserved_scheduled`, or `defer_outside_edit_window`."""
    now = (now_dt or dt.datetime.now(CST)).astimezone(CST)
    pub_mode, sched_raw = str(live_binding.get("publish_mode") or "").strip().lower(), str(live_binding.get("scheduled_publish_at") or "").strip()
    if sched_raw and pub_mode in ("", "scheduled") and (sched_dt := parse_cst_datetime(sched_raw)) is not None:
        iso_s, delta = sched_dt.isoformat(timespec="seconds"), (sched_dt - now).total_seconds()
        if delta <= 0:
            return None, iso_s, "already_released"
        return (int(sched_dt.timestamp()), iso_s, "preserved_scheduled") if 4 * 3600 <= delta <= 15 * 86400 else (None, iso_s, "defer_outside_edit_window")
    return None, (sched_raw or None), "immediate"

def select_pin_eligible(bindings: list[dict[str, Any]], *, now_dt: dt.datetime | None = None, grace_minutes: float = 8.0) -> list[dict[str, Any]]:
    """Return live published items past release time (+grace) that are not yet pinned."""
    now, grace = (now_dt or dt.datetime.now(CST)).astimezone(CST), dt.timedelta(minutes=grace_minutes)
    return [
        r for r in bindings if str(r.get("live_state") or "") == "published" and str(r.get("note_id") or r.get("bvid") or "").strip()
        and str(r.get("pinned_comment_status") or "") != "pinned"
        and not ((s := parse_cst_datetime(r.get("scheduled_publish_at"))) is not None and (s + grace) > now)
    ]
