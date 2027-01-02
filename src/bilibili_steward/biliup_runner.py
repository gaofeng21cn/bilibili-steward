"""Headless wrapper around `biliup-cli` with idempotent comment pinning & risk-code detection."""
from __future__ import annotations

import json, re, subprocess, tempfile, time, urllib.error, urllib.request
from pathlib import Path
from typing import Any

_BVID_RE = re.compile(r"\b(BV[0-9A-Za-z]{10})\b")
_RPID_RE = re.compile(r'"rpid"\s*:\s*"?(\d{6,})"?')
_RISK_CODE_RE = re.compile(r"(?:code['\"]?\s*[:=]\s*|\b)(-101|-352|412|21566|137022)\b")
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
_COVER_URL_RE = re.compile(r"((?:https?:)?//[A-Za-z0-9._~:/?#\[\]@!$&'()*+,;=%-]+\.(?:jpe?g|png|webp)(?:\?[^\s\"']*)?)", re.I)
_UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"
RISK_THROTTLE_CODES, AUTH_ERROR_CODES = {"21566", "137022", "412", "-352"}, {"-101"}

def strip_ansi(text: str) -> str:
    return _ANSI_RE.sub("", str(text or ""))

def parse_json_lenient(raw_stdout: str) -> dict[str, Any]:
    if not (text := strip_ansi(raw_stdout).strip()):
        return {}
    try:
        return obj if isinstance(obj := json.loads(text), dict) else {"data": obj}
    except ValueError:
        pass
    for line in reversed(text.splitlines()):
        if (s := line.strip()).startswith("{") and s.endswith("}"):
            try:
                if isinstance(obj := json.loads(s), dict):
                    return obj
            except ValueError:
                continue
    return {}

def _dig(doc: Any, paths: tuple[tuple[str, ...], ...]) -> Any:
    for path in (paths if isinstance(doc, dict) else ()):
        cur: Any = doc
        for k in path:
            cur = cur.get(k) if isinstance(cur, dict) else None
        if cur not in (None, ""):
            return cur
    return None

def _safe_int(val: Any) -> int | None:
    try:
        return int(val) if val not in (None, "") else None
    except (TypeError, ValueError):
        return None

def _proc_ok(proc: subprocess.CompletedProcess[str], doc: dict[str, Any] | None) -> bool:
    return proc.returncode == 0 and (doc is None or doc.get("success") is not False)

def extract_bvid(resp_doc: Any, raw_stdout: str = "") -> str:
    val = _dig(resp_doc, (("bvid",), ("data", "bvid"), ("data", "data", "bvid")))
    if isinstance(val, str) and _BVID_RE.fullmatch(val.strip()):
        return val.strip()
    return m.group(1) if (m := _BVID_RE.search(strip_ansi(raw_stdout))) else ""

def extract_rpid(resp_doc: Any, raw_stdout: str = "") -> str:
    val = _dig(resp_doc, (("rpid",), ("data", "rpid"), ("data", "reply", "rpid"), ("data", "rpid_str")))
    if val is not None and (s := str(val).strip()).isdigit():
        return s
    return m.group(1) if (m := _RPID_RE.search(strip_ansi(raw_stdout))) else ""

def classify_error_code(text: str) -> str | None:
    clean = strip_ansi(text)
    return "21566" if "投稿过于频繁" in clean else (m.group(1) if (m := _RISK_CODE_RE.search(clean)) else None)

def _err(error_code: str, error: str, *, rc: int | None = None, is_rate_limit: bool | None = None, is_auth_error: bool | None = None) -> dict[str, Any]:
    return {"ok": False, "error_code": error_code, "is_rate_limit": (error_code in RISK_THROTTLE_CODES) if is_rate_limit is None else bool(is_rate_limit), "is_auth_error": (error_code in AUTH_ERROR_CODES) if is_auth_error is None else bool(is_auth_error), "error": error, **({"rc": rc} if rc is not None else {})}

def _err_from_api_code(code_raw: Any, msg: str, prefix: str) -> dict[str, Any]:
    rc_s = str(code_raw)
    return _err((rc_s if rc_s in RISK_THROTTLE_CODES | AUTH_ERROR_CODES else classify_error_code(msg)) or rc_s, f"{prefix}_code_{rc_s}:{msg[:200]}")

def _load_cookie_header_and_csrf(cookie_file: Path) -> tuple[str, str]:
    """Load Bilibili Cookie header & `bili_jct` CSRF token without logging secret values."""
    doc = json.loads(cookie_file.read_text(encoding="utf-8"))
    cookies = ((doc.get("cookie_info") or {}).get("cookies") or []) if isinstance(doc, dict) else []
    pairs = {str(c["name"]): str(c["value"]) for c in cookies if isinstance(c, dict) and c.get("name") and c.get("value") is not None}
    if not (csrf := pairs.get("bili_jct", "")) or not pairs.get("SESSDATA"):
        raise RuntimeError(f"incomplete_cookie_file:{cookie_file.name}")
    return "; ".join(f"{k}={v}" for k, v in pairs.items()), csrf

def _bili_http_json(url: str, cookie_header: str, *, body: dict[str, Any] | None = None, timeout: int = 30) -> dict[str, Any]:
    hdrs = {"Cookie": cookie_header, "Referer": "https://member.bilibili.com/", "User-Agent": _UA}
    data = None
    if body is not None:
        hdrs.update({"Content-Type": "application/json; charset=utf-8", "Origin": "https://member.bilibili.com"})
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=hdrs, method="POST" if data else "GET"), timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))

def _extract_cover_url(resp_doc: Any, raw_stdout: str = "") -> str:
    if isinstance(resp_doc, dict):
        data = resp_doc.get("data")
        cands = (resp_doc.get("url"), resp_doc.get("cover_url"), data.get("url") if isinstance(data, dict) else None, data.get("cover_url") if isinstance(data, dict) else None, data if isinstance(data, str) else None)
        if hit := next((s for c in cands if (s := str(c or "").strip()).startswith(("http://", "https://", "//"))), ""):
            return hit
    return m.group(1) if (m := _COVER_URL_RE.search(str(raw_stdout or ""))) else ""

def _extract_uploaded_videos(up_doc: Any) -> list[dict[str, Any]]:
    if isinstance(up_doc, list):
        return [x for x in up_doc if isinstance(x, dict)]
    if not isinstance(up_doc, dict):
        return []
    data = up_doc.get("data")
    for cand in (up_doc.get("videos"), data.get("videos") if isinstance(data, dict) else None):
        if isinstance(cand, list):
            return [x for x in cand if isinstance(x, dict)]
    return [data] if isinstance(data, dict) and data.get("filename") else ([up_doc] if up_doc.get("filename") else [])

class BiliupRunner:
    """Thin subprocess adapter over `biliup-cli`."""

    def __init__(self, *, biliup_bin: str | Path = "biliup", cookie_file: str | Path = "~/cookies.json", pin_initial_delay_sec: float = 2.0, pin_retry_delay_sec: float = 2.5, pin_max_attempts: int = 3) -> None:
        self.biliup_bin, self.cookie_file = str(biliup_bin), str(Path(cookie_file).expanduser())
        self.pin_initial_delay_sec, self.pin_retry_delay_sec, self.pin_max_attempts = float(pin_initial_delay_sec), float(pin_retry_delay_sec), int(pin_max_attempts)

    def _run(self, args: list[str], *, timeout: int = 60) -> subprocess.CompletedProcess[str]:
        return subprocess.run([self.biliup_bin, "--user-cookie", self.cookie_file, *args], capture_output=True, text=True, timeout=timeout, check=False)

    def _check_proc(self, proc: subprocess.CompletedProcess[str], doc: dict[str, Any] | None, fallback: str) -> dict[str, Any] | None:
        if _proc_ok(proc, doc):
            return None
        code = classify_error_code(f"{proc.stdout}\n{proc.stderr}")
        return _err(code or fallback, strip_ansi(proc.stderr or proc.stdout)[-400:], rc=proc.returncode, is_rate_limit=code in RISK_THROTTLE_CODES, is_auth_error=code in AUTH_ERROR_CODES)

    def _find_archive(self, *, bvid: str = "", title: str = "") -> dict[str, Any] | None:
        for pubing in (True, False):
            for row in (((self.list_videos(is_pubing=pubing).get("doc") or {}).get("data") or {}).get("archives") or []):
                if isinstance(row, dict) and ((bvid and str(row.get("bvid") or "").strip() == bvid) or (title and str(row.get("title") or "").strip() == title)):
                    return row
        return None

    def list_videos(self, *, is_pubing: bool = False) -> dict[str, Any]:
        r = self._run(["video", "list", *(["--is-pubing"] if is_pubing else []), "--json"], timeout=30)
        doc = parse_json_lenient(r.stdout)
        return {"ok": _proc_ok(r, doc), "rc": r.returncode, "doc": doc}

    def upload_video(
        self, *, video_path: Path, cover_path: Path, title: str, desc: str, dynamic: str,
        tags: list[str], tid: int, copyright_flag: int = 1, dtime_ts: int | None = None, line: str = "", submit: str = "",
    ) -> dict[str, Any]:
        cmd = [
            "upload", str(video_path), "--copyright", str(int(copyright_flag)), "--tid", str(int(tid)),
            "--cover", str(cover_path), "--title", str(title), "--desc", str(desc), "--dynamic", str(dynamic),
            "--tag", ",".join(str(t).strip() for t in tags if str(t).strip()), "--no-reprint", "1", "--yes", "--no-interactive", "--json",
            *(["--dtime", str(int(dtime_ts))] if dtime_ts is not None else []), *(["--line", str(line)] if line else []), *(["--submit", str(submit)] if submit else []),
        ]
        proc = self._run(cmd, timeout=900)
        resp = parse_json_lenient(proc.stdout)
        if fail := self._check_proc(proc, resp, "upload_failed"):
            return fail
        bvid, aid = extract_bvid(resp, proc.stdout), None
        for attempt in range(0 if bvid else 4):
            if attempt:
                time.sleep(3.0)
            if (arch := self._find_archive(title=str(title).strip())) and (cand := str(arch.get("bvid") or "").strip()):
                bvid, aid = cand, _safe_int(arch.get("aid"))
                break
        return {"ok": True, "bvid": bvid, "aid": aid, "resp": resp}

    def resolve_archive_meta(self, bvid: str, *, aid: int | None = None, cover_url: str = "") -> tuple[int, str]:
        """Resolve numeric `aid` and non-empty existing `cover_url` across public and pre-release endpoints."""
        eff_aid, eff_cover = int(aid or 0), str(cover_url or "").strip()
        def _fill(src: dict[str, Any], *cov_keys: str) -> None:
            nonlocal eff_aid, eff_cover
            eff_aid = eff_aid if eff_aid > 0 else (_safe_int(src.get("aid")) or 0)
            eff_cover = eff_cover or next((s for k in cov_keys if (s := str(src.get(k) or "").strip())), "")
        if eff_aid <= 0 or not eff_cover:
            arch = (parse_json_lenient(self._run(["video", "get", bvid, "--json"], timeout=30).stdout).get("data") or {})
            _fill(arch["View"] if isinstance(arch.get("View"), dict) else arch, "pic", "cover")
        if (eff_aid <= 0 or not eff_cover) and (row := self._find_archive(bvid=bvid)):
            _fill(row, "cover")
        if (eff_aid <= 0 or not eff_cover) and (cookie_path := Path(self.cookie_file)).is_file():
            try:
                ck_hdr, _ = _load_cookie_header_and_csrf(cookie_path)
                _fill((_bili_http_json(f"https://member.bilibili.com/x/vupre/web/archive/view?bvid={bvid}", ck_hdr, timeout=15).get("data") or {}).get("archive") or {}, "cover")
            except Exception:
                pass
        return eff_aid, eff_cover

    def replace_video(
        self, *, bvid: str, video_path: Path, title: str, desc: str, dynamic: str,
        tags: list[str], tid: int, copyright_flag: int = 1, dtime_ts: int | None = None,
        aid: int | None = None, cover_url: str = "", line: str = "",
    ) -> dict[str, Any]:
        """In-place replace P1 video file via `upload-file` + `/x/vu/web/edit` preserving `bvid` and cover."""
        if not (eff_bvid := str(bvid or "").strip()):
            return _err("missing_bvid", "missing_bvid")
        eff_aid, eff_cover = self.resolve_archive_meta(eff_bvid, aid=aid, cover_url=cover_url)
        if eff_aid <= 0:
            return _err("missing_aid", f"aid_not_found:{eff_bvid}")
        if not eff_cover:
            return _err("missing_cover_url", f"cover_url_not_found:{eff_bvid}")
        try:
            ck_hdr, csrf = _load_cookie_header_and_csrf(Path(self.cookie_file))
        except Exception as exc:
            return _err("-101", str(exc)[:200], is_rate_limit=False, is_auth_error=True)
        with tempfile.TemporaryDirectory(prefix="bili_swap_") as td:
            saved = Path(td) / "uploaded_videos.json"
            up_r = self._run(["video", "upload-file", str(video_path), "--output", str(saved), "--yes", "--no-interactive", "--json", *(["--line", str(line)] if line else [])], timeout=900)
            if fail := self._check_proc(up_r, None, "upload_file_failed"):
                return fail
            try:
                up_doc: Any = json.loads(saved.read_text(encoding="utf-8")) if saved.is_file() else parse_json_lenient(up_r.stdout)
            except ValueError:
                up_doc = parse_json_lenient(up_r.stdout)
            videos = _extract_uploaded_videos(up_doc)
            if not (new_filename := str(videos[0].get("filename") or "").strip() if videos else ""):
                return _err("upload_filename_missing", "upload_file_response_missing_filename")
        body = {
            "aid": eff_aid, "copyright": int(copyright_flag), "source": "", "tid": int(tid), "cover": eff_cover,
            "title": str(title), "tag": ",".join(str(t).strip() for t in tags if str(t).strip()),
            "desc_format_id": 0, "desc": str(desc), "dynamic": str(dynamic), "no_reprint": 1,
            **({"dtime": int(dtime_ts)} if dtime_ts is not None else {}),
            "videos": [{"filename": new_filename, "title": str(title)[:80], "desc": ""}],
        }
        try:
            edit_resp = _bili_http_json(f"https://member.bilibili.com/x/vu/web/edit?csrf={csrf}", ck_hdr, body=body)
        except urllib.error.HTTPError as he:
            eb = he.read().decode("utf-8", "replace")[:240]
            code = classify_error_code(f"{he.code} {eb}")
            return _err(code or f"http_{he.code}", f"web_edit_http_{he.code}:{eb}", is_rate_limit=(he.code == 412 or code in RISK_THROTTLE_CODES))
        except Exception as exc:
            return _err("web_edit_error", str(exc)[:240])
        if str(edit_resp.get("code", -1)) != "0":
            return _err_from_api_code(edit_resp.get("code", -1), str(edit_resp.get("message") or ""), "web_edit")
        return {"ok": True, "bvid": eff_bvid, "aid": eff_aid, "filename": new_filename, "cover_url": eff_cover, "dtime": int(dtime_ts) if dtime_ts is not None else None}

    def replace_cover(self, *, bvid: str, cover_path: Path, dtime_ts: int | None = None) -> dict[str, Any]:
        """In-place replace cover via `biliup video upload-cover` + `video edit` preserving video P1 and `dtime`."""
        if not (eff_bvid := str(bvid or "").strip()):
            return _err("missing_bvid", "missing_bvid")
        up_r = self._run(["video", "upload-cover", str(cover_path), "--yes", "--no-interactive", "--json"], timeout=120)
        if fail := self._check_proc(up_r, up_doc := parse_json_lenient(up_r.stdout), "upload_cover_failed"):
            return fail
        if not (new_url := _extract_cover_url(up_doc, up_r.stdout)):
            return _err("cover_url_missing", "upload_cover_response_missing_url")
        new_url = f"https:{new_url}" if new_url.startswith("//") else new_url
        ed_r = self._run(["video", "edit", eff_bvid, "--cover", new_url, *(["--dtime", str(int(dtime_ts))] if dtime_ts is not None else []), "--yes", "--no-interactive", "--json"], timeout=90)
        if fail := self._check_proc(ed_r, ed_doc := parse_json_lenient(ed_r.stdout), "video_edit_failed"):
            return fail
        res_obj = ((ed_doc.get("data") or {}).get("result") or {}) if isinstance(ed_doc.get("data"), dict) else {}
        if (rc := res_obj.get("code") if isinstance(res_obj, dict) else None) not in (None, 0, "0"):
            return _err_from_api_code(rc, str(res_obj.get("message") or ""), "video_edit")
        return {"ok": True, "bvid": eff_bvid, "cover_url": new_url, "dtime": int(dtime_ts) if dtime_ts is not None else None}

    def pin_comment(self, *, bvid: str, comment_text: str, existing_rpid: str | None = None, on_rpid_created: Any = None) -> dict[str, Any]:
        """Idempotently post (if needed) and pin a source comment without duplicate reposts."""
        rpid = str(existing_rpid or "").strip()
        reused = bool(rpid)
        if not rpid:
            add_r = self._run(["comment", "add", bvid, comment_text, "--yes", "--no-interactive", "--json"], timeout=30)
            add_doc = parse_json_lenient(add_r.stdout)
            rpid = extract_rpid(add_doc, add_r.stdout) if _proc_ok(add_r, add_doc) else ""
            if not _proc_ok(add_r, add_doc) or not rpid:
                return {"ok": False, "retryable": True, "status": "pending_post_audit", "bvid": bvid, "error": (str(add_doc.get("error") or add_doc.get("message") or "").strip() or strip_ansi(add_r.stdout or add_r.stderr).strip())[:240]}
            if callable(on_rpid_created):
                on_rpid_created(rpid)
            if self.pin_initial_delay_sec > 0:
                time.sleep(self.pin_initial_delay_sec)
        pinned, last_err = False, ""
        for attempt in range(max(1, self.pin_max_attempts)):
            if attempt and self.pin_retry_delay_sec > 0:
                time.sleep(self.pin_retry_delay_sec)
            top_r = self._run(["comment", "top", bvid, rpid, "--yes", "--no-interactive", "--json"], timeout=30)
            if _proc_ok(top_r, top_doc := parse_json_lenient(top_r.stdout)):
                pinned, last_err = True, ""
                break
            ef = top_doc.get("error")
            last_err = ((json.dumps(ef, ensure_ascii=False) if isinstance(ef, dict) else str(ef or top_doc.get("message") or "").strip()) or strip_ansi(top_r.stdout or top_r.stderr).strip())[:240]
        return {"ok": True, "bvid": bvid, "rpid": rpid, "pinned": pinned, "status": "pinned" if pinned else "posted_unpinned", "reused_existing_rpid": reused, **({"error": last_err} if last_err and not pinned else {})}

    def fetch_analytics_overview(self) -> dict[str, Any]:
        r = self._run(["analytics", "overview", "--json"], timeout=30)
        return {"ok": _proc_ok(r, doc := parse_json_lenient(r.stdout)), "overview": doc}

    def list_comments(self, bvid: str) -> dict[str, Any]:
        r = self._run(["comment", "list", bvid, "--json"], timeout=30)
        return {"ok": _proc_ok(r, doc := parse_json_lenient(r.stdout)), "data": doc.get("data") or {}}
