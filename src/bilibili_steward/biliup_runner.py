"""Headless wrapper around `biliup-cli` with idempotent comment pinning & risk-code detection."""
from __future__ import annotations

import json
import re
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

_BVID_RE = re.compile(r"\b(BV[0-9A-Za-z]{10})\b")
_RPID_RE = re.compile(r'"rpid"\s*:\s*"?(\d{6,})"?')
_RISK_CODE_RE = re.compile(r"(?:code['\"]?\s*[:=]\s*|\b)(-101|-352|412|21566|137022)\b")
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")

RISK_THROTTLE_CODES = {"21566", "137022", "412", "-352"}
AUTH_ERROR_CODES = {"-101"}


def strip_ansi(text: str) -> str:
    return _ANSI_RE.sub("", str(text or ""))


def parse_json_lenient(raw_stdout: str) -> dict[str, Any]:
    text = strip_ansi(raw_stdout).strip()
    if not text:
        return {}
    try:
        obj = json.loads(text)
        return obj if isinstance(obj, dict) else {"data": obj}
    except ValueError:
        pass
    for line in reversed(text.splitlines()):
        s = line.strip()
        if s.startswith("{") and s.endswith("}"):
            try:
                obj = json.loads(s)
                if isinstance(obj, dict):
                    return obj
            except ValueError:
                continue
    return {}


def extract_bvid(resp_doc: Any, raw_stdout: str = "") -> str:
    if isinstance(resp_doc, dict):
        for path in (("bvid",), ("data", "bvid"), ("data", "data", "bvid")):
            cur: Any = resp_doc
            for k in path:
                cur = cur.get(k) if isinstance(cur, dict) else None
            if isinstance(cur, str) and _BVID_RE.fullmatch(cur.strip()):
                return cur.strip()
    m = _BVID_RE.search(strip_ansi(raw_stdout))
    return m.group(1) if m else ""


def extract_rpid(resp_doc: Any, raw_stdout: str = "") -> str:
    if isinstance(resp_doc, dict):
        for path in (("rpid",), ("data", "rpid"), ("data", "reply", "rpid"), ("data", "rpid_str")):
            cur: Any = resp_doc
            for k in path:
                cur = cur.get(k) if isinstance(cur, dict) else None
            if cur not in (None, ""):
                s = str(cur).strip()
                if s.isdigit():
                    return s
    m = _RPID_RE.search(strip_ansi(raw_stdout))
    return m.group(1) if m else ""


def classify_error_code(text: str) -> str | None:
    clean = strip_ansi(text)
    if "投稿过于频繁" in clean:
        return "21566"
    m = _RISK_CODE_RE.search(clean)
    return m.group(1) if m else None


def _load_cookie_header_and_csrf(cookie_file: Path) -> tuple[str, str]:
    """Load Bilibili Cookie header & `bili_jct` CSRF token without logging secret values."""
    doc = json.loads(cookie_file.read_text(encoding="utf-8"))
    pairs: dict[str, str] = {}
    cookies_list = ((doc.get("cookie_info") or {}).get("cookies") or []) if isinstance(doc, dict) else []
    for c in cookies_list:
        if isinstance(c, dict) and c.get("name") and c.get("value") is not None:
            pairs[str(c["name"])] = str(c["value"])
    csrf = pairs.get("bili_jct", "")
    if not csrf or not pairs.get("SESSDATA"):
        raise RuntimeError(f"incomplete_cookie_file:{cookie_file.name}")
    header = "; ".join(f"{k}={v}" for k, v in pairs.items())
    return header, csrf


def _extract_cover_url(resp_doc: Any, raw_stdout: str = "") -> str:
    if isinstance(resp_doc, dict):
        data = resp_doc.get("data")
        for cand in (
            resp_doc.get("url"),
            resp_doc.get("cover_url"),
            data.get("url") if isinstance(data, dict) else None,
            data.get("cover_url") if isinstance(data, dict) else None,
            data if isinstance(data, str) else None,
        ):
            s = str(cand or "").strip()
            if s.startswith(("http://", "https://", "//")):
                return s
    m = re.search(
        r"((?:https?:)?//[A-Za-z0-9._~:/?#\[\]@!$&'()*+,;=%-]+\.(?:jpe?g|png|webp)(?:\?[^\s\"']*)?)",
        str(raw_stdout or ""),
        re.IGNORECASE,
    )
    return m.group(1) if m else ""


def _extract_uploaded_videos(up_doc: Any) -> list[dict[str, Any]]:
    if isinstance(up_doc, list):
        return [x for x in up_doc if isinstance(x, dict)]
    if not isinstance(up_doc, dict):
        return []
    for cand in (
        up_doc.get("videos"),
        (up_doc.get("data") or {}).get("videos") if isinstance(up_doc.get("data"), dict) else None,
    ):
        if isinstance(cand, list):
            return [x for x in cand if isinstance(x, dict)]
    if isinstance(up_doc.get("data"), dict) and up_doc["data"].get("filename"):
        return [up_doc["data"]]
    if up_doc.get("filename"):
        return [up_doc]
    return []


class BiliupRunner:
    """Thin subprocess adapter over `biliup-cli`."""

    def __init__(
        self,
        *,
        biliup_bin: str | Path = "biliup",
        cookie_file: str | Path = "~/cookies.json",
        pin_initial_delay_sec: float = 2.0,
        pin_retry_delay_sec: float = 2.5,
        pin_max_attempts: int = 3,
    ) -> None:
        self.biliup_bin = str(biliup_bin)
        self.cookie_file = str(Path(cookie_file).expanduser())
        self.pin_initial_delay_sec = float(pin_initial_delay_sec)
        self.pin_retry_delay_sec = float(pin_retry_delay_sec)
        self.pin_max_attempts = int(pin_max_attempts)

    def _base_cmd(self) -> list[str]:
        return [self.biliup_bin, "--user-cookie", self.cookie_file]

    def _run(self, args: list[str], *, timeout: int = 60) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [*self._base_cmd(), *args],
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )

    def list_videos(self, *, is_pubing: bool = False) -> dict[str, Any]:
        flags = ["video", "list"]
        if is_pubing:
            flags.append("--is-pubing")
        flags.append("--json")
        r = self._run(flags, timeout=30)
        doc = parse_json_lenient(r.stdout)
        return {"ok": r.returncode == 0 and doc.get("success") is not False, "rc": r.returncode, "doc": doc}

    def upload_video(
        self,
        *,
        video_path: Path,
        cover_path: Path,
        title: str,
        desc: str,
        dynamic: str,
        tags: list[str],
        tid: int,
        copyright_flag: int = 1,
        dtime_ts: int | None = None,
        line: str = "",
        submit: str = "",
    ) -> dict[str, Any]:
        cmd = [
            "upload",
            str(video_path),
            "--copyright", str(int(copyright_flag)),
            "--tid", str(int(tid)),
            "--cover", str(cover_path),
            "--title", str(title),
            "--desc", str(desc),
            "--dynamic", str(dynamic),
            "--tag", ",".join(str(t).strip() for t in tags if str(t).strip()),
            "--no-reprint", "1",
            "--yes",
            "--no-interactive",
            "--json",
        ]
        if dtime_ts is not None:
            cmd.extend(["--dtime", str(int(dtime_ts))])
        if line:
            cmd.extend(["--line", str(line)])
        if submit:
            cmd.extend(["--submit", str(submit)])

        proc = self._run(cmd, timeout=900)
        resp = parse_json_lenient(proc.stdout)
        combined = f"{proc.stdout}\n{proc.stderr}"
        err_code = classify_error_code(combined)
        if proc.returncode != 0 or resp.get("success") is False:
            return {
                "ok": False,
                "rc": proc.returncode,
                "error_code": err_code or "upload_failed",
                "is_rate_limit": bool(err_code in RISK_THROTTLE_CODES),
                "is_auth_error": bool(err_code in AUTH_ERROR_CODES),
                "error": strip_ansi(proc.stderr or proc.stdout)[-400:],
            }

        bvid = extract_bvid(resp, proc.stdout)
        aid: int | None = None
        if not bvid:
            target_title = str(title).strip()
            for attempt in range(4):
                if attempt > 0:
                    time.sleep(3.0)
                for pubing in (True, False):
                    vl = self.list_videos(is_pubing=pubing)
                    archives = ((vl.get("doc") or {}).get("data") or {}).get("archives") or []
                    for arch in archives:
                        if isinstance(arch, dict) and str(arch.get("title") or "").strip() == target_title:
                            cand_bv = str(arch.get("bvid") or "").strip()
                            if cand_bv:
                                bvid = cand_bv
                                if arch.get("aid") not in (None, ""):
                                    try:
                                        aid = int(arch["aid"])
                                    except (TypeError, ValueError):
                                        aid = None
                                break
                    if bvid:
                        break
                if bvid:
                    break
        return {"ok": True, "bvid": bvid, "aid": aid, "resp": resp}

    def resolve_archive_meta(self, bvid: str, *, aid: int | None = None, cover_url: str = "") -> tuple[int, str]:
        """Resolve numeric `aid` and non-empty existing `cover_url` across public and pre-release endpoints."""
        eff_aid = int(aid or 0)
        eff_cover = str(cover_url or "").strip()

        if eff_aid <= 0 or not eff_cover:
            get_r = self._run(["video", "get", bvid, "--json"], timeout=30)
            get_doc = parse_json_lenient(get_r.stdout)
            arch = (get_doc.get("data") or {}) if isinstance(get_doc, dict) else {}
            if isinstance(arch.get("View"), dict):
                arch = arch["View"]
            if eff_aid <= 0 and arch.get("aid"):
                try:
                    eff_aid = int(arch["aid"])
                except (TypeError, ValueError):
                    pass
            if not eff_cover:
                eff_cover = str(arch.get("pic") or arch.get("cover") or "").strip()

        if eff_aid <= 0 or not eff_cover:
            for pubing in (True, False):
                vl = self.list_videos(is_pubing=pubing)
                archives = ((vl.get("doc") or {}).get("data") or {}).get("archives") or []
                for row_a in archives:
                    if isinstance(row_a, dict) and str(row_a.get("bvid") or "").strip() == bvid:
                        if eff_aid <= 0 and row_a.get("aid"):
                            try:
                                eff_aid = int(row_a["aid"])
                            except (TypeError, ValueError):
                                pass
                        if not eff_cover and row_a.get("cover"):
                            eff_cover = str(row_a["cover"]).strip()
                        break
                if eff_aid > 0 and eff_cover:
                    break

        cookie_path = Path(self.cookie_file)
        if (eff_aid <= 0 or not eff_cover) and cookie_path.is_file():
            try:
                ck_hdr, _ = _load_cookie_header_and_csrf(cookie_path)
                vreq = urllib.request.Request(
                    f"https://member.bilibili.com/x/vupre/web/archive/view?bvid={bvid}",
                    headers={
                        "Cookie": ck_hdr,
                        "Referer": "https://member.bilibili.com/",
                        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
                    },
                )
                with urllib.request.urlopen(vreq, timeout=15) as vresp:
                    vdoc = json.loads(vresp.read().decode("utf-8", "replace"))
                varch = ((vdoc.get("data") or {}).get("archive") or {}) if isinstance(vdoc, dict) else {}
                if eff_aid <= 0 and varch.get("aid"):
                    eff_aid = int(varch["aid"])
                if not eff_cover and varch.get("cover"):
                    eff_cover = str(varch["cover"]).strip()
            except Exception:
                pass
        return eff_aid, eff_cover

    def replace_video(
        self,
        *,
        bvid: str,
        video_path: Path,
        title: str,
        desc: str,
        dynamic: str,
        tags: list[str],
        tid: int,
        copyright_flag: int = 1,
        dtime_ts: int | None = None,
        aid: int | None = None,
        cover_url: str = "",
        line: str = "",
    ) -> dict[str, Any]:
        """In-place replace P1 video file via `upload-file` + `/x/vu/web/edit` preserving `bvid` and cover."""
        eff_bvid = str(bvid or "").strip()
        if not eff_bvid:
            return {"ok": False, "error_code": "missing_bvid", "is_rate_limit": False, "is_auth_error": False, "error": "missing_bvid"}

        eff_aid, eff_cover = self.resolve_archive_meta(eff_bvid, aid=aid, cover_url=cover_url)
        if eff_aid <= 0:
            return {"ok": False, "error_code": "missing_aid", "is_rate_limit": False, "is_auth_error": False, "error": f"aid_not_found:{eff_bvid}"}
        if not eff_cover:
            return {"ok": False, "error_code": "missing_cover_url", "is_rate_limit": False, "is_auth_error": False, "error": f"cover_url_not_found:{eff_bvid}"}

        try:
            cookie_header, csrf = _load_cookie_header_and_csrf(Path(self.cookie_file))
        except Exception as exc:
            return {"ok": False, "error_code": "-101", "is_rate_limit": False, "is_auth_error": True, "error": str(exc)[:200]}

        with tempfile.TemporaryDirectory(prefix="bili_swap_") as td:
            saved_json = Path(td) / "uploaded_videos.json"
            up_args = [
                "video", "upload-file", str(video_path),
                "--output", str(saved_json),
                "--yes", "--no-interactive", "--json",
            ]
            if line:
                up_args.extend(["--line", str(line)])
            up_r = self._run(up_args, timeout=900)
            combined = f"{up_r.stdout}\n{up_r.stderr}"
            err_code = classify_error_code(combined)
            if up_r.returncode != 0:
                return {
                    "ok": False,
                    "rc": up_r.returncode,
                    "error_code": err_code or "upload_file_failed",
                    "is_rate_limit": bool(err_code in RISK_THROTTLE_CODES),
                    "is_auth_error": bool(err_code in AUTH_ERROR_CODES),
                    "error": strip_ansi(up_r.stderr or up_r.stdout)[-400:],
                }
            if saved_json.is_file():
                try:
                    up_doc: Any = json.loads(saved_json.read_text(encoding="utf-8"))
                except ValueError:
                    up_doc = parse_json_lenient(up_r.stdout)
            else:
                up_doc = parse_json_lenient(up_r.stdout)
            videos_list = _extract_uploaded_videos(up_doc)
            new_filename = str(videos_list[0].get("filename") or "").strip() if videos_list else ""
            if not new_filename:
                return {
                    "ok": False,
                    "error_code": "upload_filename_missing",
                    "is_rate_limit": False,
                    "is_auth_error": False,
                    "error": "upload_file_response_missing_filename",
                }

        body: dict[str, Any] = {
            "aid": eff_aid,
            "copyright": int(copyright_flag),
            "source": "",
            "tid": int(tid),
            "cover": eff_cover,
            "title": str(title),
            "tag": ",".join(str(t).strip() for t in tags if str(t).strip()),
            "desc_format_id": 0,
            "desc": str(desc),
            "dynamic": str(dynamic),
            "no_reprint": 1,
            **({"dtime": int(dtime_ts)} if dtime_ts is not None else {}),
            "videos": [{"filename": new_filename, "title": str(title)[:80], "desc": ""}],
        }
        req = urllib.request.Request(
            f"https://member.bilibili.com/x/vu/web/edit?csrf={csrf}",
            data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
            headers={
                "Content-Type": "application/json; charset=utf-8",
                "Cookie": cookie_header,
                "Referer": "https://member.bilibili.com/",
                "Origin": "https://member.bilibili.com",
                "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                edit_resp = json.loads(resp.read().decode("utf-8", "replace"))
        except urllib.error.HTTPError as he:
            err_body = he.read().decode("utf-8", "replace")[:240]
            err_code = classify_error_code(f"{he.code} {err_body}")
            return {
                "ok": False,
                "error_code": err_code or f"http_{he.code}",
                "is_rate_limit": bool(he.code == 412 or err_code in RISK_THROTTLE_CODES),
                "is_auth_error": bool(err_code in AUTH_ERROR_CODES),
                "error": f"web_edit_http_{he.code}:{err_body}",
            }
        except Exception as exc:
            return {"ok": False, "error_code": "web_edit_error", "is_rate_limit": False, "is_auth_error": False, "error": str(exc)[:240]}

        resp_code = str(edit_resp.get("code", -1))
        if resp_code != "0":
            msg = str(edit_resp.get("message") or "")
            err_code = resp_code if (resp_code in RISK_THROTTLE_CODES or resp_code in AUTH_ERROR_CODES) else classify_error_code(msg)
            return {
                "ok": False,
                "error_code": err_code or resp_code,
                "is_rate_limit": bool(err_code in RISK_THROTTLE_CODES),
                "is_auth_error": bool(err_code in AUTH_ERROR_CODES),
                "error": f"web_edit_code_{resp_code}:{msg[:200]}",
            }
        return {
            "ok": True,
            "bvid": eff_bvid,
            "aid": eff_aid,
            "filename": new_filename,
            "cover_url": eff_cover,
            "dtime": int(dtime_ts) if dtime_ts is not None else None,
        }

    def replace_cover(
        self,
        *,
        bvid: str,
        cover_path: Path,
        dtime_ts: int | None = None,
    ) -> dict[str, Any]:
        """In-place replace cover via `biliup video upload-cover` + `video edit` preserving video P1 and `dtime`."""
        eff_bvid = str(bvid or "").strip()
        if not eff_bvid:
            return {"ok": False, "error_code": "missing_bvid", "is_rate_limit": False, "is_auth_error": False, "error": "missing_bvid"}

        up_r = self._run(
            ["video", "upload-cover", str(cover_path), "--yes", "--no-interactive", "--json"],
            timeout=120,
        )
        up_doc = parse_json_lenient(up_r.stdout)
        up_combined = f"{up_r.stdout}\n{up_r.stderr}"
        up_err_code = classify_error_code(up_combined)
        if up_r.returncode != 0 or up_doc.get("success") is False:
            return {
                "ok": False,
                "rc": up_r.returncode,
                "error_code": up_err_code or "upload_cover_failed",
                "is_rate_limit": bool(up_err_code in RISK_THROTTLE_CODES),
                "is_auth_error": bool(up_err_code in AUTH_ERROR_CODES),
                "error": strip_ansi(up_r.stderr or up_r.stdout)[-400:],
            }

        new_cover_url = _extract_cover_url(up_doc, up_r.stdout)
        if not new_cover_url:
            return {
                "ok": False,
                "error_code": "cover_url_missing",
                "is_rate_limit": False,
                "is_auth_error": False,
                "error": "upload_cover_response_missing_url",
            }
        if new_cover_url.startswith("//"):
            new_cover_url = "https:" + new_cover_url

        edit_args = ["video", "edit", eff_bvid, "--cover", new_cover_url]
        if dtime_ts is not None:
            edit_args.extend(["--dtime", str(int(dtime_ts))])
        edit_args.extend(["--yes", "--no-interactive", "--json"])
        ed_r = self._run(edit_args, timeout=90)
        ed_doc = parse_json_lenient(ed_r.stdout)
        ed_combined = f"{ed_r.stdout}\n{ed_r.stderr}"
        ed_err_code = classify_error_code(ed_combined)
        if ed_r.returncode != 0 or ed_doc.get("success") is False:
            return {
                "ok": False,
                "rc": ed_r.returncode,
                "error_code": ed_err_code or "video_edit_failed",
                "is_rate_limit": bool(ed_err_code in RISK_THROTTLE_CODES),
                "is_auth_error": bool(ed_err_code in AUTH_ERROR_CODES),
                "error": strip_ansi(ed_r.stderr or ed_r.stdout)[-400:],
            }

        data_obj = ed_doc.get("data") if isinstance(ed_doc.get("data"), dict) else {}
        res_obj = data_obj.get("result") if isinstance(data_obj.get("result"), dict) else {}
        res_code_raw = res_obj.get("code")
        if res_code_raw not in (None, 0, "0"):
            resp_code = str(res_code_raw)
            msg = str(res_obj.get("message") or "")
            err_code = resp_code if (resp_code in RISK_THROTTLE_CODES or resp_code in AUTH_ERROR_CODES) else classify_error_code(msg)
            return {
                "ok": False,
                "error_code": err_code or resp_code,
                "is_rate_limit": bool(err_code in RISK_THROTTLE_CODES),
                "is_auth_error": bool(err_code in AUTH_ERROR_CODES),
                "error": f"video_edit_code_{resp_code}:{msg[:200]}",
            }
        return {
            "ok": True,
            "bvid": eff_bvid,
            "cover_url": new_cover_url,
            "dtime": int(dtime_ts) if dtime_ts is not None else None,
        }

    def pin_comment(
        self,
        *,
        bvid: str,
        comment_text: str,
        existing_rpid: str | None = None,
        on_rpid_created: Any = None,
    ) -> dict[str, Any]:
        """Idempotently post (if needed) and pin a source comment without duplicate reposts."""
        rpid = str(existing_rpid or "").strip()
        reused = bool(rpid)
        if not rpid:
            add_r = self._run(
                ["comment", "add", bvid, comment_text, "--yes", "--no-interactive", "--json"],
                timeout=30,
            )
            add_doc = parse_json_lenient(add_r.stdout)
            rpid = extract_rpid(add_doc, add_r.stdout) if add_r.returncode == 0 and add_doc.get("success") is not False else ""
            if add_r.returncode != 0 or add_doc.get("success") is False or not rpid:
                err_msg = (
                    str(add_doc.get("error") or add_doc.get("message") or "").strip()
                    or strip_ansi(add_r.stdout or add_r.stderr).strip()
                )[:240]
                return {"ok": False, "retryable": True, "status": "pending_post_audit", "bvid": bvid, "error": err_msg}
            if callable(on_rpid_created):
                on_rpid_created(rpid)
            if self.pin_initial_delay_sec > 0:
                time.sleep(self.pin_initial_delay_sec)

        pinned = False
        last_err = ""
        for attempt in range(max(1, self.pin_max_attempts)):
            if attempt > 0 and self.pin_retry_delay_sec > 0:
                time.sleep(self.pin_retry_delay_sec)
            top_r = self._run(
                ["comment", "top", bvid, rpid, "--yes", "--no-interactive", "--json"],
                timeout=30,
            )
            top_doc = parse_json_lenient(top_r.stdout)
            if top_r.returncode == 0 and top_doc.get("success") is not False:
                pinned = True
                last_err = ""
                break
            err_field = top_doc.get("error")
            if isinstance(err_field, dict):
                err_text = json.dumps(err_field, ensure_ascii=False)
            else:
                err_text = str(err_field or top_doc.get("message") or "").strip()
            last_err = (err_text or strip_ansi(top_r.stdout or top_r.stderr).strip())[:240]

        return {
            "ok": True,
            "bvid": bvid,
            "rpid": rpid,
            "pinned": pinned,
            "status": "pinned" if pinned else "posted_unpinned",
            "reused_existing_rpid": reused,
            **({"error": last_err} if last_err and not pinned else {}),
        }

    def fetch_analytics_overview(self) -> dict[str, Any]:
        r = self._run(["analytics", "overview", "--json"], timeout=30)
        doc = parse_json_lenient(r.stdout)
        return {"ok": r.returncode == 0 and doc.get("success") is not False, "overview": doc}

    def list_comments(self, bvid: str) -> dict[str, Any]:
        r = self._run(["comment", "list", bvid, "--json"], timeout=30)
        doc = parse_json_lenient(r.stdout)
        return {"ok": r.returncode == 0 and doc.get("success") is not False, "data": doc.get("data") or {}}
