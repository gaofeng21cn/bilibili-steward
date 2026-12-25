"""Headless wrapper around `biliup-cli` with idempotent comment pinning & risk-code detection."""
from __future__ import annotations

import json
import re
import subprocess
import time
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
