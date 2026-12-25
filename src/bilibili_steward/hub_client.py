"""Stdlib HTTP client for the OPL Content Matrix v3 state hub."""
from __future__ import annotations

import hashlib
import json
import os
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any


def resolve_state_api_url(explicit: str | None = None) -> str:
    raw = str(explicit or os.environ.get("OPL_STATE_API_URL") or "").strip()
    if not raw:
        url_file = Path(
            os.environ.get("OPL_STATE_URL_FILE")
            or (Path.home() / ".config/opl/matrix-state-api.url")
        ).expanduser()
        if url_file.is_file():
            raw = url_file.read_text(encoding="utf-8").strip()
    return raw.rstrip("/")


def resolve_bearer_token(explicit: str | None = None) -> str:
    raw = str(explicit or os.environ.get("OPL_STATE_BEARER_TOKEN") or "").strip()
    if not raw:
        tok_file = Path(
            os.environ.get("OPL_STATE_TOKEN_FILE")
            or (Path.home() / ".config/opl/matrix-state-api.token")
        ).expanduser()
        if tok_file.is_file():
            raw = tok_file.read_text(encoding="utf-8").strip()
    return raw


class MatrixHubClient:
    """Bearer-authenticated JSON + streaming Range artifact client."""

    def __init__(
        self,
        *,
        base_url: str | None = None,
        bearer_token: str | None = None,
        timeout_sec: float = 30.0,
    ) -> None:
        self.base_url = resolve_state_api_url(base_url)
        self.bearer_token = resolve_bearer_token(bearer_token)
        self.timeout_sec = float(timeout_sec)

    @property
    def configured(self) -> bool:
        return bool(self.base_url)

    def _headers(self, *, content_type: str | None = None) -> dict[str, str]:
        hdrs: dict[str, str] = {"Accept": "application/json"}
        if self.bearer_token:
            hdrs["Authorization"] = f"Bearer {self.bearer_token}"
        if content_type:
            hdrs["Content-Type"] = content_type
        return hdrs

    def get_json(self, path: str, *, params: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
        if not self.base_url:
            return 0, {"ok": False, "error": "hub_url_not_configured"}
        url = f"{self.base_url}{path}"
        if params:
            clean = {k: str(v) for k, v in params.items() if v is not None and str(v) != ""}
            if clean:
                url = f"{url}?{urllib.parse.urlencode(clean)}"
        req = urllib.request.Request(url, headers=self._headers(), method="GET")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_sec) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                return int(resp.status), json.loads(raw) if raw.strip() else {}
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
            try:
                doc = json.loads(body) if body.strip() else {}
            except ValueError:
                doc = {"ok": False, "error": body[:300]}
            return int(exc.code), doc
        except Exception as exc:
            return 0, {"ok": False, "error": str(exc)[:300]}

    def post_json(self, path: str, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        if not self.base_url:
            return 0, {"ok": False, "error": "hub_url_not_configured"}
        url = f"{self.base_url}{path}"
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=data,
            headers=self._headers(content_type="application/json; charset=utf-8"),
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_sec) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                return int(resp.status), json.loads(raw) if raw.strip() else {}
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
            try:
                doc = json.loads(body) if body.strip() else {}
            except ValueError:
                doc = {"ok": False, "error": body[:300]}
            return int(exc.code), doc
        except Exception as exc:
            return 0, {"ok": False, "error": str(exc)[:300]}

    def fetch_artifact_json(self, rel_uri: str) -> tuple[int, dict[str, Any]]:
        clean = str(rel_uri or "").strip().lstrip("/")
        quoted = urllib.parse.quote(clean, safe="/")
        return self.get_json(f"/v1/artifacts/{quoted}")

    def download_artifact_to_file(
        self,
        rel_uri: str,
        dst_path: Path,
        *,
        expected_sha256: str | None = None,
        timeout_sec: float = 300.0,
        chunk_bytes: int = 512 * 1024,
    ) -> dict[str, Any]:
        """Stream an artifact from `/v1/artifacts/<rel_uri>` to disk atomically with SHA-256 check."""
        if not self.base_url:
            return {"ok": False, "error": "hub_url_not_configured"}
        clean = str(rel_uri or "").strip().lstrip("/")
        if not clean or ".." in clean.split("/"):
            return {"ok": False, "error": f"invalid_artifact_uri:{rel_uri!r}"}
        quoted = urllib.parse.quote(clean, safe="/")
        url = f"{self.base_url}/v1/artifacts/{quoted}"
        req = urllib.request.Request(url, headers=self._headers(), method="GET")
        dst_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = dst_path.with_name(f".{dst_path.name}.part.{os.getpid()}")
        h = hashlib.sha256()
        total = 0
        try:
            with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
                status = int(resp.status)
                if status not in (200, 206):
                    return {"ok": False, "status": status, "error": f"artifact_http_{status}"}
                with tmp_path.open("wb") as fh:
                    while True:
                        chunk = resp.read(chunk_bytes)
                        if not chunk:
                            break
                        fh.write(chunk)
                        h.update(chunk)
                        total += len(chunk)
                    fh.flush()
                    os.fsync(fh.fileno())
            actual_sha = h.hexdigest()
            exp = str(expected_sha256 or "").strip().lower()
            if exp and actual_sha.lower() != exp:
                tmp_path.unlink(missing_ok=True)
                return {
                    "ok": False,
                    "error": "sha256_mismatch",
                    "expected_sha256": exp,
                    "actual_sha256": actual_sha,
                    "bytes": total,
                }
            os.replace(tmp_path, dst_path)
            return {"ok": True, "path": str(dst_path), "sha256": actual_sha, "bytes": total}
        except urllib.error.HTTPError as exc:
            tmp_path.unlink(missing_ok=True)
            return {"ok": False, "status": int(exc.code), "error": f"artifact_http_{exc.code}"}
        except Exception as exc:
            tmp_path.unlink(missing_ok=True)
            return {"ok": False, "error": str(exc)[:300]}

    def send_heartbeat(
        self,
        *,
        node_id: str,
        role: str = "publisher",
        lan_base_url: str = "",
        capabilities: list[str] | None = None,
        slots: dict[str, Any] | None = None,
        status: str = "online",
    ) -> tuple[int, dict[str, Any]]:
        return self.post_json(
            "/v1/nodes/heartbeat",
            {
                "node_id": node_id,
                "role": role,
                "lan_base_url": lan_base_url,
                "capabilities": capabilities or ["biliup", "publisher"],
                "slots": slots or {},
                "status": status,
            },
        )
