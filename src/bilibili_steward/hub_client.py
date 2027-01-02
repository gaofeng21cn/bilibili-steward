"""Stdlib HTTP client for the OPL Content Matrix v3 state hub."""
from __future__ import annotations

import hashlib, json, os, urllib.error, urllib.parse, urllib.request
from pathlib import Path
from typing import Any

def _resolve_secret(explicit: str | None, env_key: str, file_env: str, default_rel: str) -> str:
    if raw := str(explicit or os.environ.get(env_key) or "").strip():
        return raw
    fp = Path(os.environ.get(file_env) or (Path.home() / default_rel)).expanduser()
    return fp.read_text(encoding="utf-8").strip() if fp.is_file() else ""

def resolve_state_api_url(explicit: str | None = None) -> str:
    return _resolve_secret(explicit, "OPL_STATE_API_URL", "OPL_STATE_URL_FILE", ".config/opl/matrix-state-api.url").rstrip("/")
def resolve_bearer_token(explicit: str | None = None) -> str:
    return _resolve_secret(explicit, "OPL_STATE_BEARER_TOKEN", "OPL_STATE_TOKEN_FILE", ".config/opl/matrix-state-api.token")
def _parse_json(raw: str, *, fallback_err: bool = False) -> dict[str, Any]:
    try: return json.loads(raw) if raw.strip() else {}
    except ValueError: return {"ok": False, "error": raw[:300]} if fallback_err else {}

class MatrixHubClient:
    """Bearer-authenticated JSON + streaming Range artifact client."""

    def __init__(self, *, base_url: str | None = None, bearer_token: str | None = None, timeout_sec: float = 30.0) -> None:
        self.base_url, self.bearer_token, self.timeout_sec = resolve_state_api_url(base_url), resolve_bearer_token(bearer_token), float(timeout_sec)

    @property
    def configured(self) -> bool:
        return bool(self.base_url)

    def _headers(self, *, content_type: str | None = None) -> dict[str, str]:
        return {"Accept": "application/json", **({"Authorization": f"Bearer {self.bearer_token}"} if self.bearer_token else {}), **({"Content-Type": content_type} if content_type else {})}

    def _request_json(self, method: str, path: str, *, params: dict[str, Any] | None = None, payload: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
        if not self.base_url:
            return 0, {"ok": False, "error": "hub_url_not_configured"}
        clean = {k: str(v) for k, v in (params or {}).items() if v is not None and str(v) != ""}
        url = f"{self.base_url}{path}" + (f"?{urllib.parse.urlencode(clean)}" if clean else "")
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(url, data=data, headers=self._headers(content_type="application/json; charset=utf-8" if data is not None else None), method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_sec) as resp:
                return int(resp.status), _parse_json(resp.read().decode("utf-8", errors="replace"))
        except urllib.error.HTTPError as exc:
            return int(exc.code), _parse_json(exc.read().decode("utf-8", errors="replace") if exc.fp else "", fallback_err=True)
        except Exception as exc:
            return 0, {"ok": False, "error": str(exc)[:300]}

    def get_json(self, path: str, *, params: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]: return self._request_json("GET", path, params=params)
    def post_json(self, path: str, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]: return self._request_json("POST", path, payload=payload)
    def fetch_artifact_json(self, rel_uri: str) -> tuple[int, dict[str, Any]]:
        return self.get_json(f"/v1/artifacts/{urllib.parse.quote(str(rel_uri or '').strip().lstrip('/'), safe='/')}")

    def download_artifact_to_file(
        self, rel_uri: str, dst_path: Path, *, expected_sha256: str | None = None,
        timeout_sec: float = 300.0, chunk_bytes: int = 512 * 1024,
    ) -> dict[str, Any]:
        """Stream an artifact from `/v1/artifacts/<rel_uri>` to disk atomically with SHA-256 check."""
        if not self.base_url:
            return {"ok": False, "error": "hub_url_not_configured"}
        clean = str(rel_uri or "").strip().lstrip("/")
        if not clean or ".." in clean.split("/"):
            return {"ok": False, "error": f"invalid_artifact_uri:{rel_uri!r}"}
        req = urllib.request.Request(f"{self.base_url}/v1/artifacts/{urllib.parse.quote(clean, safe='/')}", headers=self._headers(), method="GET")
        dst_path.parent.mkdir(parents=True, exist_ok=True)
        tmp, h, total = dst_path.with_name(f".{dst_path.name}.part.{os.getpid()}"), hashlib.sha256(), 0
        try:
            with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
                if (status := int(resp.status)) not in (200, 206):
                    return {"ok": False, "status": status, "error": f"artifact_http_{status}"}
                with tmp.open("wb") as fh:
                    while chunk := resp.read(chunk_bytes):
                        fh.write(chunk); h.update(chunk); total += len(chunk)
                    fh.flush(); os.fsync(fh.fileno())
            actual, exp = h.hexdigest(), str(expected_sha256 or "").strip().lower()
            if exp and actual.lower() != exp:
                tmp.unlink(missing_ok=True)
                return {"ok": False, "error": "sha256_mismatch", "expected_sha256": exp, "actual_sha256": actual, "bytes": total}
            os.replace(tmp, dst_path)
            return {"ok": True, "path": str(dst_path), "sha256": actual, "bytes": total}
        except urllib.error.HTTPError as exc:
            tmp.unlink(missing_ok=True)
            return {"ok": False, "status": int(exc.code), "error": f"artifact_http_{exc.code}"}
        except Exception as exc:
            tmp.unlink(missing_ok=True)
            return {"ok": False, "error": str(exc)[:300]}

    def send_heartbeat(
        self, *, node_id: str, role: str = "publisher", lan_base_url: str = "",
        capabilities: list[str] | None = None, slots: dict[str, Any] | None = None, status: str = "online",
    ) -> tuple[int, dict[str, Any]]:
        return self.post_json("/v1/nodes/heartbeat", {"node_id": node_id, "role": role, "lan_base_url": lan_base_url, "capabilities": capabilities or ["biliup", "publisher"], "slots": slots or {}, "status": status})
