from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

import httpx

from plugin.proxy import proxy_to_url

API_BASE = "https://black-api-pjb3.onrender.com"
TASKS_PATH = "/api/tasks"
SUBMIT_PATH = "/api/submit"
HEALTH_PATH = "/api/health"
SITE_ORIGIN = "https://www.blackhood.xyz"
SITE_REFERER = "https://www.blackhood.xyz/"

WALLET_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")

USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/150.0.0.0 Safari/537.36"
)

_ALREADY_TOKENS = (
    "already",
    "exist",
    "duplicate",
    "recorded",
    "you are in",
    "already submitted",
)


class SafeRequestError(Exception):
    """Network/proxy failure without secret-bearing message text."""

    def __init__(self, code: str = "request_failed") -> None:
        self.code = code
        super().__init__(code)


class ApiRejected(Exception):
    """API answered without a usable waitlist result."""

    def __init__(self, code: str, http_status: int = 0) -> None:
        self.code = code
        self.http_status = http_status
        super().__init__(code)


@dataclass(frozen=True)
class TaskList:
    http_status: int
    task_count: int
    types: tuple[str, ...]


@dataclass(frozen=True)
class HealthSnapshot:
    http_status: int
    ok: bool


@dataclass(frozen=True)
class SubmitResult:
    http_status: int
    already_existed: bool
    followed_x: bool


def normalize_wallet(raw: str) -> str:
    value = (raw or "").strip()
    if not WALLET_RE.match(value):
        raise ValueError("invalid_wallet")
    return value.lower()


def _client_headers(*, json_body: bool = False) -> dict[str, str]:
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
        "Origin": SITE_ORIGIN,
        "Referer": SITE_REFERER,
    }
    if json_body:
        headers["Content-Type"] = "application/json"
    return headers


def _http_client(*, proxy: str, timeout_seconds: int) -> httpx.Client:
    return httpx.Client(
        proxy=proxy_to_url(proxy),
        timeout=httpx.Timeout(timeout_seconds),
        follow_redirects=True,
        headers=_client_headers(),
    )


def fetch_health(*, proxy: str, timeout_seconds: int) -> HealthSnapshot:
    try:
        with _http_client(proxy=proxy, timeout_seconds=timeout_seconds) as client:
            response = client.get(f"{API_BASE}{HEALTH_PATH}")
            status_code = int(response.status_code)
            try:
                data = response.json()
            except Exception:
                data = {}
    except httpx.TimeoutException:
        raise SafeRequestError("timeout") from None
    except httpx.ProxyError:
        raise SafeRequestError("proxy_error") from None
    except httpx.HTTPError:
        raise SafeRequestError("request_failed") from None

    if status_code != 200 or not isinstance(data, dict):
        raise ApiRejected(_status_code_name(status_code), status_code)
    status = str(data.get("status") or "").strip().lower()
    if status != "ok":
        raise ApiRejected("api_unhealthy", status_code)
    return HealthSnapshot(http_status=status_code, ok=True)


def fetch_tasks(*, proxy: str, timeout_seconds: int) -> TaskList:
    try:
        with _http_client(proxy=proxy, timeout_seconds=timeout_seconds) as client:
            response = client.get(f"{API_BASE}{TASKS_PATH}")
            status_code = int(response.status_code)
            try:
                data = response.json()
            except Exception:
                data = {}
    except httpx.TimeoutException:
        raise SafeRequestError("timeout") from None
    except httpx.ProxyError:
        raise SafeRequestError("proxy_error") from None
    except httpx.HTTPError:
        raise SafeRequestError("request_failed") from None

    if status_code != 200 or not isinstance(data, dict):
        raise ApiRejected(_status_code_name(status_code), status_code)
    raw_tasks = data.get("tasks")
    if not isinstance(raw_tasks, list):
        raise ApiRejected("missing_tasks", status_code)

    types: list[str] = []
    for item in raw_tasks:
        if not isinstance(item, dict):
            continue
        kind = str(item.get("type") or "").strip()
        if kind and re.match(r"^[a-z0-9_]{1,64}$", kind):
            types.append(kind)

    if not types:
        raise ApiRejected("empty_tasks", status_code)
    return TaskList(
        http_status=status_code,
        task_count=len(types),
        types=tuple(types),
    )


def submit_wallet(
    *,
    wallet: str,
    proxy: str,
    timeout_seconds: int,
    followed_x: bool = True,
) -> SubmitResult:
    """POST wallet + followedX to BLACK waitlist via account proxy.

    Quests are closed by the official flag the site itself sends after
    the continue clicks. Never raises with proxy/wallet/body text.
    """
    wallet = normalize_wallet(wallet)
    if not followed_x:
        raise ApiRejected("follow_required", 0)

    payload = {"walletAddress": wallet, "followedX": True}

    try:
        with httpx.Client(
            proxy=proxy_to_url(proxy),
            timeout=httpx.Timeout(timeout_seconds),
            follow_redirects=True,
            headers=_client_headers(json_body=True),
        ) as client:
            response = client.post(f"{API_BASE}{SUBMIT_PATH}", json=payload)
            status_code = int(response.status_code)
            try:
                data = response.json()
            except Exception:
                data = {}
    except httpx.TimeoutException:
        raise SafeRequestError("timeout") from None
    except httpx.ProxyError:
        raise SafeRequestError("proxy_error") from None
    except httpx.HTTPError:
        raise SafeRequestError("request_failed") from None

    if not isinstance(data, dict):
        data = {}

    if status_code in {200, 201} and data.get("ok") is True:
        already = _body_means_already(data)
        return SubmitResult(
            http_status=status_code,
            already_existed=already,
            followed_x=True,
        )

    if status_code in {409, 422} or _body_means_already(data):
        return SubmitResult(
            http_status=status_code,
            already_existed=True,
            followed_x=True,
        )

    raise ApiRejected(_status_code_name(status_code, data), status_code)


def _body_means_already(data: dict[str, Any]) -> bool:
    for key in ("already", "exists", "alreadyExists", "already_registered", "duplicate"):
        if data.get(key) is True:
            return True
    for key in ("message", "error", "code", "reason"):
        raw = data.get(key)
        if not isinstance(raw, str):
            continue
        low = raw.lower()
        if any(token in low for token in _ALREADY_TOKENS):
            return True
    return False


def _status_code_name(status_code: int, data: dict[str, Any] | None = None) -> str:
    if data:
        raw = data.get("error")
        if isinstance(raw, str):
            low = raw.lower()
            if "invalid evm" in low or "wallet address" in low:
                return "invalid_wallet"
            if "follow" in low:
                return "follow_required"
            if "too many" in low or "try again later" in low:
                return "rate_limited"
            if any(token in low for token in _ALREADY_TOKENS):
                return "already_registered"
    if status_code == 409:
        return "already_registered"
    if status_code == 429:
        return "rate_limited"
    if status_code == 400:
        return "bad_request"
    if status_code == 403:
        return "forbidden"
    if 500 <= status_code < 600:
        return "server_error"
    return "unexpected_http_status"
