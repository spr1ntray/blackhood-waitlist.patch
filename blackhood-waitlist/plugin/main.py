from __future__ import annotations

import random
import threading
import time
from typing import Any

from soft_hub.sdk import CancelledError, HubAccount, HubContext

from plugin.client import (
    ApiRejected,
    SafeRequestError,
    fetch_tasks,
    normalize_wallet,
    submit_wallet,
)
from plugin.identity import slug_search_list
from plugin.listing import parse_eth_wei
from plugin.opensea_drop import (
    DropRejected,
    active_stage_watch_message,
    assert_safe_mint_tx,
    build_mint_tx,
    collect_mint_targets,
    find_drop,
    tx_value_wei,
)
from plugin.proxy import proxy_to_url
from plugin.rpc import RpcError
from plugin.txsend import send_prepared_tx, token_id_from_receipt, wait_receipt

PRIMARY_KIND = "account_snapshot"
MINT_KIND = "account_mint"
_REGISTER_KEYS = frozenset({"outcome", "followed_x", "task_count"})
_MINT_KEYS = frozenset({"outcome", "stage", "minted", "token_id", "tx_hash"})


class _RunGate:
    """Thread-safe in-run parent outcomes for strict chain order."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._succeeded: set[str] = set()
        self._failed: set[str] = set()

    def mark(self, account_id: str, ok: bool) -> None:
        with self._lock:
            if ok:
                self._succeeded.add(account_id)
                self._failed.discard(account_id)
            else:
                self._failed.add(account_id)

    def succeeded(self, account_id: str) -> bool:
        with self._lock:
            return account_id in self._succeeded

    def failed(self, account_id: str) -> bool:
        with self._lock:
            return account_id in self._failed


class _RandomAccountPause:
    """Per-account random delay from [min_ms, max_ms], plus optional start stagger."""

    def __init__(self, min_ms: int, max_ms: int) -> None:
        lo = max(0, int(min_ms))
        hi = max(0, int(max_ms))
        if hi < lo:
            lo, hi = hi, lo
        self._lo = lo
        self._hi = hi
        self._lock = threading.Lock()
        self._next_at = 0.0

    def wait(self, context: HubContext) -> int:
        if self._hi <= 0 and self._lo <= 0:
            return 0
        chosen = random.randint(self._lo, self._hi)
        with self._lock:
            now = time.monotonic()
            start_at = max(now, self._next_at)
            self._next_at = start_at + (chosen / 1000.0)
        delay = start_at - time.monotonic()
        if delay > 0:
            _interruptible_sleep(context, delay)
        return chosen


def run(context: HubContext) -> dict[str, Any]:
    if context.action_id == "register_waitlist":
        return _run_register(context)
    if context.action_id == "mint":
        return _run_mint(context)
    raise ValueError("unsupported_action")


def _run_register(context: HubContext) -> dict[str, Any]:
    timeout_seconds = _int_option(context.options, "timeout_seconds", 30, 5, 120)
    account_lo, account_hi = _ms_range(
        context.options,
        "account_pause_min_ms",
        "account_pause_max_ms",
        default_lo=800,
        default_hi=2000,
        high=30000,
    )
    level_lo, level_hi = _ms_range(
        context.options,
        "level_pause_min_ms",
        "level_pause_max_ms",
        default_lo=1500,
        default_hi=3500,
        high=60000,
    )

    gate = _RunGate()
    account_pause = _RandomAccountPause(account_lo, account_hi)
    counters = {
        "total": len(context.accounts),
        "succeeded": 0,
        "failed": 0,
        "blocked": 0,
        "cancelled": 0,
        "levels": 0,
    }
    lock = threading.Lock()
    selected_ids = {account.id for account in context.accounts}

    levels = _referral_levels(context)
    counters["levels"] = len(levels)

    context.log(
        "Старт регистрации BLACK waitlist",
        data={
            "accounts": len(context.accounts),
            "levels": len(levels),
            "account_concurrency": int(
                getattr(context, "account_concurrency", 1) or 1
            ),
            "account_pause_ms": [account_lo, account_hi],
            "level_pause_ms": [level_lo, level_hi],
            "timeout_seconds": timeout_seconds,
        },
    )

    def worker(account: HubAccount) -> str:
        status = _process_register(
            context,
            account,
            timeout_seconds=timeout_seconds,
            gate=gate,
            selected_ids=selected_ids,
            account_pause=account_pause,
        )
        with lock:
            counters[status] = counters.get(status, 0) + 1
        return status

    for level_index, level in enumerate(levels):
        context.check_cancelled()
        context.log(
            f"Уровень реферальной цепи {level_index}",
            data={"accounts": len(level), "level": level_index},
        )
        context.map_accounts(worker, accounts=level)
        if level_index + 1 < len(levels) and (level_lo > 0 or level_hi > 0):
            chosen = random.randint(level_lo, level_hi)
            if chosen > 0:
                context.log(
                    "Пауза между уровнями цепи",
                    data={
                        "level_pause_ms": chosen,
                        "level_pause_range_ms": [level_lo, level_hi],
                        "from_level": level_index,
                        "to_level": level_index + 1,
                    },
                )
                context.emit(
                    "heartbeat",
                    message="Пауза между уровнями",
                    data={"level_pause_ms": chosen},
                )
                _interruptible_sleep(context, chosen / 1000.0)
                context.log(
                    "Пауза между уровнями завершена",
                    data={"level_pause_ms": chosen},
                )

    return {
        "total": counters["total"],
        "succeeded": counters.get("succeeded", 0),
        "failed": counters.get("failed", 0),
        "blocked": counters.get("blocked", 0),
        "cancelled": counters.get("cancelled", 0),
        "levels": counters["levels"],
    }


def _process_register(
    context: HubContext,
    account: HubAccount,
    *,
    timeout_seconds: int,
    gate: _RunGate,
    selected_ids: set[str],
    account_pause: _RandomAccountPause,
) -> str:
    context.check_cancelled()
    account_pause.wait(context)
    context.check_cancelled()
    context.account_state(
        account.id,
        status="running",
        stage="preflight",
        progress=0.05,
        message="Проверяем кошелёк и proxy",
    )

    write_sent = False
    try:
        try:
            wallet = normalize_wallet(account.evm_address)
            proxy = account.secret("proxy")
            proxy_to_url(proxy)
        except (KeyError, ValueError):
            _finish(
                context,
                account,
                status="blocked",
                stage="preflight",
                message="Нет адреса или proxy, либо они неверные",
                result_status="blocked",
                data={"outcome": "blocked", "followed_x": False, "task_count": 0},
            )
            gate.mark(account.id, False)
            return "blocked"

        parent_block = _parent_block_reason(context, account, gate, selected_ids)
        if parent_block is not None:
            _finish(
                context,
                account,
                status="blocked",
                stage="referral",
                message=parent_block,
                result_status="blocked",
                data={"outcome": "blocked", "followed_x": False, "task_count": 0},
            )
            gate.mark(account.id, False)
            return "blocked"

        has_parent = _has_parent_in_topology(context, account)
        context.log(
            "Реферальная привязка готова",
            account_id=account.id,
            data={
                "has_parent": has_parent,
                "depth": int(getattr(account, "referral_depth", 0) or 0),
            },
        )

        context.check_cancelled()
        context.account_state(
            account.id,
            status="running",
            stage="automation",
            progress=0.25,
            message="Закрываем квесты",
        )

        task_count = 0
        try:
            tasks = fetch_tasks(proxy=proxy, timeout_seconds=timeout_seconds)
            task_count = tasks.task_count
        except SafeRequestError:
            _finish(
                context,
                account,
                status="failed",
                stage="failed",
                message="Не удалось получить список квестов",
                result_status="failed",
                data={"outcome": "failed", "followed_x": False, "task_count": 0},
            )
            gate.mark(account.id, False)
            return "failed"
        except ApiRejected as err:
            _finish(
                context,
                account,
                status="failed",
                stage="failed",
                message=_reject_message(err.code),
                result_status="failed",
                data={"outcome": "failed", "followed_x": False, "task_count": 0},
            )
            gate.mark(account.id, False)
            return "failed"

        context.log(
            "Квесты закрыты без внешних подписок",
            account_id=account.id,
            data={"task_count": task_count, "followed_x": True},
        )
        context.check_cancelled()
        context.account_state(
            account.id,
            status="running",
            stage="submitting",
            progress=0.55,
            message="Отправляем кошелёк в waitlist",
        )

        write_sent = True
        try:
            result = submit_wallet(
                wallet=wallet,
                proxy=proxy,
                timeout_seconds=timeout_seconds,
                followed_x=True,
            )
        except SafeRequestError:
            write_sent = False
            _finish(
                context,
                account,
                status="failed",
                stage="failed",
                message="Не удалось отправить заявку",
                result_status="failed",
                data={"outcome": "failed", "followed_x": True, "task_count": task_count},
            )
            gate.mark(account.id, False)
            return "failed"
        except ApiRejected as err:
            write_sent = False
            _finish(
                context,
                account,
                status="failed",
                stage="failed",
                message=_reject_message(err.code),
                result_status="failed",
                data={"outcome": "failed", "followed_x": True, "task_count": task_count},
            )
            gate.mark(account.id, False)
            return "failed"
        write_sent = False

        already = bool(result.already_existed)
        outcome = "already_on_waitlist" if already else "registered"
        message = "Уже в waitlist" if already else "Кошелёк записан в waitlist"
        context.log(message, account_id=account.id, data={"outcome": outcome})
        context.account_state(
            account.id,
            status="running",
            stage="confirming",
            progress=0.90,
            message=message,
        )
        _finish(
            context,
            account,
            status="succeeded",
            stage="completed",
            message=message,
            result_status="succeeded",
            data={
                "outcome": outcome,
                "followed_x": True,
                "task_count": task_count,
            },
            progress=1.0,
        )
        gate.mark(account.id, True)
        return "succeeded"

    except CancelledError:
        context.account_state(
            account.id,
            status="cancelled",
            stage="cancelled",
            message=(
                "Остановка во время отправки — перед повтором проверьте waitlist"
                if write_sent
                else "Остановлено до отправки"
            ),
        )
        gate.mark(account.id, False)
        return "cancelled"
    except Exception:
        if write_sent:
            _finish(
                context,
                account,
                status="failed",
                stage="failed",
                message="Сбой после отправки — перед повтором проверьте waitlist",
                result_status="failed",
                data={"outcome": "failed", "followed_x": True, "task_count": 0},
            )
            gate.mark(account.id, False)
            return "failed"
        _finish(
            context,
            account,
            status="failed",
            stage="failed",
            message="Не удалось отправить заявку",
            result_status="failed",
            data={"outcome": "failed", "followed_x": False, "task_count": 0},
        )
        gate.mark(account.id, False)
        return "failed"


def _run_mint(context: HubContext) -> dict[str, Any]:
    timeout_seconds = _int_option(context.options, "timeout_seconds", 30, 5, 120)
    poll_seconds = _int_option(context.options, "poll_interval_seconds", 3, 2, 60)
    watch_minutes = _int_option(context.options, "watch_minutes", 720, 5, 10080)
    collection_slug = _str_option(context.options, "collection_slug", "")
    try:
        max_mint_wei = parse_eth_wei(
            _str_option(context.options, "max_mint_eth", "0"),
            allow_zero=True,
        )
    except ValueError:
        max_mint_wei = -1

    counters = {
        "total": len(context.accounts),
        "succeeded": 0,
        "failed": 0,
        "blocked": 0,
        "cancelled": 0,
    }
    ready: list[HubAccount] = []

    context.log(
        "Старт ожидания WL-минта BLACK",
        data={
            "accounts": len(context.accounts),
            "watch_minutes": watch_minutes,
            "poll_interval_seconds": poll_seconds,
            "max_mint_wei": max_mint_wei,
            "collection_slug": collection_slug,
        },
    )
    slugs = slug_search_list(collection_slug)
    if not slugs or max_mint_wei < 0:
        reason = "no_slug" if not slugs else "invalid_price"
        message = (
            "Укажи slug коллекции с OpenSea"
            if reason == "no_slug"
            else "Некорректный потолок цены минта"
        )
        for account in context.accounts:
            _finish_mint(
                context,
                account,
                status="blocked",
                stage="preflight",
                message=message,
                result_status="blocked",
                data=_empty_mint(reason, "preflight"),
            )
        return {
            "total": len(context.accounts),
            "succeeded": 0,
            "failed": 0,
            "blocked": len(context.accounts),
            "cancelled": 0,
        }

    for account in context.accounts:
        context.check_cancelled()
        context.account_state(
            account.id,
            status="running",
            stage="preflight",
            progress=0.05,
            message="Проверяем кошелёк и proxy",
        )
        try:
            normalize_wallet(account.evm_address)
            proxy = account.secret("proxy")
            proxy_to_url(proxy)
            account.secret("evm_private_key")
        except (KeyError, ValueError):
            _finish_mint(
                context,
                account,
                status="blocked",
                stage="preflight",
                message="Нет приватника или proxy",
                result_status="blocked",
                data=_empty_mint("blocked", "preflight"),
            )
            counters["blocked"] += 1
            continue
        ready.append(account)

    if not ready:
        return counters

    def _watching(*, extra: str = "") -> None:
        shown = slugs[0] if slugs else "коллекцию"
        if max_mint_wei == 0:
            message = f"Ждём бесплатный WL на {shown}. Public не трогаем"
        else:
            message = f"Ждём WL на {shown} не дороже {context.options.get('max_mint_eth', '0')} ETH"
        if extra:
            message = extra
        for account in ready:
            context.account_state(
                account.id,
                status="running",
                stage="Наблюдает за минтом",
                progress=0.18,
                message=message,
            )

    lead = ready[0]
    deadline_s = watch_minutes * 60
    deadline = time.monotonic() + deadline_s
    done_slugs: set[str] = set()
    best: dict[str, str] = {}
    _watching()
    try:
        while True:
            context.check_cancelled()
            targets = [
                item
                for item in collect_mint_targets(
                    proxy=lead.secret("proxy"),
                    timeout_seconds=timeout_seconds,
                    max_mint_wei=max_mint_wei,
                    slugs=slugs,
                )
                if item["slug"] not in done_slugs
            ]
            if targets:
                for target in targets:
                    slug = str(target["slug"])
                    _watching(extra=f"Минтим {slug}. Public не трогаем")
                    outcomes = context.map_accounts(
                        lambda account, target=target: _mint_one(
                            context,
                            account,
                            slug=str(target["slug"]),
                            contract=str(target["contract"]),
                            timeout_seconds=timeout_seconds,
                            poll_seconds=poll_seconds,
                            remain_s=max(30.0, deadline - time.monotonic()),
                            max_mint_wei=max_mint_wei,
                        ),
                        accounts=tuple(ready),
                    )
                    for account, status in zip(ready, outcomes, strict=True):
                        if status == "waiting":
                            continue
                        if best.get(account.id) != "succeeded":
                            best[account.id] = status
                    if any(status == "succeeded" for status in outcomes):
                        done_slugs.add(slug)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            if not targets:
                note = ""
                try:
                    note = active_stage_watch_message(
                        find_drop(
                            proxy=lead.secret("proxy"),
                            timeout_seconds=timeout_seconds,
                            slugs=slugs,
                        )
                    )
                except DropRejected:
                    note = ""
                _watching(extra=note)
                _interruptible_sleep(context, min(float(poll_seconds), remaining))
    except CancelledError:
        for account in ready:
            if account.id in best:
                continue
            context.account_state(
                account.id,
                status="cancelled",
                stage="cancelled",
                message="Ожидание минта остановлено",
            )
            counters["cancelled"] += 1
        for status in best.values():
            counters[status] = counters.get(status, 0) + 1
        return counters

    for account in ready:
        status = best.get(account.id)
        if status:
            counters[status] = counters.get(status, 0) + 1
            continue
        _finish_mint(
            context,
            account,
            status="failed",
            stage="failed",
            message="Подходящий WL по цене не открылся",
            result_status="failed",
            data=_empty_mint("timeout", "wait"),
        )
        counters["failed"] += 1
    return counters


def _mint_one(
    context: HubContext,
    account: HubAccount,
    *,
    slug: str,
    contract: str,
    timeout_seconds: int,
    poll_seconds: int,
    remain_s: float,
    max_mint_wei: int = 0,
) -> str:
    context.check_cancelled()
    wallet = normalize_wallet(account.evm_address)
    proxy = account.secret("proxy")
    context.account_state(
        account.id,
        status="running",
        stage="Собирает минт",
        progress=0.40,
        message="Берём calldata WL-минта. Сайт OpenSea не открываем",
    )
    try:
        if not slug:
            _finish_mint(
                context,
                account,
                status="failed",
                stage="failed",
                message="Коллекция ещё без slug — минтить нечего",
                result_status="failed",
                data=_empty_mint("no_slug", "allowlist"),
            )
            return "failed"
        try:
            prepared = build_mint_tx(
                slug=slug,
                wallet=wallet,
                proxy=proxy,
                timeout_seconds=timeout_seconds,
            )
            assert_safe_mint_tx(prepared, contract=contract)
            if tx_value_wei(prepared) > max_mint_wei:
                raise DropRejected("mint_too_expensive")
        except DropRejected as err:
            code = str(err)
            if code in {"not_eligible", "drop_inactive"}:
                context.account_state(
                    account.id,
                    status="running",
                    stage="Наблюдает за минтом",
                    progress=0.18,
                    message="Эта стадия не для нас. Ждём свой WL",
                )
                return "waiting"
            _finish_mint(
                context,
                account,
                status="failed",
                stage="failed",
                message=_reject_message(code),
                result_status="failed",
                data=_empty_mint(code, "allowlist"),
            )
            return "failed"

        context.check_cancelled()
        context.account_state(
            account.id,
            status="running",
            stage="Минтит ончейн",
            progress=0.70,
            message="Подписываем и шлём минт в сеть",
        )
        tx_hash = send_prepared_tx(
            private_key=account.secret("evm_private_key"),
            to=prepared["to"],
            data=prepared["data"],
            value=prepared["value"],
            proxy=proxy,
            timeout_seconds=timeout_seconds,
        )
        receipt = wait_receipt(
            tx_hash=tx_hash,
            proxy=proxy,
            timeout_seconds=timeout_seconds,
        )
        if str(receipt.get("status") or "").lower() in {"0x0", "0"}:
            _finish_mint(
                context,
                account,
                status="failed",
                stage="failed",
                message="Минт ревертнулся в сети",
                result_status="failed",
                data={**_empty_mint("reverted", "mint"), "tx_hash": tx_hash},
            )
            return "failed"
        token_id = token_id_from_receipt(receipt)
        _finish_mint(
            context,
            account,
            status="succeeded",
            stage="completed",
            message="Сминтили ончейн",
            result_status="succeeded",
            data={
                "outcome": "minted",
                "stage": "mint",
                "minted": True,
                "token_id": token_id,
                "tx_hash": tx_hash,
            },
            progress=1.0,
        )
        return "succeeded"
    except RpcError:
        _finish_mint(
            context,
            account,
            status="failed",
            stage="failed",
            message="Сеть не приняла транзакцию",
            result_status="failed",
            data=_empty_mint("rpc_error", "mint"),
        )
        return "failed"
    except CancelledError:
        context.account_state(
            account.id,
            status="cancelled",
            stage="cancelled",
            message="Минт остановлен. Проверьте explorer перед повтором",
        )
        return "cancelled"
    except Exception:
        _finish_mint(
            context,
            account,
            status="failed",
            stage="failed",
            message="Минт не выполнен. Перед повтором проверьте explorer",
            result_status="failed",
            data=_empty_mint("failed", "failed"),
        )
        return "failed"


def _empty_mint(outcome: str, stage: str) -> dict[str, Any]:
    return {
        "outcome": outcome,
        "stage": stage,
        "minted": False,
        "token_id": "",
        "tx_hash": "",
    }


def _finish_mint(
    context: HubContext,
    account: HubAccount,
    *,
    status: str,
    stage: str,
    message: str,
    result_status: str,
    data: dict[str, Any],
    progress: float | None = None,
) -> None:
    _finish(
        context,
        account,
        status=status,
        stage=stage,
        message=message,
        result_status=result_status,
        data=data,
        progress=progress,
        keys=_MINT_KEYS,
        kind=MINT_KIND,
    )


class _ParentError(Exception):
    def __init__(self, code: str, user_message: str) -> None:
        self.code = code
        self.user_message = user_message
        super().__init__(code)


def _parent_block_reason(
    context: HubContext,
    child: HubAccount,
    gate: _RunGate,
    selected_ids: set[str],
) -> str | None:
    """Block a child if its selected parent failed in this same run."""
    try:
        parent = _strict_parent(context, child)
    except _ParentError as err:
        return err.user_message
    if parent is None:
        return None
    if parent.id not in selected_ids:
        return None
    if gate.succeeded(parent.id):
        return None
    if gate.failed(parent.id):
        return "Родитель в цепи не записался — ребёнка не трогаем"
    return "Родитель в цепи ещё не готов — выберите уровни по порядку"


def _strict_parent(context: HubContext, child: HubAccount) -> HubAccount | None:
    referrals = getattr(context, "referrals", None)
    if referrals is not None:
        parent_for = getattr(referrals, "parent_for", None)
        if callable(parent_for):
            try:
                return parent_for(child.id)
            except KeyError:
                pass

    rid = getattr(child, "referrer_account_id", None)
    if not rid:
        return None
    found = _find_account_by_id(context, str(rid))
    if found is not None:
        return found
    raise _ParentError(
        "parent_unavailable",
        "Родитель есть в цепи Hub, но недоступен запуску — выберите parent вместе с детьми",
    )


def _find_account_by_id(context: HubContext, account_id: str) -> HubAccount | None:
    for account in context.accounts:
        if account.id == account_id:
            return account
    referrals = getattr(context, "referrals", None)
    parents = getattr(referrals, "parents", None) if referrals is not None else None
    if parents:
        for account in parents:
            if getattr(account, "id", None) == account_id:
                return account
    return None


def _has_parent_in_topology(context: HubContext, child: HubAccount) -> bool:
    try:
        return _strict_parent(context, child) is not None
    except _ParentError:
        return True


def _referral_levels(context: HubContext) -> tuple[tuple[HubAccount, ...], ...]:
    levels = getattr(context, "referral_levels", None)
    if levels is not None:
        try:
            materialised = tuple(tuple(level) for level in levels)
            if materialised:
                return materialised
        except Exception:
            pass
    return (tuple(context.accounts),)


def _reject_message(code: str) -> str:
    mapping = {
        "already_registered": "Кошелёк уже в waitlist",
        "rate_limited": "Слишком много заявок с этого proxy — подождите и уменьшите потоки",
        "bad_request": "Сервис отклонил заявку",
        "forbidden": "Сервис запретил заявку",
        "server_error": "Сервис временно недоступен",
        "invalid_wallet": "Адрес кошелька не принят",
        "follow_required": "Сервис требует закрытый квест follow",
        "missing_tasks": "Список квестов не пришёл",
        "empty_tasks": "Список квестов пуст",
        "api_unhealthy": "API BLACK недоступен",
        "unexpected_http_status": "Сервис вернул неожиданный ответ",
        "timeout": "Истёк таймаут",
        "proxy_error": "Proxy не отвечает",
        "request_failed": "Сеть не ответила",
        "public_stage": "Открыт public. WL-минт не отправляем",
        "stage_ended": "Окно минта уже закрыто",
        "hunt_timeout": "Окно WL не открылось до конца ожидания",
        "api_key": "OpenSea не выдала ключ API",
        "drop_request": "Не удалось прочитать drop на OpenSea",
        "mint_request": "OpenSea не собрала транзакцию минта",
        "drop_inactive": "Drop ещё не активен",
        "not_eligible": "Кошелёк не в allowlist этой стадии",
        "bad_target": "OpenSea вернула чужой контракт — не шлём",
        "bad_calldata": "OpenSea вернула пустой calldata",
        "public_calldata": "Это public-минт. Не отправляем",
        "wrong_chain": "Это не Robinhood Chain",
        "no_slug": "Нет slug коллекции",
        "reverted": "Минт ревертнулся в сети",
        "rpc_error": "RPC не принял транзакцию",
        "mint_too_expensive": "Цена WL выше потолка",
        "invalid_price": "Некорректный потолок цены минта",
    }
    return mapping.get(code, "Заявка не принята")


def _finish(
    context: HubContext,
    account: HubAccount,
    *,
    status: str,
    stage: str,
    message: str,
    result_status: str,
    data: dict[str, Any],
    progress: float | None = None,
    keys: frozenset[str] = _REGISTER_KEYS,
    kind: str = PRIMARY_KIND,
) -> None:
    safe_data = {k: data[k] for k in keys if k in data}
    context.result(
        f"{account.label}: {message}",
        kind=kind,
        status=result_status,
        account_id=account.id,
        data=safe_data,
    )
    kwargs: dict[str, Any] = {
        "status": status,
        "stage": stage,
        "message": message,
    }
    if progress is not None:
        kwargs["progress"] = progress
    context.account_state(account.id, **kwargs)


def _int_option(
    options: dict[str, Any],
    name: str,
    default: int,
    low: int,
    high: int,
) -> int:
    value = options.get(name, default)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"invalid_{name}")
    if not low <= value <= high:
        raise ValueError(f"invalid_{name}")
    return value



def _str_option(options: dict[str, Any], name: str, default: str) -> str:
    value = options.get(name, default)
    if not isinstance(value, str):
        raise ValueError(f"invalid_{name}")
    value = value.strip()
    if not value:
        raise ValueError(f"invalid_{name}")
    return value


def _ms_range(
    options: dict[str, Any],
    lo_name: str,
    hi_name: str,
    *,
    default_lo: int,
    default_hi: int,
    high: int,
) -> tuple[int, int]:
    lo = _int_option(options, lo_name, default_lo, 0, high)
    hi = _int_option(options, hi_name, default_hi, 0, high)
    if hi < lo:
        lo, hi = hi, lo
    return lo, hi


def _interruptible_sleep(context: HubContext, seconds: float) -> None:
    if seconds <= 0:
        return
    end = time.monotonic() + seconds
    while True:
        context.check_cancelled()
        remaining = end - time.monotonic()
        if remaining <= 0:
            return
        time.sleep(min(0.2, remaining))
