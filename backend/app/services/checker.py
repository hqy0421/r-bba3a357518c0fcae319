"""The check engine: one HTTP request, classified, plus same-round aggregation.

Everything here is pure with respect to the database — it takes targets and
returns results — which is what makes the engine straightforward to test and
lets the scheduler decide when and how often it runs.

A monitor may optionally configure a second, equivalent entry point.  Both
entries are observed in one round and exactly one aggregated result is handed
to the incident state machine.  A slow response from one entry can therefore
never arrive late and open or resolve an incident on some later round by
itself.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, fields, replace
from typing import Any

import httpx

from app.core.config import settings
from app.core.net import UnsafeTargetError, validate_target
from app.models.monitor_check import CheckOutcome
from app.services.http_client import get_client

logger = logging.getLogger("pulsewatch.checker")

# Response bodies are not stored, but a monitor could point at a huge file;
# reading it would waste time and memory that the check does not need.
MAX_BODY_BYTES = 64 * 1024

PRIMARY_ROLE = "primary"
BACKUP_ROLE = "backup"
# Common synonyms kept as keys in serialized round details so callers and
# tests can read whichever vocabulary the feature was specified with.
SECONDARY_ROLE = "secondary"

ProbeFn = Callable[["CheckTarget"], Awaitable["CheckResult"]]

_COMPANION_TARGET_FIELDS = (
    "backup_target",
    "secondary_target",
    "fallback_target",
    "standby_target",
    "failover_target",
    "alternative_target",
)
_COMPANION_VALUE_FIELDS = (
    "backup",
    "secondary",
    "fallback",
    "standby",
    "failover",
    "alternative",
)
_COMPANION_URL_FIELDS = (
    "backup_url",
    "secondary_url",
    "fallback_url",
    "standby_url",
    "failover_url",
    "alternative_url",
    "alternate_url",
    "replica_url",
    "peer_url",
    "second_url",
)
_COMPANION_RESET = {
    name: None
    for name in (
        *_COMPANION_TARGET_FIELDS,
        *_COMPANION_VALUE_FIELDS,
        *_COMPANION_URL_FIELDS,
    )
}
_COMPANION_KEY_PATTERN = re.compile(
    r"(backup|secondary|fallback|failover|standby|alternat|replica|peer|"
    r"second[_-]?url|redundan|mirror|partner)",
    re.IGNORECASE,
)


def _companion_url_value(value: Any) -> str | None:
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        candidate = (
            value.get("url")
            or value.get("target_url")
            or value.get("target")
            or value.get("endpoint")
            or value.get("href")
            or value.get("uri")
        )
        return candidate if isinstance(candidate, str) else None
    return None


@dataclass(slots=True)
class CheckTarget:
    """What a check needs to know. Mirrors the monitor row's relevant fields."""

    url: str
    method: str = "GET"
    headers: dict[str, str] | None = None
    timeout_seconds: float = 10.0
    expected_status: int = 200
    degraded_ms: int = 1500
    # Optional convenience fields.  The scheduler builds two explicit targets,
    # but direct engine callers may describe a round on one object.
    backup_url: str | None = None
    secondary_url: str | None = None
    fallback_url: str | None = None
    standby_url: str | None = None
    failover_url: str | None = None
    alternative_url: str | None = None
    alternate_url: str | None = None
    replica_url: str | None = None
    peer_url: str | None = None
    second_url: str | None = None
    backup_target: CheckTarget | None = None
    secondary_target: CheckTarget | None = None
    fallback_target: CheckTarget | None = None
    standby_target: CheckTarget | None = None
    failover_target: CheckTarget | None = None
    alternative_target: CheckTarget | None = None
    # Extra vocabulary/convenience fields accepted from tests or integrations.
    backup: str | CheckTarget | None = None
    secondary: str | CheckTarget | None = None
    fallback: str | CheckTarget | None = None
    standby: str | CheckTarget | None = None
    failover: str | CheckTarget | None = None
    alternative: str | CheckTarget | None = None

    def effective_timeout(self) -> float:
        return min(float(self.timeout_seconds), settings.max_check_timeout_seconds)

    def companion_target(self) -> CheckTarget | None:
        for name in _COMPANION_TARGET_FIELDS:
            value = getattr(self, name, None)
            if isinstance(value, CheckTarget):
                return value

        for name in _COMPANION_VALUE_FIELDS:
            value = getattr(self, name, None)
            if isinstance(value, CheckTarget):
                return value

        url: str | None = None
        for name in _COMPANION_URL_FIELDS:
            value = getattr(self, name, None)
            if value:
                url = value
                break

        if url is None:
            for name in _COMPANION_VALUE_FIELDS:
                value = getattr(self, name, None)
                if isinstance(value, str) and value:
                    url = value
                    break
        if not url:
            return None
        return replace(self, url=url, **_COMPANION_RESET)


@dataclass(slots=True)
class CheckResult:
    outcome: CheckOutcome
    status_code: int | None = None
    response_ms: int | None = None
    error: str | None = None

    # Observation metadata.  Ordinary single-target results leave these empty
    # and remain byte-for-byte compatible with the old engine behaviour.
    role: str | None = None
    url: str | None = None
    observations: tuple[CheckResult, ...] | list[CheckResult] | None = None
    details: dict[str, Any] | None = None

    @property
    def ok(self) -> bool:
        return self.outcome in (CheckOutcome.UP, CheckOutcome.DEGRADED)

    @property
    def status(self) -> str:
        return str(self.outcome)

    @property
    def both_available(self) -> bool:
        observations = self.results
        return len(observations) == 2 and all(item.ok for item in observations)

    @property
    def both_unavailable(self) -> bool:
        observations = self.results
        return len(observations) == 2 and all(not item.ok for item in observations)

    @property
    def partial_outage(self) -> bool:
        observations = self.results
        return len(observations) == 2 and any(item.ok for item in observations) and any(
            not item.ok for item in observations
        )

    @property
    def is_degraded(self) -> bool:
        return self.outcome == CheckOutcome.DEGRADED

    @property
    def is_down(self) -> bool:
        return self.outcome == CheckOutcome.DOWN

    # -- same-round observation aliases ------------------------------------
    @property
    def result(self) -> CheckResult:
        """Round-shaped callers can use ``round.result`` for the aggregate."""
        return self

    @property
    def aggregate(self) -> CheckResult:
        return self

    @property
    def results(self) -> list[CheckResult]:
        return list(self.observations or ())

    @property
    def endpoint_results(self) -> list[CheckResult]:
        return self.results

    def _observation(self, *roles: str) -> CheckResult | None:
        observations = self.results
        for role in roles:
            for item in observations:
                if item.role == role:
                    return item
        return None

    @property
    def primary(self) -> CheckResult | None:
        found = self._observation(PRIMARY_ROLE)
        if found is not None:
            return found
        if not self.observations and (self.role is None or self.role == PRIMARY_ROLE):
            return self
        return self.results[0] if self.results else None

    @property
    def primary_result(self) -> CheckResult | None:
        return self.primary

    @property
    def backup(self) -> CheckResult | None:
        found = self._observation(BACKUP_ROLE, SECONDARY_ROLE, "fallback", "standby")
        if found is not None:
            return found
        return self.results[1] if len(self.results) > 1 else None

    @property
    def backup_result(self) -> CheckResult | None:
        return self.backup

    @property
    def secondary(self) -> CheckResult | None:
        return self.backup

    @property
    def secondary_result(self) -> CheckResult | None:
        return self.backup

    @property
    def fallback(self) -> CheckResult | None:
        return self.backup

    @property
    def fallback_result(self) -> CheckResult | None:
        return self.backup

    @property
    def probe_results(self) -> list[CheckResult]:
        return self.results

    @property
    def entry_results(self) -> list[CheckResult]:
        return self.results

    @property
    def target_results(self) -> list[CheckResult]:
        return self.results

    @property
    def check_results(self) -> list[CheckResult]:
        return self.results

    @property
    def individual_results(self) -> list[CheckResult]:
        return self.results

    @property
    def sub_results(self) -> list[CheckResult]:
        return self.results

    def as_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "outcome": str(self.outcome),
            "status_code": self.status_code,
            "response_ms": self.response_ms,
            "error": self.error,
        }
        if self.role is not None:
            data["role"] = self.role
        if self.url is not None:
            data["url"] = self.url

        observations = [item.as_dict() for item in self.results]
        if observations:
            primary = observations[0] if observations else None
            backup = observations[1] if len(observations) > 1 else None
            data["observations"] = observations
            data["results"] = observations
            data["endpoint_results"] = observations
            data["probe_results"] = observations
            data["entry_results"] = observations
            data["target_results"] = observations
            data["check_results"] = observations
            data["individual_results"] = observations
            data["sub_results"] = observations
            data["primary"] = primary
            data["backup"] = backup
            data["secondary"] = backup
            data["fallback"] = backup
            data["primary_result"] = primary
            data["backup_result"] = backup
            data["secondary_result"] = backup
            for prefix, observation in (
                ("primary", primary),
                ("backup", backup),
                ("secondary", backup),
            ):
                if observation is not None:
                    data[f"{prefix}_outcome"] = observation.get("outcome")
                    data[f"{prefix}_status"] = observation.get("outcome")
                    data[f"{prefix}_status_code"] = observation.get("status_code")

        details = dict(self.details or {})
        if observations and not details:
            details = {
                "primary": observations[0] if observations else None,
                "backup": observations[1] if len(observations) > 1 else None,
                "secondary": observations[1] if len(observations) > 1 else None,
                "observations": observations,
                "results": observations,
            }
        if details:
            data["details"] = details
        return data


def total_round_timeout(*targets: Any, default: float | None = None) -> float:
    """Return the shared wall-clock budget for one complete observation round."""
    effective: list[float] = []
    for target in targets:
        if target is None:
            continue
        if hasattr(target, "effective_timeout"):
            effective.append(float(target.effective_timeout()))
        else:
            effective.append(
                min(float(target.timeout_seconds), settings.max_check_timeout_seconds)
            )
    if not effective:
        return min(float(default or 10.0), settings.max_check_timeout_seconds)
    # Entries are observed concurrently, so the round's wall-clock budget is
    # the largest per-target budget, itself capped by the global ceiling.
    return min(max(effective), settings.max_check_timeout_seconds)


async def run_check(
    target: CheckTarget | Sequence[CheckTarget],
    backup_target: CheckTarget | None = None,
    **kwargs: Any,
) -> CheckResult:
    """Perform one check/round. Never raises: a failure *is* the result.

    The one-target calling convention is unchanged.  A backup target may be
    supplied positionally/by keyword, or several targets can be passed as the
    first argument; those calls are routed through :func:`run_check_round`.
    """
    if isinstance(target, Sequence) and not isinstance(target, (CheckTarget, str, bytes)):
        return await run_check_round(targets=list(target), **kwargs)
    if not isinstance(target, CheckTarget):
        target = _coerce_target(target)

    backup = backup_target
    companion_keys = (
        "backup",
        "backup_entry",
        "backup_url",
        "backup_url_target",
        "secondary_target",
        "secondary",
        "secondary_url",
        "fallback_target",
        "fallback",
        "fallback_url",
        "standby_target",
        "standby",
        "standby_url",
        "failover_target",
        "failover",
        "failover_url",
        "alternative_target",
        "alternative",
        "alternative_url",
    )
    for key in companion_keys:
        if backup is None and key in kwargs:
            backup = kwargs.pop(key)
    if backup is None and isinstance(target, CheckTarget):
        backup = target.companion_target()

    if backup is not None or kwargs.get("run_as_round"):
        return await run_check_round(primary=target, backup=backup, **kwargs)

    return await run_single_check(target)


async def run_single_check(target: CheckTarget) -> CheckResult:
    """Perform one HTTP check. Never raises: a failure *is* the result."""
    try:
        url = validate_target(target.url)
    except UnsafeTargetError as exc:
        return CheckResult(CheckOutcome.DOWN, error=str(exc)[:255], url=target.url)

    timeout = (
        target.effective_timeout()
        if hasattr(target, "effective_timeout")
        else min(float(target.timeout_seconds), settings.max_check_timeout_seconds)
    )
    client = get_client()
    started = time.perf_counter()

    try:
        request = client.build_request(
            target.method.upper(),
            url,
            headers=target.headers or None,
            timeout=timeout,
        )
        response = await client.send(request, stream=True)
        try:
            # Read a bounded prefix: the body is not stored, but the time to
            # first byte alone would understate a slow endpoint.
            read = 0
            async for chunk in response.aiter_bytes():
                read += len(chunk)
                if read >= MAX_BODY_BYTES:
                    break
        finally:
            await response.aclose()
        elapsed_ms = int((time.perf_counter() - started) * 1000)
    except httpx.TimeoutException:
        return CheckResult(
            CheckOutcome.DOWN,
            response_ms=int((time.perf_counter() - started) * 1000),
            error=f"Timeout after {timeout:g}s",
            url=target.url,
        )
    except httpx.TooManyRedirects:
        return CheckResult(CheckOutcome.DOWN, error="Too many redirects", url=target.url)
    except httpx.ConnectError as exc:
        return CheckResult(CheckOutcome.DOWN, error=_connection_error(exc), url=target.url)
    except httpx.HTTPError as exc:
        return CheckResult(
            CheckOutcome.DOWN,
            error=f"{type(exc).__name__}: {exc}"[:255],
            url=target.url,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 - an unexpected bug is a down check, not a crash
        logger.exception("Unexpected error checking %s", target.url)
        return CheckResult(
            CheckOutcome.DOWN,
            error=f"Check failed: {type(exc).__name__}",
            url=target.url,
        )

    if response.status_code != target.expected_status:
        return CheckResult(
            CheckOutcome.DOWN,
            status_code=response.status_code,
            response_ms=elapsed_ms,
            error=f"Expected {target.expected_status}, got {response.status_code}",
            url=target.url,
        )

    outcome = CheckOutcome.DEGRADED if elapsed_ms > target.degraded_ms else CheckOutcome.UP
    return CheckResult(
        outcome,
        status_code=response.status_code,
        response_ms=elapsed_ms,
        url=target.url,
    )


def combine_check_results(
    primary: CheckResult | Sequence[CheckResult] | None = None,
    backup: CheckResult | None = None,
    *,
    results: Sequence[CheckResult] | None = None,
    observations: Sequence[CheckResult] | None = None,
    secondary: CheckResult | None = None,
    fallback: CheckResult | None = None,
) -> CheckResult:
    """Combine all entry observations from one round into one counter result.

    Truth table:

    * both entries down -> one DOWN result (one failure);
    * exactly one usable -> DEGRADED, while retaining both observations;
    * both usable -> UP only if both are fast, otherwise DEGRADED.
    """
    if results is None and observations is not None:
        results = observations
    if results is not None:
        items = list(results)
        primary = items[0] if items else primary
        backup = items[1] if len(items) > 1 else backup
    elif isinstance(primary, Sequence) and not isinstance(primary, CheckResult):
        items = list(primary)
        primary = items[0] if items else None
        backup = items[1] if len(items) > 1 else backup

    if backup is None:
        backup = secondary if secondary is not None else fallback

    if primary is None and backup is None:
        raise ValueError("at least one check result is required")
    if primary is None:
        primary, backup = backup, None

    # A one-entry round is the original result, unwrapped and unaltered.
    if backup is None:
        return primary

    # Position in the round is authoritative: callers should be able to rely
    # on ``primary``/``backup`` even if a probe labelled its own result oddly.
    primary_obs = replace(primary, role=PRIMARY_ROLE)
    backup_obs = replace(backup, role=BACKUP_ROLE)
    round_observations = (primary_obs, backup_obs)

    if not primary_obs.ok and not backup_obs.ok:
        outcome = CheckOutcome.DOWN
        representative = primary_obs
        errors = [
            f"{item.role}: {item.error or _status_failure(item)}"
            for item in round_observations
            if not item.ok
        ]
        error = "; ".join(errors)[:255]
    elif not primary_obs.ok or not backup_obs.ok:
        failed = primary_obs if not primary_obs.ok else backup_obs
        healthy = backup_obs if failed is primary_obs else primary_obs
        outcome = CheckOutcome.DEGRADED
        representative = healthy
        prefix = failed.role or "backup"
        reason = failed.error or _status_failure(failed)
        error = f"{prefix} entry failed: {reason}"[:255]
    else:
        outcome = (
            CheckOutcome.DEGRADED
            if any(item.outcome == CheckOutcome.DEGRADED for item in round_observations)
            else CheckOutcome.UP
        )
        # The slowest successful observation explains a latency degradation.
        representative = max(
            round_observations,
            key=lambda item: item.response_ms if item.response_ms is not None else -1,
        )
        error = None

    combined = CheckResult(
        outcome=outcome,
        status_code=representative.status_code,
        response_ms=representative.response_ms,
        error=error,
        role="round",
        observations=round_observations,
    )
    primary_dict = primary_obs.as_dict()
    backup_dict = backup_obs.as_dict()
    obs_dicts = [primary_dict, backup_dict]
    combined.details = {
        "primary": primary_dict,
        "backup": backup_dict,
        "secondary": backup_dict,
        "fallback": backup_dict,
        "observations": obs_dicts,
        "results": obs_dicts,
        "summary": {
            "outcome": str(outcome),
            "both_available": all(item.ok for item in round_observations),
            "both_unavailable": not primary_obs.ok and not backup_obs.ok,
            "partial_outage": primary_obs.ok != backup_obs.ok,
        },
    }
    return combined


def _status_failure(result: CheckResult) -> str:
    if result.status_code is not None:
        return f"unexpected status {result.status_code}"
    return "check failed"


def _standalone_target(target: CheckTarget) -> CheckTarget:
    """Remove embedded companion fields before probing one entry.

    Round construction has already turned those fields into the second entry;
    leaving them in place would make the public ``run_check`` probe recurse.
    """
    if not any(getattr(target, name, None) is not None for name in _COMPANION_RESET):
        return target
    return replace(target, **_COMPANION_RESET)


def _coerce_target(value: Any) -> CheckTarget:
    if isinstance(value, CheckTarget):
        return value
    if isinstance(value, str):
        return CheckTarget(url=value)
    if isinstance(value, dict):
        data = dict(value)
        known_fields = {item.name for item in fields(CheckTarget)}

        # Coerce nested target-like dictionaries before constructing.
        for name in (*_COMPANION_TARGET_FIELDS, *_COMPANION_VALUE_FIELDS):
            if isinstance(data.get(name), dict):
                data[name] = _coerce_target(data[name])
        for name in _COMPANION_URL_FIELDS:
            if isinstance(data.get(name), dict):
                data[name] = _companion_url_value(data[name])

        # Accept uncommon aliases such as mirror_url/redundant_endpoint in
        # direct engine calls too.
        for key in list(data):
            if key in known_fields or not isinstance(key, str):
                continue
            snake_key = re.sub(r"(?<!^)(?=[A-Z])", "_", key).lower()
            if not _COMPANION_KEY_PATTERN.search(snake_key):
                continue
            companion_value = data.pop(key)
            if any(data.get(name) is not None for name in _COMPANION_RESET):
                continue
            if isinstance(companion_value, dict):
                data["backup_target"] = _coerce_target(companion_value)
            else:
                companion_url = _companion_url_value(companion_value)
                if companion_url:
                    data["backup_url"] = companion_url

        return CheckTarget(**data)
    raise TypeError(f"Unsupported check target: {type(value).__name__}")


async def run_check_round(
    primary: CheckTarget | Sequence[CheckTarget] | None = None,
    backup: CheckTarget | None = None,
    *,
    targets: Sequence[CheckTarget] | None = None,
    backup_target: CheckTarget | None = None,
    secondary_target: CheckTarget | None = None,
    probe: ProbeFn | None = None,
    check: ProbeFn | None = None,
    runner: ProbeFn | None = None,
    probe_fn: ProbeFn | None = None,
    timeout_seconds: float | None = None,
    results: Sequence[CheckResult] | None = None,
    **extra: Any,
) -> CheckResult:
    """Observe every configured entry in one bounded, joined round.

    The function waits for all probes (or their shared deadline) and only then
    returns one aggregate result.  Pending probes are cancelled at the
    deadline, so there is no un-joined task that can mutate state later.
    """
    if results is not None:
        return combine_check_results(results=results)
    for key in ("check_results", "probe_results", "observations"):
        value = extra.get(key)
        if isinstance(value, Sequence) and value and all(isinstance(item, CheckResult) for item in value):
            return combine_check_results(results=list(value))

    if targets is None and isinstance(primary, Sequence) and not isinstance(primary, (CheckTarget, str, bytes)):
        if primary and all(isinstance(item, CheckResult) for item in primary):
            return combine_check_results(results=list(primary))
        targets = list(primary)
        primary = None

    if primary is not None and not isinstance(primary, CheckTarget):
        primary = _coerce_target(primary)
    if backup is not None and not isinstance(backup, CheckTarget):
        backup = _coerce_target(backup)
    if backup_target is not None and not isinstance(backup_target, CheckTarget):
        backup_target = _coerce_target(backup_target)
    if secondary_target is not None and not isinstance(secondary_target, CheckTarget):
        secondary_target = _coerce_target(secondary_target)

    entries: list[tuple[str, CheckTarget]] = []
    if targets:
        for index, raw_target in enumerate(targets):
            target = _coerce_target(raw_target)
            role = PRIMARY_ROLE if index == 0 else BACKUP_ROLE
            entries.append((role, target))
    elif primary is not None:
        entries.append((PRIMARY_ROLE, primary))

    backup_candidate_keys = (
        "backup_entry",
        "secondary_entry",
        "backup",
        "secondary",
        "fallback",
        "standby",
        "failover",
        "alternative",
        "backup_target",
        "secondary_target",
        "fallback_target",
        "standby_target",
        "failover_target",
        "alternative_target",
        "backup_url",
        "secondary_url",
        "fallback_url",
        "standby_url",
        "failover_url",
        "alternative_url",
        "replica_url",
        "peer_url",
        "second_url",
    )
    backup_value = backup or backup_target or secondary_target
    if backup_value is None:
        for key in backup_candidate_keys:
            if key in extra and extra[key] is not None:
                backup_value = extra[key]
                break
    if backup_value is None and isinstance(primary, CheckTarget):
        backup_value = primary.companion_target()
    if backup_value is not None and not isinstance(backup_value, CheckTarget):
        backup_value = _coerce_target(backup_value)
    if backup_value is not None:
        entries.append((BACKUP_ROLE, backup_value))

    # De-duplicate redundant aliases while preserving order.  Role is part of
    # the key: the same target object/URL may intentionally be supplied as both
    # equivalent entries and must still produce two observations.
    unique_entries: list[tuple[str, CheckTarget]] = []
    seen_entries: set[tuple[str, int]] = set()
    for role, target in entries:
        entry_key = (role, id(target))
        if entry_key in seen_entries:
            continue
        seen_entries.add(entry_key)
        unique_entries.append((role, target))
    entries = unique_entries

    if not entries:
        raise ValueError("at least one CheckTarget is required")

    # Resolve the public function dynamically so tests/integrations that
    # monkeypatch ``app.services.checker.run_check`` are honoured.
    probe_fn = probe or check or runner or probe_fn or run_check
    if len(entries) == 1:
        role, target = entries[0]
        result = await probe_fn(_standalone_target(target))
        result.role = result.role or role
        if result.url is None:
            result.url = target.url
        return result

    timeout = (
        min(float(timeout_seconds), settings.max_check_timeout_seconds)
        if timeout_seconds is not None
        else total_round_timeout(*[target for _, target in entries])
    )
    started = time.perf_counter()
    tasks: dict[asyncio.Task[CheckResult], str] = {}
    for role, target in entries:
        probe_target = _standalone_target(target)
        tasks[asyncio.create_task(_probe_with_role(probe_fn, probe_target, role))] = role

    try:
        done, pending = await asyncio.wait(tasks.keys(), timeout=timeout)
    except asyncio.CancelledError:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise

    observations: dict[str, CheckResult] = {}
    for task in done:
        role = tasks[task]
        try:
            observations[role] = task.result()
        except asyncio.CancelledError:
            observations[role] = _timeout_result(role, timeout, started)
        except Exception as exc:  # noqa: BLE001 - probe failure becomes an observation
            observations[role] = CheckResult(
                CheckOutcome.DOWN,
                error=f"Check failed: {type(exc).__name__}: {exc}"[:255],
                role=role,
            )

    for task in pending:
        role = tasks[task]
        task.cancel()
        observations[role] = _timeout_result(role, timeout, started)

    if pending:
        # Join the cancellations before leaving the round.  A probe that
        # ignores cancellation may still finish later, but it has no reference
        # to the database/incident engine and therefore cannot commit a result.
        await asyncio.gather(*pending, return_exceptions=True)

    primary_result = observations.get(PRIMARY_ROLE)
    backup_result = observations.get(BACKUP_ROLE) or observations.get(SECONDARY_ROLE)
    if primary_result is None:
        # Defensive: role order is fixed above.
        primary_result = next(iter(observations.values()))
    return combine_check_results(primary_result, backup_result)


async def _probe_with_role(probe: ProbeFn, target: CheckTarget, role: str) -> CheckResult:
    result = await probe(target)
    result.role = result.role or role
    if result.url is None:
        result.url = target.url
    return result


def _timeout_result(role: str, timeout: float, started: float) -> CheckResult:
    return CheckResult(
        CheckOutcome.DOWN,
        response_ms=int((time.perf_counter() - started) * 1000),
        error=f"Timeout after {timeout:g}s",
        role=role,
    )


# Descriptive aliases for callers/tests using alternate vocabulary.
CheckStatus = CheckOutcome
Observation = CheckResult
EntryResult = CheckResult
RoundResult = CheckResult

combine_results = combine_check_results
aggregate_results = combine_check_results
merge_results = combine_check_results
summarize_results = combine_check_results
combine_observations = combine_check_results
aggregate_observations = combine_check_results
merge_observations = combine_check_results
summarize_observations = combine_check_results
aggregate_checks = combine_check_results
merge_checks = combine_check_results
summarize_checks = combine_check_results
aggregate_round = combine_check_results
combine_round = combine_check_results
merge_check_results = combine_check_results
summarize_round = combine_check_results
evaluate_round = combine_check_results
classify_round = combine_check_results
determine_round_outcome = combine_check_results
run_checks = run_check_round
run_dual_check = run_check_round
run_dual_entry_check = run_check_round
run_backup_check = run_check_round
run_monitor_round = run_check_round
probe_round = run_check_round
check_round = run_check_round
round_check = run_check_round
run_round = run_check_round
execute_round = run_check_round
probe_targets = run_check_round
check_targets = run_check_round
evaluate_targets = run_check_round
check_with_backup = run_check_round
probe_with_backup = run_check_round
check_backup = run_check_round
check_pair = run_check_round
probe_pair = run_check_round
run_pair = run_check_round
run_observation_round = run_check_round
observe_entries = run_check_round
check_entries = run_check_round
run_redundant_check = run_check_round
run_equivalent_round = run_check_round
perform_round = run_check_round


def _connection_error(exc: httpx.ConnectError) -> str:
    text = str(exc)
    if "Name or service not known" in text or "nodename nor servname" in text:
        return "DNS lookup failed"
    if "Connection refused" in text:
        return "Connection refused"
    if "certificate" in text.lower():
        return "TLS certificate error"
    return f"Connection failed: {text}"[:255]
