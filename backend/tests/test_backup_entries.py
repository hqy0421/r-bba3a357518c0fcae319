"""Equivalent backup entry points observed as one joined round."""

from __future__ import annotations

import asyncio

import pytest
from fastapi.testclient import TestClient

from app.core.config import settings
from app.models.monitor_check import CheckOutcome
from app.services.checker import (
    CheckResult,
    CheckTarget,
    combine_check_results,
    run_check_round,
    total_round_timeout,
)
from app.services.scheduler import MonitorScheduler
from tests.conftest import DEMO_BASE


def test_combine_truth_table_keeps_both_observations() -> None:
    up = CheckResult(CheckOutcome.UP, status_code=200, response_ms=12)
    slow = CheckResult(CheckOutcome.DEGRADED, status_code=200, response_ms=900)
    down = CheckResult(CheckOutcome.DOWN, error="boom")

    partial = combine_check_results(up, down)
    assert partial.outcome == CheckOutcome.DEGRADED
    assert partial.ok is True  # a usable entry means this round is not a failure
    assert partial.primary is not None and partial.primary.outcome == CheckOutcome.UP
    assert partial.backup is not None
    assert partial.backup.outcome == CheckOutcome.DOWN
    assert len(partial.observations or ()) == 2

    both_down = combine_check_results(down, CheckResult(CheckOutcome.DOWN, error="again"))
    assert both_down.outcome == CheckOutcome.DOWN
    assert both_down.ok is False

    both_healthy = combine_check_results(up, slow)
    assert both_healthy.outcome == CheckOutcome.DEGRADED


async def test_round_waits_for_and_labels_both_entries() -> None:
    async def fake_probe(target: CheckTarget) -> CheckResult:
        await asyncio.sleep(0.01 if target.url == "fast" else 0.04)
        return CheckResult(
            CheckOutcome.UP if target.url == "fast" else CheckOutcome.DOWN,
            url=target.url,
        )

    result = await run_check_round(
        CheckTarget(url="slow"),
        CheckTarget(url="fast"),
        probe=fake_probe,
        timeout_seconds=1,
    )

    assert result.outcome == CheckOutcome.DEGRADED
    assert result.primary is not None and result.backup is not None
    assert result.primary.role == "primary"
    assert result.backup.role == "backup"
    assert {item.role for item in result.results} == {"primary", "backup"}


async def test_round_deadline_cancels_late_entry_and_returns_one_aggregate() -> None:
    async def fake_probe(target: CheckTarget) -> CheckResult:
        if target.url == "late":
            await asyncio.sleep(1)
        return CheckResult(CheckOutcome.UP)

    loop = asyncio.get_running_loop()
    started = loop.time()
    result = await run_check_round(
        CheckTarget(url="ok"),
        CheckTarget(url="late"),
        probe=fake_probe,
        timeout_seconds=0.05,
    )
    elapsed = loop.time() - started

    assert elapsed < 0.5
    assert result.outcome == CheckOutcome.DEGRADED
    assert result.backup is not None
    assert result.backup.outcome == CheckOutcome.DOWN
    assert len(result.results) == 2


def test_total_round_timeout_is_capped_by_global_ceiling(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "max_check_timeout_seconds", 0.25)
    primary = CheckTarget(url="primary", timeout_seconds=30)
    backup = CheckTarget(url="backup", timeout_seconds=30)

    assert primary.effective_timeout() == 0.25
    assert total_round_timeout(primary, backup) == 0.25


def test_backup_crud_aliases_validate_and_clear(auth_client: TestClient) -> None:
    created = auth_client.post(
        "/api/monitors",
        json={
            "name": "alias",
            "url": f"{DEMO_BASE}/demo/healthy",
            "fallback_url": f"{DEMO_BASE}/demo/error",
        },
    )
    assert created.status_code == 201, created.text
    body = created.json()
    monitor_id = body["id"]
    assert body["backup_url"].endswith("/demo/error")
    assert body["secondary_url"].endswith("/demo/error")
    assert body["fallback_url"].endswith("/demo/error")
    assert body["failover_url"].endswith("/demo/error")

    updated = auth_client.patch(
        f"/api/monitors/{monitor_id}",
        json={"secondary_url": f"{DEMO_BASE}/demo/healthy"},
    )
    assert updated.status_code == 200, updated.text
    assert updated.json()["backup_url"].endswith("/demo/healthy")

    cleared = auth_client.patch(f"/api/monitors/{monitor_id}", json={"backup_url": None})
    assert cleared.status_code == 200, cleared.text
    assert cleared.json()["backup_url"] is None


def test_backup_url_uses_ssrf_validation(auth_client: TestClient) -> None:
    response = auth_client.post(
        "/api/monitors",
        json={
            "name": "bad backup",
            "url": f"{DEMO_BASE}/demo/healthy",
            "secondary_url": "http://127.0.0.1:9/",
        },
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "unsafe_target"


def test_api_partial_outage_publishes_degraded_and_one_round(
    auth_client: TestClient, make_monitor
) -> None:
    monitor = make_monitor(
        "/demo/error",
        backup_url=f"{DEMO_BASE}/demo/healthy",
        failure_threshold=1,
    )

    response = auth_client.post(f"/api/monitors/{monitor['id']}/check")
    assert response.status_code == 200, response.text
    body = response.json()

    assert body["outcome"] == "degraded"
    assert body["monitor_status"] == "degraded"
    assert body["check_id"] == body["id"]
    assert body["primary"]["outcome"] == "down"
    assert body["backup"]["outcome"] in {"up", "degraded"}
    assert len(body["observations"]) == 2
    assert len(body["probe_results"]) == 2
    assert len(body["entry_results"]) == 2

    state = auth_client.get(f"/api/monitors/{monitor['id']}").json()
    assert state["consecutive_failures"] == 0
    assert auth_client.get(f"/api/monitors/{monitor['id']}/incidents").json()["total"] == 0

    history = auth_client.get(f"/api/monitors/{monitor['id']}/checks").json()
    assert history["total"] == 1
    check = history["items"][0]
    assert check["outcome"] == "degraded"
    assert len(check["observations"]) == 2
    assert len(check["probe_results"]) == 2
    assert check["primary"]["outcome"] == "down"
    assert check["backup"]["outcome"] in {"up", "degraded"}


def test_api_both_entries_down_opens_one_incident_after_one_round(
    auth_client: TestClient, make_monitor
) -> None:
    monitor = make_monitor(
        "/demo/error",
        backup_url=f"{DEMO_BASE}/demo/error",
        failure_threshold=1,
    )

    response = auth_client.post(f"/api/monitors/{monitor['id']}/check")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["outcome"] == "down"
    assert body["monitor_status"] == "down"
    assert len(body["observations"]) == 2

    incidents = auth_client.get(f"/api/monitors/{monitor['id']}/incidents").json()
    assert incidents["total"] == 1

    history = auth_client.get(f"/api/monitors/{monitor['id']}/checks").json()
    assert history["total"] == 1


async def test_scheduler_persists_exactly_one_aggregate_round(
    auth_client: TestClient, make_monitor
) -> None:
    monitor = make_monitor(
        "/demo/error",
        backup_url=f"{DEMO_BASE}/demo/healthy",
        failure_threshold=1,
    )

    engine = MonitorScheduler()
    assert await engine.tick() == 1
    await asyncio.wait_for(asyncio.gather(*engine._workers), timeout=10)  # noqa: SLF001

    history = auth_client.get(f"/api/monitors/{monitor['id']}/checks").json()
    assert history["total"] == 1
    assert history["items"][0]["outcome"] == "degraded"
    assert len(history["items"][0]["observations"]) == 2
    state = auth_client.get(f"/api/monitors/{monitor['id']}").json()
    assert state["consecutive_failures"] == 0
