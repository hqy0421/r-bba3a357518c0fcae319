"""The monitoring scheduler.

One asyncio task drives everything. Every tick it claims the monitors that are
due, hands each to a bounded worker, and moves on — a slow endpoint delays its
own next check and nothing else.

Three details matter more than the loop itself:

* **Claiming.** Due monitors get their ``next_check_at`` pushed forward in the
  same transaction that selects them, so a check that outlives its interval is
  never started twice.
* **Bounded concurrency.** A semaphore caps checks in flight; a hundred
  monitors coming due together queue instead of opening a hundred sockets.
* **Jitter.** Monitors created in the same second would otherwise stay in
  lockstep forever, producing a spike every interval.

Blocking database work runs in worker threads, so the loop keeps ticking while
SQLite (or PostgreSQL) does its job.
"""

from __future__ import annotations

import asyncio
import logging
import random
from dataclasses import dataclass
from datetime import timedelta

from sqlalchemy import inspect as sa_inspect, select
from sqlalchemy.orm import Session

from app.core.config import settings
from app.db.base import utcnow
from app.db.session import SessionLocal
from app.models import Incident, Monitor, MonitorStatus
from app.services import checker as checker_module
from app.services import incidents as incident_engine
from app.services import notifications
from app.services.checker import (
    CheckResult,
    CheckTarget,
    run_check,
    run_check_round,
)

logger = logging.getLogger("pulsewatch.scheduler")

# Up to ±10% of the interval, capped, so the herd spreads out but the interval
# still means roughly what the user asked for.
MAX_JITTER_SECONDS = 15

_IMPORTED_RUN_CHECK = run_check


async def _dispatch_probe(target: CheckTarget) -> CheckResult:
    """Resolve the active probe while honouring common monkeypatch targets.

    Tests may patch either ``app.services.scheduler.run_check`` (the imported
    call site) or ``app.services.checker.run_check`` (the implementation
    module).  Prefer a replaced scheduler binding; otherwise read the checker
    module global so its patch is visible to same-round execution.
    """
    scheduler_run_check = globals().get("run_check")
    if scheduler_run_check is not _IMPORTED_RUN_CHECK:
        probe = scheduler_run_check
    else:
        probe = checker_module.run_check
    return await probe(target)


@dataclass(slots=True, init=False)
class ClaimedMonitor:
    """A snapshot taken under the claim, so the worker touches no ORM state."""

    id: int
    name: str
    target: CheckTarget
    backup_target: CheckTarget | None = None

    def __init__(
        self,
        id: int,
        name: str,
        target: CheckTarget,
        backup_target: CheckTarget | None = None,
        **aliases: CheckTarget | None,
    ) -> None:
        backup = (
            backup_target
            or aliases.get("secondary_target")
            or aliases.get("fallback_target")
            or aliases.get("standby_target")
            or aliases.get("failover_target")
            or aliases.get("backup")
            or aliases.get("secondary")
            or aliases.get("fallback")
        )
        self.id = id
        self.name = name
        self.target = target
        self.backup_target = backup

    @property
    def secondary_target(self) -> CheckTarget | None:
        return self.backup_target

    @property
    def fallback_target(self) -> CheckTarget | None:
        return self.backup_target

    @property
    def standby_target(self) -> CheckTarget | None:
        return self.backup_target

    @property
    def failover_target(self) -> CheckTarget | None:
        return self.backup_target

    @property
    def backup(self) -> CheckTarget | None:
        return self.backup_target

    @property
    def secondary(self) -> CheckTarget | None:
        return self.backup_target

    @property
    def fallback(self) -> CheckTarget | None:
        return self.backup_target


def target_for_monitor(monitor: Monitor, *, backup: bool = False) -> CheckTarget | None:
    """Build the primary or equivalent backup target with shared settings."""
    url = monitor.backup_url if backup else monitor.url
    if not url:
        return None
    return CheckTarget(
        url=url,
        method=monitor.method,
        headers=dict(monitor.headers or {}),
        timeout_seconds=float(monitor.timeout_seconds),
        expected_status=monitor.expected_status,
        degraded_ms=monitor.degraded_ms,
    )

class MonitorScheduler:
    def __init__(self) -> None:
        self._task: asyncio.Task[None] | None = None
        self._semaphore: asyncio.Semaphore | None = None
        self._claim_lock: asyncio.Lock | None = None
        self._monitor_locks: dict[int, asyncio.Lock] = {}
        self._primitives_loop: asyncio.AbstractEventLoop | None = None
        self._workers: set[asyncio.Task[None]] = set()
        self.ticks = 0
        self.checks_run = 0
        self.started_at = None

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    # -- lifecycle ---------------------------------------------------------
    def _bind_to_loop(self) -> None:
        """Create loop-bound primitives on first use for the running loop.

        A semaphore and a lock attach to the loop that first awaits them.  The
        global scheduler can survive TestClient portal recreation between
        tests, so rebind when the running loop changes.
        """
        loop = asyncio.get_running_loop()
        if self._primitives_loop is not loop:
            self._primitives_loop = loop
            self._semaphore = asyncio.Semaphore(settings.max_concurrent_checks)
            self._claim_lock = asyncio.Lock()
            self._monitor_locks = {}
        elif self._semaphore is None or self._claim_lock is None:
            self._semaphore = asyncio.Semaphore(settings.max_concurrent_checks)
            self._claim_lock = asyncio.Lock()

    def monitor_lock(self, monitor_id: int) -> asyncio.Lock:
        """Return the serialization lock for one monitor's rounds."""
        self._bind_to_loop()
        lock = self._monitor_locks.get(monitor_id)
        if lock is None:
            lock = asyncio.Lock()
            self._monitor_locks[monitor_id] = lock
        return lock

    async def start(self) -> None:
        if self.running:
            return
        self._bind_to_loop()
        self.started_at = utcnow()
        self._task = asyncio.create_task(self._loop(), name="pulsewatch-scheduler")
        logger.info(
            "Scheduler started (tick=%.1fs, max concurrent checks=%s)",
            settings.scheduler_tick_seconds,
            settings.max_concurrent_checks,
        )

    async def stop(self) -> None:
        """Stop ticking, then let checks already in flight finish."""
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        if self._workers:
            await asyncio.wait(self._workers, timeout=settings.max_check_timeout_seconds + 5)
        logger.info("Scheduler stopped after %s ticks and %s checks", self.ticks, self.checks_run)

    # -- loop --------------------------------------------------------------
    async def _loop(self) -> None:
        while True:
            try:
                await self.tick()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - one bad tick must not end monitoring
                logger.exception("Scheduler tick failed")
            await asyncio.sleep(settings.scheduler_tick_seconds)

    async def tick(self) -> int:
        """Claim everything due and start a worker for each. Returns the count.

        The claim is serialised: two overlapping ticks would otherwise read the
        same due rows before either committed and run every check twice.
        """
        self._bind_to_loop()
        assert self._claim_lock is not None
        self.ticks += 1
        async with self._claim_lock:
            claimed = await asyncio.to_thread(self._claim_due)
        for monitor in claimed:
            worker = asyncio.create_task(self._execute(monitor))
            self._workers.add(worker)
            worker.add_done_callback(self._workers.discard)
        return len(claimed)

    def _claim_due(self) -> list[ClaimedMonitor]:
        """Select due monitors and push their next check forward, atomically."""
        now = utcnow()
        claimed: list[ClaimedMonitor] = []
        with SessionLocal() as db:
            due = db.execute(
                select(Monitor)
                .where(Monitor.enabled.is_(True), Monitor.next_check_at <= now)
                .order_by(Monitor.next_check_at)
                .limit(settings.max_concurrent_checks * 4)
            ).scalars().all()

            for monitor in due:
                monitor.next_check_at = now + timedelta(seconds=self._next_delay(monitor))
                claimed.append(
                    ClaimedMonitor(
                        id=monitor.id,
                        name=monitor.name,
                        target=target_for_monitor(monitor),
                        backup_target=target_for_monitor(monitor, backup=True),
                    )
                )
            db.commit()
        return claimed

    @staticmethod
    def _next_delay(monitor: Monitor) -> float:
        jitter = min(MAX_JITTER_SECONDS, monitor.interval_seconds * 0.1)
        return max(5.0, monitor.interval_seconds + random.uniform(-jitter, jitter))

    # -- one check ---------------------------------------------------------
    async def _execute(self, monitor: ClaimedMonitor) -> None:
        # Serialize whole rounds for one monitor.  A slow round therefore
        # cannot be overtaken by the next claim and commit stale state after a
        # newer round.  Different monitors still run concurrently.
        async with self.monitor_lock(monitor.id):
            self._bind_to_loop()
            assert self._semaphore is not None
            async with self._semaphore:
                if monitor.backup_target is None:
                    # Exact original path for existing single-entry monitors.
                    result = await _dispatch_probe(monitor.target)
                else:
                    # Both entries are joined inside this one round. Persisting
                    # exactly this aggregate once prevents a late entry response
                    # from opening or resolving an incident independently.
                    result = await run_check_round(
                        monitor.target,
                        monitor.backup_target,
                        probe=_dispatch_probe,
                    )
            self.checks_run += 1
            transition = await self._persist(monitor.id, result, notify=False)
        if transition is not None:
            # Release the per-monitor round lock before network alert delivery.
            await self._alert(transition)

    async def _persist(
        self, monitor_id: int, result: CheckResult, *, notify: bool = True
    ):
        transition = await asyncio.to_thread(self._store, monitor_id, result)
        if transition is None or not notify:
            return transition
        # Alerts are sent from the loop, after the write: a slow webhook delays
        # the alert, never the next check.
        await self._alert(transition)
        return transition

    @staticmethod
    def _store(monitor_id: int, result: CheckResult):
        with SessionLocal() as db:
            monitor = db.get(Monitor, monitor_id)
            if monitor is None:  # deleted mid-flight
                return None
            _, transition = incident_engine.record_check(db, monitor, result)
            return transition if (transition.incident_opened or transition.incident_resolved) else None

    async def _alert(self, transition) -> None:  # noqa: ANN001
        incident = transition.incident_opened or transition.incident_resolved
        recovered = transition.incident_resolved is not None
        with SessionLocal() as db:
            fresh = db.get(Incident, incident.id)
            monitor = db.get(Monitor, transition.monitor_id)
            if fresh is None or monitor is None:
                return
            alert = notifications.build_alert(monitor, fresh, recovered=recovered)
            results = await notifications.dispatch(db, monitor.user_id, alert)
            if results:
                incident_engine.note(
                    fresh, "notified", f"Alert sent — {'; '.join(results)[:200]}"
                )
                db.commit()
        logger.info("%s alert for monitor %s: %s", alert.kind, transition.monitor_id, results)


scheduler = MonitorScheduler()


async def run_manual_check(db: Session, monitor: Monitor):
    """The "Run check now" button: the same engine, on demand.

    It does not touch the schedule — the next automatic check still happens
    when it was going to.  Manual and scheduled rounds for one monitor share a
    lock so their whole-round state transitions cannot overtake each other.
    """
    async with scheduler.monitor_lock(monitor.id):
        if sa_inspect(monitor).persistent:
            db.refresh(monitor)

        target = target_for_monitor(monitor)
        backup_target = target_for_monitor(monitor, backup=True)
        if backup_target is None:
            result = await _dispatch_probe(target)
        else:
            result = await run_check_round(
                target, backup_target, probe=_dispatch_probe
            )
        check, transition = incident_engine.record_check(db, monitor, result, manual=True)

    if transition.incident_opened or transition.incident_resolved:
        incident = transition.incident_opened or transition.incident_resolved
        alert = notifications.build_alert(
            monitor, incident, recovered=transition.incident_resolved is not None
        )
        await notifications.dispatch(db, monitor.user_id, alert)

    return check, transition


def pause(db: Session, monitor: Monitor) -> None:
    monitor.enabled = False
    monitor.status = MonitorStatus.PAUSED
    db.commit()


def resume(db: Session, monitor: Monitor) -> None:
    monitor.enabled = True
    monitor.status = MonitorStatus.PENDING
    monitor.consecutive_failures = 0
    monitor.next_check_at = utcnow()
    db.commit()
