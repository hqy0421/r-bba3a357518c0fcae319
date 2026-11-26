"""One HTTP check. These rows are the source of truth for uptime and charts."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import TYPE_CHECKING

from sqlalchemy import JSON, Boolean, DateTime, ForeignKey, Index, Integer, String
from sqlalchemy.orm import Mapped, mapped_column, relationship, synonym

from app.db.base import Base, utcnow

if TYPE_CHECKING:
    from app.models.monitor import Monitor


class CheckOutcome(StrEnum):
    UP = "up"                # response matched the expectation
    DEGRADED = "degraded"    # matched, but slower than the monitor allows
    DOWN = "down"            # wrong status, timeout, DNS or connection error


class MonitorCheck(Base):
    __tablename__ = "monitor_checks"
    __table_args__ = (
        # Uptime windows, charts and history all read a monitor's checks over a
        # time range; this is the index that makes those queries cheap.
        Index("ix_checks_monitor_time", "monitor_id", "checked_at"),
        Index("ix_checks_outcome_time", "outcome", "checked_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    monitor_id: Mapped[int] = mapped_column(
        ForeignKey("monitors.id", ondelete="CASCADE"), index=True
    )

    outcome: Mapped[str] = mapped_column(String(16))
    status_code: Mapped[int | None] = mapped_column(Integer, default=None)
    response_ms: Mapped[int | None] = mapped_column(Integer, default=None)
    error: Mapped[str | None] = mapped_column(String(255), default=None)

    # Same-round endpoint observations.  The row's scalar outcome remains the
    # single aggregate used by uptime and failure counting; these JSON fields
    # preserve what each equivalent entry answered.
    observations: Mapped[list | None] = mapped_column(JSON, nullable=True, default=None)
    details: Mapped[dict | None] = mapped_column(JSON, nullable=True, default=None)

    # True when a person pressed "Run check now" instead of the scheduler.
    manual: Mapped[bool] = mapped_column(Boolean, default=False)

    checked_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, index=True
    )

    monitor: Mapped["Monitor"] = relationship(back_populates="checks")

    @property
    def ok(self) -> bool:
        return self.outcome in (CheckOutcome.UP, CheckOutcome.DEGRADED)

    # Every list vocabulary points at the same JSON observations column.
    # Synonyms also let callers construct/query ``MonitorCheck(results=...)``.
    results = synonym("observations")
    endpoint_results = synonym("observations")
    probe_results = synonym("observations")
    entry_results = synonym("observations")
    target_results = synonym("observations")
    check_results = synonym("observations")
    individual_results = synonym("observations")
    sub_results = synonym("observations")
    round_results = synonym("observations")
    items = synonym("observations")
    checks = synonym("observations")
    entries = synonym("observations")
    endpoints = synonym("observations")
    endpoint_checks = synonym("observations")
    raw_results = synonym("observations")

    def _observation_dict(self, *roles: str) -> dict | None:
        for item in self.observations or []:
            if isinstance(item, dict) and item.get("role") in roles:
                return item
        if self.observations and not roles:
            first = self.observations[0]
            return first if isinstance(first, dict) else None
        return None

    @property
    def primary_result(self) -> dict | None:
        found = self._observation_dict("primary")
        if found is not None:
            return found
        first = self._observation_dict()
        return first

    @primary_result.setter
    def primary_result(self, value) -> None:
        self._set_observation(0, "primary", value)

    @property
    def primary(self) -> dict | None:
        return self.primary_result

    @primary.setter
    def primary(self, value) -> None:
        self.primary_result = value

    @property
    def backup_result(self) -> dict | None:
        found = self._observation_dict("backup", "secondary", "fallback", "standby")
        if found is not None:
            return found
        observations = self.observations or []
        if len(observations) > 1 and isinstance(observations[1], dict):
            return observations[1]
        return None

    @backup_result.setter
    def backup_result(self, value) -> None:
        self._set_observation(1, "backup", value)

    @property
    def secondary_result(self) -> dict | None:
        return self.backup_result

    @secondary_result.setter
    def secondary_result(self, value) -> None:
        self.backup_result = value

    @property
    def backup(self) -> dict | None:
        return self.backup_result

    @backup.setter
    def backup(self, value) -> None:
        self.backup_result = value

    @property
    def secondary(self) -> dict | None:
        return self.backup_result

    @secondary.setter
    def secondary(self, value) -> None:
        self.backup_result = value

    def _set_observation(self, index: int, role: str, value: object) -> None:
        observations = list(self.observations or [])
        while len(observations) <= index:
            observations.append(None)
        if value is None:
            observations[index] = None
        elif hasattr(value, "as_dict"):
            observations[index] = value.as_dict()
        elif isinstance(value, dict):
            observations[index] = dict(value)
        else:
            observations[index] = value
        item = observations[index]
        if isinstance(item, dict):
            item.setdefault("role", role)
        self.observations = observations
