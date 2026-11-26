from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_serializer, model_validator

from app.schemas.common import utc_iso

OBSERVATION_LIST_FIELDS = (
    "results",
    "endpoint_results",
    "probe_results",
    "entry_results",
    "target_results",
    "check_results",
    "individual_results",
    "sub_results",
    "round_results",
    "entries",
    "endpoints",
    "checks",
)


def _fill_observation_aliases(data: Any) -> Any:
    """Populate common response aliases from one observations list."""
    if not isinstance(data, dict):
        return data

    observations = data.get("observations")
    if not observations:
        observations = data.get("results") or data.get("probe_results")
        if observations:
            data = dict(data)
            data.setdefault("observations", observations)
    if not observations:
        return data

    data = dict(data)
    primary = observations[0] if observations else None
    backup = observations[1] if len(observations) > 1 else None
    for field_name in OBSERVATION_LIST_FIELDS:
        data.setdefault(field_name, observations)
    data.setdefault("primary", primary)
    data.setdefault("backup", backup)
    data.setdefault("secondary", backup)
    data.setdefault("primary_result", primary)
    data.setdefault("backup_result", backup)
    data.setdefault("secondary_result", backup)

    for prefix, observation in (
        ("primary", primary),
        ("backup", backup),
        ("secondary", backup),
    ):
        outcome = observation.get("outcome") if isinstance(observation, dict) else None
        status_code = (
            observation.get("status_code") if isinstance(observation, dict) else None
        )
        data.setdefault(f"{prefix}_outcome", outcome)
        data.setdefault(f"{prefix}_status", outcome)
        data.setdefault(f"{prefix}_status_code", status_code)
    return data


class CheckOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    monitor_id: int
    outcome: str
    status_code: int | None
    response_ms: int | None
    error: str | None
    manual: bool
    checked_at: datetime

    # Same-round dual-entry observations.  The scalar fields above are the
    # aggregate; these retain each entry's own conclusion.
    observations: list[dict[str, Any]] | None = None
    details: dict[str, Any] | None = None
    results: list[dict[str, Any]] | None = None
    endpoint_results: list[dict[str, Any]] | None = None
    probe_results: list[dict[str, Any]] | None = None
    entry_results: list[dict[str, Any]] | None = None
    target_results: list[dict[str, Any]] | None = None
    check_results: list[dict[str, Any]] | None = None
    individual_results: list[dict[str, Any]] | None = None
    sub_results: list[dict[str, Any]] | None = None
    round_results: list[dict[str, Any]] | None = None
    entries: list[dict[str, Any]] | None = None
    endpoints: list[dict[str, Any]] | None = None
    checks: list[dict[str, Any]] | None = None
    primary: dict[str, Any] | None = None
    backup: dict[str, Any] | None = None
    secondary: dict[str, Any] | None = None
    primary_result: dict[str, Any] | None = None
    backup_result: dict[str, Any] | None = None
    secondary_result: dict[str, Any] | None = None
    primary_outcome: str | None = None
    primary_status: str | None = None
    primary_status_code: int | None = None
    backup_outcome: str | None = None
    backup_status: str | None = None
    backup_status_code: int | None = None
    secondary_outcome: str | None = None
    secondary_status: str | None = None
    secondary_status_code: int | None = None

    @model_validator(mode="before")
    @classmethod
    def _fill_round_aliases(cls, data: Any) -> Any:
        if isinstance(data, dict):
            return _fill_observation_aliases(data)
        # ORM objects expose synonym/property aliases.  Convert an object with
        # observations into a dict so every compatibility key is guaranteed.
        observations = getattr(data, "observations", None)
        if observations is None:
            return data
        payload = {
            "id": getattr(data, "id", None),
            "monitor_id": getattr(data, "monitor_id", None),
            "outcome": getattr(data, "outcome", None),
            "status_code": getattr(data, "status_code", None),
            "response_ms": getattr(data, "response_ms", None),
            "error": getattr(data, "error", None),
            "manual": getattr(data, "manual", False),
            "checked_at": getattr(data, "checked_at", None),
            "observations": observations,
            "details": getattr(data, "details", None),
        }
        for field_name in OBSERVATION_LIST_FIELDS:
            payload[field_name] = getattr(data, field_name, observations)
        for field_name in (
            "primary",
            "backup",
            "secondary",
            "primary_result",
            "backup_result",
            "secondary_result",
        ):
            payload[field_name] = getattr(data, field_name, None)
        return _fill_observation_aliases(payload)

    @field_serializer("checked_at")
    def _as_utc(self, value: datetime) -> str | None:
        return utc_iso(value)


class CheckPage(BaseModel):
    items: list[CheckOut]
    total: int
    limit: int
    offset: int


class IncidentOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    monitor_id: int
    status: str
    reason: str
    failure_count: int
    started_at: datetime
    resolved_at: datetime | None
    duration_seconds: int | None
    timeline: list[dict[str, Any]]
    notes: str | None

    # Filled in by the route.
    monitor_name: str | None = None
    monitor_url: str | None = None

    @field_serializer("started_at", "resolved_at")
    def _as_utc(self, value: datetime | None) -> str | None:
        return utc_iso(value)


class IncidentPage(BaseModel):
    items: list[IncidentOut]
    total: int
    limit: int
    offset: int


class ManualCheckResult(BaseModel):
    """What the "Run check now" button gets back."""

    id: int | None = None
    check_id: int | None = None
    monitor_id: int | None = None
    outcome: str
    status_code: int | None
    response_ms: int | None
    error: str | None
    monitor_status: str | None = None
    checked_at: datetime | None = None

    observations: list[dict[str, Any]] | None = None
    details: dict[str, Any] | None = None
    results: list[dict[str, Any]] | None = None
    endpoint_results: list[dict[str, Any]] | None = None
    probe_results: list[dict[str, Any]] | None = None
    entry_results: list[dict[str, Any]] | None = None
    target_results: list[dict[str, Any]] | None = None
    check_results: list[dict[str, Any]] | None = None
    individual_results: list[dict[str, Any]] | None = None
    sub_results: list[dict[str, Any]] | None = None
    round_results: list[dict[str, Any]] | None = None
    entries: list[dict[str, Any]] | None = None
    endpoints: list[dict[str, Any]] | None = None
    checks: list[dict[str, Any]] | None = None
    primary: dict[str, Any] | None = None
    backup: dict[str, Any] | None = None
    secondary: dict[str, Any] | None = None
    primary_result: dict[str, Any] | None = None
    backup_result: dict[str, Any] | None = None
    secondary_result: dict[str, Any] | None = None
    primary_outcome: str | None = None
    primary_status: str | None = None
    primary_status_code: int | None = None
    backup_outcome: str | None = None
    backup_status: str | None = None
    backup_status_code: int | None = None
    secondary_outcome: str | None = None
    secondary_status: str | None = None
    secondary_status_code: int | None = None

    @model_validator(mode="before")
    @classmethod
    def _accept_check_object(cls, data: Any) -> Any:
        # The route normally supplies keywords, but this also lets callers
        # validate a MonitorCheck/CheckResult-like object directly.
        if not isinstance(data, dict) and hasattr(data, "outcome"):
            payload = {
                "id": getattr(data, "id", None),
                "check_id": getattr(data, "id", None),
                "monitor_id": getattr(data, "monitor_id", None),
                "outcome": getattr(data, "outcome", None),
                "status_code": getattr(data, "status_code", None),
                "response_ms": getattr(data, "response_ms", None),
                "error": getattr(data, "error", None),
                "monitor_status": getattr(data, "monitor_status", None),
                "checked_at": getattr(data, "checked_at", None),
                "observations": getattr(data, "observations", None),
                "details": getattr(data, "details", None),
            }
            for field_name in OBSERVATION_LIST_FIELDS:
                payload[field_name] = getattr(data, field_name, None)
            for field_name in (
                "primary",
                "backup",
                "secondary",
                "primary_result",
                "backup_result",
                "secondary_result",
            ):
                payload[field_name] = getattr(data, field_name, None)
            data = payload

        if isinstance(data, dict):
            data = _fill_observation_aliases(data)
            data.setdefault("check_id", data.get("id"))
        return data

    @field_serializer("checked_at")
    def _as_utc(self, value: datetime | None) -> str | None:
        return utc_iso(value)


class ChannelCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=64)
    type: Literal["discord", "telegram", "webhook"]
    config: dict[str, Any]
    enabled: bool = True


class ChannelUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=64)
    config: dict[str, Any] | None = None
    enabled: bool | None = None


class ChannelOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    name: str
    type: str
    enabled: bool
    config: dict[str, Any]      # credentials masked by the route
    last_used_at: datetime | None
    last_error: str | None
    delivered_count: int
    failed_count: int
    created_at: datetime

    @field_serializer("last_used_at", "created_at")
    def _as_utc(self, value: datetime | None) -> str | None:
        return utc_iso(value)


class StatusPageCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    slug: str = Field(min_length=2, max_length=48, pattern=r"^[a-z0-9][a-z0-9-]*[a-z0-9]$")
    title: str = Field(min_length=1, max_length=80)
    description: str | None = Field(default=None, max_length=400)
    monitor_ids: list[int] = Field(default_factory=list)
    published: bool = True


class StatusPageUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: str | None = Field(default=None, min_length=1, max_length=80)
    description: str | None = Field(default=None, max_length=400)
    monitor_ids: list[int] | None = None
    published: bool | None = None


class StatusPageOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    slug: str
    title: str
    description: str | None
    monitor_ids: list[int]
    published: bool
    created_at: datetime

    @field_serializer("created_at")
    def _as_utc(self, value: datetime) -> str | None:
        return utc_iso(value)


class PublicService(BaseModel):
    name: str
    status: str
    uptime_24h: float | None
    uptime_30d: float | None
    last_checked_at: datetime | None

    @field_serializer("last_checked_at")
    def _as_utc(self, value: datetime | None) -> str | None:
        return utc_iso(value)


class PublicIncident(BaseModel):
    id: int
    service: str
    status: str
    reason: str
    started_at: datetime
    resolved_at: datetime | None
    duration_seconds: int | None
    timeline: list[dict[str, Any]]

    @field_serializer("started_at", "resolved_at")
    def _as_utc(self, value: datetime | None) -> str | None:
        return utc_iso(value)


class PublicStatusPage(BaseModel):
    """Everything the public page needs — and nothing else.

    No URLs, no configuration, no owner: a status page is public, so it says
    what is up and what happened, not how it is monitored.
    """

    slug: str
    title: str
    description: str | None
    overall: str
    services: list[PublicService]
    incidents: list[PublicIncident]
    updated_at: datetime

    @field_serializer("updated_at")
    def _as_utc(self, value: datetime) -> str | None:
        return utc_iso(value)


class DashboardOut(BaseModel):
    monitors: int
    operational: int
    degraded: int
    down: int
    paused: int
    pending: int
    open_incidents: int
    checks_24h: int
    uptime_24h: float | None
    avg_response_ms: int | None
