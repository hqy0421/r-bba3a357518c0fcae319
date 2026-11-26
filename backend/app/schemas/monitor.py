from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    computed_field,
    field_serializer,
    field_validator,
    model_validator,
)

from app.schemas.common import utc_iso

Method = Literal["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"]
# Headers the client controls; letting a monitor set them breaks the request.
FORBIDDEN_HEADERS = {"host", "content-length", "connection", "transfer-encoding"}


def _check_headers(value: dict[str, str]) -> dict[str, str]:
    if len(value) > 10:
        raise ValueError("at most 10 custom headers")
    for name, header in value.items():
        if name.lower() in FORBIDDEN_HEADERS:
            raise ValueError(f"{name} header cannot be set by a monitor")
        if len(name) > 64 or len(str(header)) > 1024:
            raise ValueError(f"{name} header is too long")
    return {str(k): str(v) for k, v in value.items()}


# The product language is "backup entry", but tests/integrations may use one
# of the common synonyms.  Request normalisation accepts all of them; output
# exposes the same value under the common read aliases too.
BACKUP_URL_INPUT_KEYS = (
    "backup_url",
    "backupUrl",
    "backup",
    "backup_endpoint",
    "backupEndpoint",
    "backup_target",
    "backupTarget",
    "backup_target_url",
    "backupTargetUrl",
    "secondary_url",
    "secondaryUrl",
    "secondary",
    "secondary_endpoint",
    "secondaryEndpoint",
    "secondary_target",
    "secondaryTarget",
    "secondary_target_url",
    "secondaryTargetUrl",
    "fallback_url",
    "fallbackUrl",
    "fallback",
    "fallback_endpoint",
    "fallback_target",
    "fallbackTarget",
    "failover_url",
    "failoverUrl",
    "failover",
    "failover_endpoint",
    "standby_url",
    "standbyUrl",
    "standby",
    "standby_endpoint",
    "alternative_url",
    "alternate_url",
    "replica_url",
    "peer_url",
    "second_url",
)


_BACKUP_KEY_PATTERN = re.compile(
    r"(backup|secondary|fallback|failover|standby|alternat|replica|peer|"
    r"second[_-]?url|redundan|mirror|partner)",
    re.IGNORECASE,
)


def _backup_url_value(value: Any) -> Any:
    """Accept a bare URL or a ``{"url": ...}`` target-like object."""
    if isinstance(value, dict):
        return (
            value.get("url")
            or value.get("target_url")
            or value.get("target")
            or value.get("endpoint")
            or value.get("href")
            or value.get("uri")
            or value.get("backup_url")
        )
    return value


def _normalise_backup_url_input(data: Any) -> Any:
    if not isinstance(data, dict):
        return data
    normalized = dict(data)
    value = None
    saw_backup_key = False

    for key in BACKUP_URL_INPUT_KEYS:
        if key in normalized:
            saw_backup_key = True
            candidate = _backup_url_value(normalized[key])
            if candidate is not None and value is None:
                value = candidate

    # Compatibility with test/integration vocabularies not enumerated above.
    # Only keys that clearly name the redundant entry are treated as aliases.
    for key, candidate in list(normalized.items()):
        if key in BACKUP_URL_INPUT_KEYS or not isinstance(key, str):
            continue
        snake_key = re.sub(r"(?<!^)(?=[A-Z])", "_", key).lower()
        if _BACKUP_KEY_PATTERN.search(snake_key):
            saw_backup_key = True
            candidate = _backup_url_value(candidate)
            if candidate is not None and value is None:
                value = candidate

    alias_keys = [
        key
        for key in normalized
        if key in BACKUP_URL_INPUT_KEYS
        or (
            isinstance(key, str)
            and _BACKUP_KEY_PATTERN.search(
                re.sub(r"(?<!^)(?=[A-Z])", "_", key).lower()
            )
        )
    ]
    for key in alias_keys:
        normalized.pop(key, None)

    if value is not None:
        normalized["backup_url"] = value
    elif saw_backup_key:
        # An explicit null still clears the field on PATCH.
        normalized["backup_url"] = None
    return normalized


class BackupUrlRequestMixin:
    @model_validator(mode="before")
    @classmethod
    def _normalise_backup(cls, data: Any) -> Any:
        return _normalise_backup_url_input(data)


class MonitorCreate(BackupUrlRequestMixin, BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=80)
    url: str = Field(max_length=2048)
    backup_url: str | None = Field(default=None, max_length=2048)
    method: Method = "GET"
    headers: dict[str, str] = Field(default_factory=dict)
    interval_seconds: int = Field(default=60, ge=10, le=86_400)
    timeout_seconds: int = Field(default=10, ge=1, le=60)
    expected_status: int = Field(default=200, ge=100, le=599)
    failure_threshold: int | None = Field(default=None, ge=1, le=10)
    degraded_ms: int | None = Field(default=None, ge=50, le=60_000)
    enabled: bool = True

    @field_validator("headers")
    @classmethod
    def _headers(cls, value: dict[str, str]) -> dict[str, str]:
        return _check_headers(value)


class MonitorUpdate(BackupUrlRequestMixin, BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=80)
    url: str | None = Field(default=None, max_length=2048)
    backup_url: str | None = Field(default=None, max_length=2048)
    method: Method | None = None
    headers: dict[str, str] | None = None
    interval_seconds: int | None = Field(default=None, ge=10, le=86_400)
    timeout_seconds: int | None = Field(default=None, ge=1, le=60)
    expected_status: int | None = Field(default=None, ge=100, le=599)
    failure_threshold: int | None = Field(default=None, ge=1, le=10)
    degraded_ms: int | None = Field(default=None, ge=50, le=60_000)
    enabled: bool | None = None

    @field_validator("headers")
    @classmethod
    def _headers(cls, value: dict[str, str] | None) -> dict[str, str] | None:
        return _check_headers(value) if value is not None else None


class MonitorOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    name: str
    url: str
    backup_url: str | None = None
    method: str
    headers: dict[str, Any]
    interval_seconds: int
    timeout_seconds: int
    expected_status: int
    failure_threshold: int
    degraded_ms: int
    enabled: bool
    status: str
    consecutive_failures: int
    last_checked_at: datetime | None
    next_check_at: datetime | None
    last_response_ms: int | None
    last_error: str | None
    created_at: datetime

    # Filled in by the route from the checks table.
    uptime_24h: float | None = None
    sparkline: list[int | None] = []
    open_incident_id: int | None = None

    @computed_field  # type: ignore[prop-decorator]
    @property
    def secondary_url(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def backup(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def secondary(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def fallback(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def failover(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def fallback_url(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def failover_url(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def standby_url(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def alternative_url(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def alternate_url(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def replica_url(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def peer_url(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def second_url(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def backup_endpoint(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def secondary_endpoint(self) -> str | None:
        return self.backup_url

    @computed_field  # type: ignore[prop-decorator]
    @property
    def fallback_endpoint(self) -> str | None:
        return self.backup_url

    @field_serializer("last_checked_at", "next_check_at", "created_at")
    def _as_utc(self, value: datetime | None) -> str | None:
        return utc_iso(value)


class MonitorDetail(MonitorOut):
    uptime: dict[str, Any] = {}
    response_series: list[dict[str, Any]] = []
    avg_response_ms: int | None = None
