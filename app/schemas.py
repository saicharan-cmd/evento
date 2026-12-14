import re
from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, field_validator

_ID = re.compile(r"^[A-Za-z0-9._:\-]{1,128}$")
_TYPE = re.compile(r"^[A-Z][A-Z0-9_]{0,127}$")


class EventIn(BaseModel):
    event_id: str | None = Field(default=None, max_length=128)
    event_type: str = Field(max_length=128)
    aggregate_id: str = Field(max_length=128)
    payload: dict[str, Any] = Field(default_factory=dict)
    timestamp: datetime | None = None

    @field_validator("event_id", "aggregate_id")
    @classmethod
    def _check_id(cls, v):
        if v is not None and not _ID.match(v):
            raise ValueError("ids may contain letters, digits, . _ : -")
        return v

    @field_validator("event_type")
    @classmethod
    def _check_type(cls, v):
        v = v.strip().upper()
        if not _TYPE.match(v):
            raise ValueError("event_type must be UPPER_SNAKE_CASE")
        return v


class ReplayIn(BaseModel):
    status: str | None = None
    event_type: str | None = None
    from_time: datetime | None = None
    to_time: datetime | None = None
    limit: int = Field(default=100, ge=1, le=1000)
