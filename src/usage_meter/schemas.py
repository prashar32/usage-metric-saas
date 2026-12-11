"""Request and response models."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Annotated

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    ValidationInfo,
    field_validator,
)

MAX_EVENTS_PER_BATCH = 1000
MAX_PROPERTIES_BYTES = 2048


@dataclass(frozen=True)
class AcceptanceWindow:
    """Inclusive bounds for occurred_at, passed to validation as context["window"]."""

    earliest: datetime
    latest: datetime


def properties_json(properties: dict[str, JsonValue]) -> str:
    """Compact JSON text, as sent to Postgres and measured against the size limit."""
    return json.dumps(properties, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


class EventIn(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    # Printable ASCII, so ids are unambiguous in logs and URLs.
    event_id: Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[\x20-\x7e]+$")]
    meter: Annotated[str, Field(pattern=r"^[a-z0-9][a-z0-9_.-]{0,63}$")]
    # Strict: an RFC 3339 string with an offset. No naive times, no epoch numbers.
    occurred_at: Annotated[AwareDatetime, Field(strict=True)]
    # Strings keep exact decimals; JSON numbers are accepted but parsed as floats.
    # max_digits also bounds the exponent, so 1e100000 cannot reach numeric.
    value: Annotated[Decimal, Field(ge=0, allow_inf_nan=False, max_digits=40)]
    properties: dict[str, JsonValue] | None = None

    @field_validator("occurred_at")
    @classmethod
    def _inside_acceptance_window(cls, value: datetime, info: ValidationInfo) -> datetime:
        context = info.context if isinstance(info.context, dict) else {}
        window = context.get("window")
        if isinstance(window, AcceptanceWindow) and not (window.earliest <= value <= window.latest):
            raise ValueError(
                f"occurred_at must be between {window.earliest.isoformat()} and "
                f"{window.latest.isoformat()} (the acceptance window)"
            )
        return value

    @field_validator("properties")
    @classmethod
    def _storable_properties(
        cls, value: dict[str, JsonValue] | None
    ) -> dict[str, JsonValue] | None:
        if value is None:
            return None
        try:
            text = properties_json(value)
        except ValueError as exc:  # inf or nan: not valid JSON, so not storable as jsonb
            raise ValueError("properties must not contain non-finite numbers") from exc
        if "\\u0000" in text:
            raise ValueError("properties must not contain NUL characters (jsonb cannot store them)")
        if len(text.encode("utf-8")) > MAX_PROPERTIES_BYTES:
            raise ValueError(f"properties must be at most {MAX_PROPERTIES_BYTES} bytes as JSON")
        return value


class IngestRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    events: Annotated[list[EventIn], Field(min_length=1, max_length=MAX_EVENTS_PER_BATCH)]


class IngestResult(BaseModel):
    accepted: int
    duplicates: int
