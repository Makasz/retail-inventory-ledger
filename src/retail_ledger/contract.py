"""The producer contract: what a store may send, and how raw payloads are normalised.

Everything past this module works with one validated shape, whichever schema
version the store was running.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import astuple, dataclass
from datetime import datetime
from typing import Any

MOVEMENTS = {"receipt": 1, "sale": -1}
TYPES = {*MOVEMENTS, "count", "day_close"}
LARGEST_INTEGER = 2**31 - 1
TIMESTAMP = re.compile(r"20\d\d-\d\d-\d\dT\d\d:\d\d:\d\d", re.ASCII)


class ContractViolation(ValueError):
    """The payload cannot be trusted. The message is the quarantine reason."""


@dataclass(frozen=True, slots=True)
class Message:
    store_id: str
    seq: int
    event_id: str
    version: int
    type: str
    sku: str
    quantity: int
    occurred_at: str
    emitted_at: str

    @property
    def content_hash(self) -> str:
        return hashlib.sha256(json.dumps(astuple(self)).encode()).hexdigest()


def parse(payload: str) -> Message:
    """Validate a raw payload and normalise it, or raise ContractViolation."""
    try:
        raw = json.loads(
            payload, object_pairs_hook=_unique, parse_int=_sixty_four_bits, parse_constant=_not_json
        )
        if "\\ud" in payload.lower():  # perhaps half a character, which no database can store
            json.dumps(raw, ensure_ascii=False).encode()
    except ContractViolation:
        raise
    except (ValueError, RecursionError) as error:
        raise ContractViolation("malformed_json") from error
    if not isinstance(raw, dict):
        raise ContractViolation("malformed_json")

    schema_version = raw.get("schema_version")
    if type(schema_version) is not int or schema_version not in (1, 2):
        raise ContractViolation("unsupported_schema")
    quantity_field = "qty" if schema_version == 1 else "quantity"

    kind = _text(raw, "type")
    if kind not in TYPES:
        raise ContractViolation("unknown_type")
    is_close = kind == "day_close"
    message = Message(
        store_id=_text(raw, "store_id"),
        seq=_integer(raw, "seq", minimum=1),
        event_id=_text(raw, "event_id"),
        version=_integer(raw, "version", minimum=1),
        type=kind,
        sku="" if is_close else _text(raw, "sku"),
        quantity=0 if is_close else _integer(raw, quantity_field, minimum=0),
        occurred_at=_timestamp(raw, "occurred_at"),
        emitted_at=_timestamp(raw, "emitted_at"),
    )
    if message.occurred_at > message.emitted_at:
        raise ContractViolation("occurred_after_emitted")
    if message.occurred_at[:10] != message.emitted_at[:10]:
        # See docs/decisions/0002: a lost cross-day correction could not be bounded in time.
        raise ContractViolation("cross_day_message")
    return message


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """Parsers disagree on which value of a repeated field counts, so accept neither."""
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ContractViolation("repeated_field")
    return fields


def _sixty_four_bits(digits: str) -> int:
    """Python reads integers of any size. Most other parsers stop here."""
    value = int(digits)
    if not -(2**63) <= value < 2**64:
        raise ValueError("integer out of range")
    return value


def _not_json(constant: str) -> None:
    raise ValueError(f"{constant} is not JSON")


def _text(raw: dict[str, Any], field: str) -> str:
    value = raw.get(field)
    if not isinstance(value, str) or not value:
        raise ContractViolation(f"invalid_{field}")
    return value


def _integer(raw: dict[str, Any], field: str, *, minimum: int) -> int:
    value = raw.get(field)
    if (
        not isinstance(value, int)
        or isinstance(value, bool)
        or not minimum <= value <= LARGEST_INTEGER
    ):
        raise ContractViolation(f"invalid_{field}")
    return value


def _timestamp(raw: dict[str, Any], field: str) -> str:
    """Store-local time as YYYY-MM-DDTHH:MM:SS, so that string order is time order."""
    value = _text(raw, field)
    try:
        if not TIMESTAMP.fullmatch(value):
            raise ValueError(value)
        datetime.fromisoformat(value)
    except ValueError as error:
        raise ContractViolation(f"invalid_{field}") from error
    return value
