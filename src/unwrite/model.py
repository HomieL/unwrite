"""Core data types shared by capture, planner, executor and the evaluation."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from boto3.dynamodb.types import TypeDeserializer, TypeSerializer

UW = "_uw"  # reserved attribute carrying write provenance
OBJECT_PREFIX = "s3://"  # history "table" of an S3 bucket: s3://<bucket>; key = {"key": <object key>}


def object_table(bucket: str) -> str:
    return OBJECT_PREFIX + bucket


def is_object_table(table: str) -> bool:
    return table.startswith(OBJECT_PREFIX)


def bucket_of(table: str) -> str:
    return table[len(OBJECT_PREFIX):]

_ser = TypeSerializer()
_de = TypeDeserializer()


def to_ddb(item: dict[str, Any]) -> dict[str, Any]:
    return {k: _ser.serialize(v) for k, v in item.items()}


def from_ddb(item: dict[str, Any] | None) -> dict[str, Any] | None:
    if item is None:
        return None
    return {k: _de.deserialize(v) for k, v in item.items()}


def _canon(v: Any) -> Any:
    if isinstance(v, Decimal):
        return str(v.normalize()) if v == v.to_integral_value() else str(v)
    if isinstance(v, (bytes, bytearray)):
        return v.hex()
    return v


def item_ref(table: str, key: dict[str, Any]) -> str:
    """Stable identifier for an item: table plus canonical key (plain Python values)."""
    return table + "#" + json.dumps({k: _canon(v) for k, v in key.items()}, sort_keys=True)


def data_attrs(image: dict[str, Any] | None) -> dict[str, Any] | None:
    """The image without the provenance attribute."""
    if image is None:
        return None
    return {k: v for k, v in image.items() if k != UW}


def stamp_of(image: dict[str, Any] | None) -> dict[str, Any]:
    if not image:
        return {}
    s = image.get(UW)
    return s if isinstance(s, dict) else {}


@dataclass
class Change:
    """One captured mutation of one item, in per-item stream order."""

    table: str
    key: dict[str, Any]
    ref: str
    seq: int
    ts: int
    op: str  # INSERT | MODIFY | REMOVE
    old: dict[str, Any] | None
    new: dict[str, Any] | None
    write_id: str | None = None  # None for REMOVE until attributed, or for unstamped writes
    deploy: str | None = None
    request: str | None = None
    reads: list[str] = field(default_factory=list)
    reads_overflow: bool = False
    relative: list[str] = field(default_factory=list)
    attribution: str = "stamp"  # stamp | exact | approx | none | trail
    # S3 objects: the version this change created (a delete marker's id for REMOVE)
    version: str | None = None
    principal: str | None = None  # set when attributed from CloudTrail

    @property
    def deleted_write_id(self) -> str | None:
        return stamp_of(self.old).get("w") if self.op == "REMOVE" else None

    def changed_attrs(self) -> set[str]:
        old = data_attrs(self.old) or {}
        new = data_attrs(self.new) or {}
        return {k for k in old.keys() | new.keys() if old.get(k, _MISSING) != new.get(k, _MISSING)}


class _Missing:
    def __repr__(self) -> str:
        return "<missing>"


_MISSING = _Missing()
MISSING = _MISSING


@dataclass
class Action:
    """One repair write. `expect` is the write id the item must currently carry (CAS);
    `expect_absent` means the item must not exist; both unset means unconditional."""

    kind: str  # UPDATE | PUT | DELETE
    table: str
    key: dict[str, Any]
    ref: str
    set_attrs: dict[str, Any] = field(default_factory=dict)
    remove_attrs: list[str] = field(default_factory=list)
    item: dict[str, Any] | None = None
    expect: str | None = None
    expect_absent: bool = False
    conditional: bool = True
    reason: str = ""
    # S3 objects: restore by server-side copy of `source_version` (content id `content`),
    # guarded with If-Match on `etag` (or If-None-Match: * when `expect_absent`)
    etag: str | None = None
    source_version: str | None = None
    content: str | None = None


@dataclass
class Escalation:
    kind: str  # DERIVED_CONFLICT | ITEM_CONFLICT | CONTAMINATED | LATE_CONFLICT | UNVERSIONED
    table: str
    key: dict[str, Any]
    ref: str
    detail: str = ""
    depth: int = 0


@dataclass
class Plan:
    plan_id: str
    selector: dict[str, Any]
    actions: list[Action] = field(default_factory=list)
    escalations: list[Escalation] = field(default_factory=list)
    stats: dict[str, Any] = field(default_factory=dict)

    def escalated_refs(self) -> set[str]:
        return {e.ref for e in self.escalations}
