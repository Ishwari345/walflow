"""Convert pgoutput text values into JSON-friendly Python values.

pgoutput (proto v1) sends every column as the *text* form of the value. We map
the common built-in types to native JSON types and deliberately leave the rest
as strings so nothing is ever silently corrupted:

* ``numeric``  -> string   (JSON numbers are doubles; money must not lose precision)
* ``bytea``    -> hex string like ``\\x0102``
* timestamps / dates / intervals / uuid / arrays / enums -> as Postgres printed them
* ``json`` / ``jsonb`` -> parsed into objects
"""

from __future__ import annotations

from typing import Any

import orjson

# Built-in type OIDs (stable across Postgres versions, see pg_type.dat).
BOOL, BYTEA, INT8, INT2, INT4 = 16, 17, 20, 21, 23
TEXT, JSON, FLOAT4, FLOAT8 = 25, 114, 700, 701
VARCHAR, DATE, TIME, TIMESTAMP, TIMESTAMPTZ = 1043, 1082, 1083, 1114, 1184
NUMERIC, UUID, JSONB, OID = 1700, 2950, 3802, 26

TYPE_NAMES: dict[int, str] = {
    BOOL: "boolean", BYTEA: "bytea", INT8: "bigint", INT2: "smallint", INT4: "integer",
    TEXT: "text", JSON: "json", FLOAT4: "real", FLOAT8: "double precision",
    1042: "char", VARCHAR: "varchar", DATE: "date", TIME: "time",
    TIMESTAMP: "timestamp", TIMESTAMPTZ: "timestamptz", 1186: "interval",
    NUMERIC: "numeric", UUID: "uuid", JSONB: "jsonb", OID: "oid", 18: "char1", 19: "name",
    1700 + 0: "numeric",
}  # fmt: skip

_INT_OIDS = {INT2, INT4, INT8, OID}
_FLOAT_OIDS = {FLOAT4, FLOAT8}
_JSON_OIDS = {JSON, JSONB}


def type_name(oid: int) -> str:
    return TYPE_NAMES.get(oid, f"oid:{oid}")


def decode_value(type_oid: int, text: str) -> Any:
    """Decode one text-format column value."""
    if type_oid in _INT_OIDS:
        return int(text)
    if type_oid == BOOL:
        return text == "t"
    if type_oid in _FLOAT_OIDS:
        try:
            value = float(text)
        except ValueError:
            return text
        # NaN / +-Infinity are not representable in JSON: keep Postgres' spelling.
        if value != value or value in (float("inf"), float("-inf")):
            return text
        return value
    if type_oid in _JSON_OIDS:
        try:
            return orjson.loads(text)
        except orjson.JSONDecodeError:
            return text
    return text
