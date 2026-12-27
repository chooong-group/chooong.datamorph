"""Wire v1 shapes and lossless JSON, backed by the generated Rust schemas."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from importlib.resources import files
from typing import Protocol, TypeGuard

import simplejson
from jsonschema import Draft202012Validator, TypeChecker, validators
from referencing import Registry
from referencing.jsonschema import DRAFT202012

type Json = None | bool | int | Decimal | str | list[Json] | dict[str, Json]
type JsonObject = dict[str, Json]

UINT32_MAX = (1 << 32) - 1
VERSION = "1"
DRAFT = "https://json-schema.org/draft/2020-12/schema"


class ErrorCode(StrEnum):
    INVALID_OUTPUT = "AI_INVALID_OUTPUT"
    SCHEMA_VIOLATION = "AI_SCHEMA_VIOLATION"
    BUSINESS_RULE = "AI_BUSINESS_RULE_VIOLATION"
    BUDGET = "AI_BUDGET_EXCEEDED"
    REFUSAL = "AI_MODEL_REFUSAL"
    TRUNCATED = "AI_OUTPUT_TRUNCATED"
    AMBIGUOUS = "AI_AMBIGUOUS_RESULT"
    SECURITY = "AI_SECURITY_VIOLATION"
    UNSUPPORTED = "AI_UNSUPPORTED_CAPABILITY"


class BadWire(ValueError):
    pass


class WireSize(ValueError):
    pass


def _object(pairs: list[tuple[str, Json]]) -> JsonObject:
    result: JsonObject = {}
    for key, value in pairs:
        if key in result:
            raise BadWire("Duplicate JSON member")
        result[key] = value
    return result


def decode(data: bytes | str) -> Json:
    try:
        # Decode bytes explicitly to rule out auto-detection of UTF-16/32.
        value: Json = simplejson.loads(
            data.decode("utf-8") if isinstance(data, bytes) else data,
            use_decimal=True,
            allow_nan=False,
            object_pairs_hook=_object,
        )
        return value
    except (ValueError, ArithmeticError, RecursionError):
        raise BadWire("Invalid JSON") from None


def encode(
    value: Json, maximum: int | None = None, *, sort_keys: bool = False
) -> bytes:
    encoder = simplejson.JSONEncoder(
        use_decimal=True,
        allow_nan=False,
        separators=(",", ":"),
        ensure_ascii=True,
        sort_keys=sort_keys,
    )
    if maximum is None:
        return encoder.encode(value).encode("ascii")
    data = bytearray()
    for part in encoder.iterencode(value):
        if len(part) > maximum - len(data):
            raise WireSize
        data.extend(part.encode("ascii"))
    return bytes(data)


def is_object(value: Json) -> TypeGuard[JsonObject]:
    return isinstance(value, dict)


def object_value(value: Json) -> JsonObject:
    if not is_object(value):
        raise BadWire("Expected a JSON object")
    return value


def u32(value: Json) -> int:
    if type(value) is not int or not 0 <= value <= UINT32_MAX:
        raise BadWire("Expected an unsigned 32-bit integer")
    return value


def _contract(name: str) -> JsonObject:
    resource = files("datamorph_pydantic_ai").joinpath("schemas", f"{name}.json")
    return object_value(decode(resource.read_bytes()))


_REQUEST = _contract("request")
_OPERATIONS = object_value(object_value(_REQUEST["$defs"])["Operation"])["enum"]
assert isinstance(_OPERATIONS, list)
OPERATIONS = frozenset(str(item) for item in _OPERATIONS)
_REQUEST_VALIDATOR = Draft202012Validator(_REQUEST, registry=Registry())
_RESPONSE_VALIDATOR = Draft202012Validator(_contract("response"), registry=Registry())


@dataclass(frozen=True, slots=True)
class Record:
    id: int
    input: JsonObject


@dataclass(frozen=True, slots=True)
class Invocation:
    batch_id: int
    operation: str
    schema: JsonObject
    records: tuple[Record, ...]

    @classmethod
    def load(cls, body: bytes) -> Invocation:
        value = object_value(decode(body))
        if not _REQUEST_VALIDATOR.is_valid(value):
            raise BadWire("Invalid request")
        operation, raw_records = value["operation"], value["records"]
        if not isinstance(operation, str) or not isinstance(raw_records, list):
            raise BadWire("Invalid invocation")
        records = tuple(
            Record(u32(row["id"]), object_value(row["input"]))
            for row in map(object_value, raw_records)
        )
        if len({row.id for row in records}) != len(records):
            raise BadWire("Duplicate record ID")
        return cls(
            u32(value["batch_id"]),
            operation,
            object_value(value["output_schema"]),
            records,
        )


@dataclass(frozen=True, slots=True)
class TokenUsage:
    input: int
    output: int

    def wire(self) -> JsonObject:
        return {"input_tokens": self.input, "output_tokens": self.output}


@dataclass(frozen=True, slots=True)
class Outcome:
    id: int
    result: JsonObject | ErrorCode
    usage: TokenUsage | None = None

    def wire(self) -> JsonObject:
        if isinstance(self.result, ErrorCode):
            return {"failure": {"id": self.id, "error": self.result.value}}
        return {"success": {"id": self.id, "output": self.result}}


def response(invocation: Invocation, outcomes: tuple[Outcome, ...]) -> JsonObject:
    counts = tuple(outcome.usage for outcome in outcomes if outcome.usage is not None)
    usage = None
    if len(counts) == len(outcomes):
        usage = TokenUsage(
            sum(item.input for item in counts), sum(item.output for item in counts)
        ).wire()
        u32(usage["input_tokens"])
        u32(usage["output_tokens"])
    rows: list[Json] = [outcome.wire() for outcome in outcomes]
    result: JsonObject = {
        "version": VERSION,
        "batch_id": invocation.batch_id,
        "usage": usage,
        "outcomes": rows,
    }
    if not _RESPONSE_VALIDATOR.is_valid(result):
        raise BadWire("Invalid response")
    return result


def _is_integer(checker: object, value: object) -> bool:
    return type(value) is int or (
        isinstance(value, Decimal)
        and value.is_finite()
        and value == value.to_integral_value()
    )


class ResultSchema(Protocol):
    def is_valid(self, instance: JsonObject) -> bool: ...


class _ResultValidatorFactory(Protocol):
    def __call__(
        self, schema: JsonObject, *, registry: Registry[JsonObject]
    ) -> ResultSchema: ...


class _ExtendValidator(Protocol):
    def __call__(
        self, validator: type[Draft202012Validator], *, type_checker: TypeChecker
    ) -> _ResultValidatorFactory: ...


_extend_validator: _ExtendValidator = validators.extend
_ResultValidator = _extend_validator(
    Draft202012Validator,
    type_checker=Draft202012Validator.TYPE_CHECKER.redefine("integer", _is_integer),
)


def validate_schema(schema: JsonObject) -> ResultSchema:
    if schema.get("$schema", DRAFT) != DRAFT:
        raise BadWire("Unsupported result dialect")
    Draft202012Validator.check_schema(schema)
    pending = [DRAFT202012.create_resource(schema)]
    while pending:
        resource = pending.pop()
        node = resource.contents
        if isinstance(node, dict):
            for key in ("$ref", "$dynamicRef"):
                reference = node.get(key)
                if isinstance(reference, str) and not reference.startswith("#"):
                    raise BadWire("External result schema reference")
        pending.extend(resource.subresources())
    return _ResultValidator(schema, registry=Registry())
