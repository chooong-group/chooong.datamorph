"""Pipeline extraction and transformation using a host-provisioned directory."""

from collections.abc import Callable, Iterator
from dataclasses import replace
from functools import partial
from typing import Annotated, Final

import polars as pl
from pydantic import Field

from chooong.datamorph.plugins import (
    BatchInput,
    BatchIssue,
    BatchResult,
    PluginBackend,
    PythonBatchPlugin,
)
from chooong.datamorph_specialized.common import Params, manifest
from chooong.datamorph_specialized.edifact import (
    EdifactCode,
    EdifactError,
    FunctionalGroup,
    Interchange,
    Message,
    Segment,
    read_interchanges,
    serialize_interchange,
)
from chooong.datamorph_specialized.edifact_directory import (
    DirectoryCode,
    DirectoryError,
    EdifactDirectory,
)
from chooong.datamorph_specialized.edifact_profiles import Code, EdifactProfile, FieldRef

_MESSAGE: Final = "message"
_MAX_MESSAGE_BYTES: Final = 64 * 1024
_PYTHON_CHUNK_ROWS: Final = 128
_LIST_OUTPUT: Final = pl.List(pl.String())
_TEXT_OUTPUT: Final = pl.String()
_ISSUES: Final = (
    BatchIssue(EdifactCode.SYNTAX, "EDIFACT message has invalid syntax or envelope"),
    BatchIssue(EdifactCode.PROFILE, "EDIFACT interchange syntax is unsupported"),
    BatchIssue(EdifactCode.LIMIT, "EDIFACT interchange exceeds its resource limit"),
    BatchIssue(DirectoryCode.VERSION, "EDIFACT message uses an unsupported directory"),
    BatchIssue(DirectoryCode.MESSAGE, "EDIFACT message type is unsupported"),
    BatchIssue(DirectoryCode.STRUCTURE, "EDIFACT message has an invalid segment structure"),
    BatchIssue(DirectoryCode.FIELD, "EDIFACT message contains a malformed field"),
    BatchIssue(DirectoryCode.CODE, "EDIFACT code is absent from the applicable code list"),
    BatchIssue(DirectoryCode.DATE, "EDIFACT message contains an invalid date or time"),
    BatchIssue(DirectoryCode.TOTAL, "EDIFACT control total disagrees with the message"),
    BatchIssue(DirectoryCode.MESSAGE_RULE, "EDIFACT message violates a directory message rule"),
    BatchIssue(DirectoryCode.PROFILE, "EDIFACT message does not match the configured profile"),
    BatchIssue(DirectoryCode.RULE, "EDIFACT message violates a profile rule"),
    BatchIssue(DirectoryCode.LIMIT, "EDIFACT message exceeds the directory validation limit"),
)


class DocumentParams(Params):
    max_message_bytes: Annotated[int, Field(ge=1, le=_MAX_MESSAGE_BYTES)] = _MAX_MESSAGE_BYTES


class ExtractParams(DocumentParams):
    field: FieldRef


class Replacement(Params):
    field: FieldRef
    value: Code


class TransformParams(DocumentParams):
    replacements: Annotated[
        tuple[Replacement, ...], Field(strict=False, min_length=1, max_length=32)
    ]


def _messages(document: Interchange) -> Iterator[Message]:
    for entry in document.entries:
        if isinstance(entry, FunctionalGroup):
            yield from entry.messages
        else:
            yield entry


def _extract(documents: tuple[Interchange, ...], params: ExtractParams) -> list[str]:
    return [
        value
        for document in documents
        for message in _messages(document)
        for value in params.field.values(message)
    ]


def _replace_field(segment: Segment, rule: Replacement) -> Segment:
    ref = rule.field
    if segment.tag != ref.segment or ref.element > len(segment.elements):
        return segment
    element, component = ref.element - 1, ref.component - 1
    original = segment.elements[element]
    changed = tuple(
        (*components[:component], rule.value, *components[component + 1 :])
        if ref.select(components) is not None
        else components
        for components in original
    )
    if changed == original:
        return segment
    return replace(
        segment, elements=(*segment.elements[:element], changed, *segment.elements[element + 1 :])
    )


def _replace_fields(message: Message, rules: tuple[Replacement, ...]) -> Message:
    body = message.body
    for rule in rules:
        body = tuple(_replace_field(segment, rule) for segment in body)
    return replace(message, body=body)


def _transform_document(document: Interchange, rules: tuple[Replacement, ...]) -> Interchange:
    entries = tuple(
        replace(
            entry, messages=tuple(_replace_fields(message, rules) for message in entry.messages)
        )
        if isinstance(entry, FunctionalGroup)
        else _replace_fields(entry, rules)
        for entry in document.entries
    )
    return replace(document, entries=entries)


def _transform(
    documents: tuple[Interchange, ...],
    params: TransformParams,
    *,
    directory: EdifactDirectory,
    profile: EdifactProfile | None,
) -> str:
    remaining = params.max_message_bytes
    chunks: list[str] = []
    for document in documents:
        for chunk in serialize_interchange(_transform_document(document, params.replacements)):
            remaining -= len(chunk.encode("utf-8"))
            if remaining < 0:
                raise EdifactError(EdifactCode.LIMIT)
            chunks.append(chunk)
    output = "".join(chunks)
    for document in read_interchanges((output,)):
        directory.validate(document, profile=profile)
    return output


def _batch[Config: DocumentParams, Value: (str, list[str])](
    batch: BatchInput,
    params: Config,
    *,
    directory: EdifactDirectory,
    profile: EdifactProfile | None,
    operation: Callable[[tuple[Interchange, ...], Config], Value],
    dtype: pl.DataType,
) -> BatchResult:
    messages = batch.frame[_MESSAGE]
    oversized = (messages.str.len_bytes() > params.max_message_bytes).fill_null(False)
    messages = messages.set(oversized, None)
    values = pl.Series(dtype=dtype)
    failures: list[EdifactCode | DirectoryCode | None] = []
    for offset in range(0, len(messages), _PYTHON_CHUNK_ROWS):
        chunk: list[Value | None] = []
        for wire, exceeds_limit in zip(
            messages.slice(offset, _PYTHON_CHUNK_ROWS),
            oversized.slice(offset, _PYTHON_CHUNK_ROWS),
            strict=True,
        ):
            try:
                if exceeds_limit:
                    raise EdifactError(EdifactCode.LIMIT)
                value: Value | None = None
                if wire is not None:
                    documents = tuple(read_interchanges((wire,), preserve_layout=True))
                    if not documents:
                        raise EdifactError(EdifactCode.SYNTAX)
                    for document in documents:
                        directory.validate(document, profile=profile)
                    value = operation(documents, params)
                chunk.append(value)
                failures.append(None)
            except (EdifactError, DirectoryError) as error:
                chunk.append(None)
                failures.append(error.code)
        values.append(pl.Series(chunk, dtype=dtype))
    masks = tuple(
        pl.Series([code == issue.code for code in failures], dtype=pl.Boolean())
        for issue in _ISSUES
    )
    return BatchResult(batch.row_ids, values, masks)


def edifact_plugins(
    directory: EdifactDirectory, profile: EdifactProfile | None = None
) -> tuple[PythonBatchPlugin[ExtractParams], PythonBatchPlugin[TransformParams]]:
    if profile is not None:
        directory.check_profile(profile)
    return (
        PythonBatchPlugin(
            manifest(
                "industry.edifact.extract",
                ExtractParams,
                (_MESSAGE,),
                pl.String(),
                backend=PluginBackend.PYTHON_BATCH,
            ),
            _LIST_OUTPUT,
            partial(
                _batch, directory=directory, profile=profile, operation=_extract, dtype=_LIST_OUTPUT
            ),
            _ISSUES,
        ),
        PythonBatchPlugin(
            manifest(
                "industry.edifact.transform",
                TransformParams,
                (_MESSAGE,),
                pl.String(),
                backend=PluginBackend.PYTHON_BATCH,
            ),
            _TEXT_OUTPUT,
            partial(
                _batch,
                directory=directory,
                profile=profile,
                operation=partial(_transform, directory=directory, profile=profile),
                dtype=_TEXT_OUTPUT,
            ),
            _ISSUES,
        ),
    )
