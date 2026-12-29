"""JSON command-line adapter for the public DataMorph API."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from enum import IntEnum
from importlib.metadata import version
from pathlib import Path
from typing import Final, Never

from chooong.datamorph import (
    ConfigurationError,
    DataMorphError,
    ErrorContext,
    ErrorOperation,
    ExecutionPlan,
    FileSystemPolicy,
    NativeExecutionPlan,
    PartialPublicationError,
    PathPolicyError,
    Pipeline,
    PipelineAbort,
    PipelineConfig,
    PublicationError,
    ResourceLimitError,
    RunInterrupted,
    cancel_on_sigterm,
    cleanup_workspaces,
    recover_publication,
)
from chooong.datamorph.core.errors import ConfigPath, file_errors
from chooong.datamorph.plugins import PluginDistribution, PluginRegistry
from chooong.datamorph.rust import (
    ConfigurationFileLimit,
    InvalidConfigurationFile,
    parse_distribution_pins,
    read_configuration_file,
)
from chooong.datamorph_specialized.edifact_directory import DirectoryError, load_directory

_DAY_SECONDS: Final = 86400


class Exit(IntEnum):
    OK = 0
    FAILED = 1
    CONFIGURATION = 2
    REJECTED = 3
    PUBLICATION = 4
    INTERRUPTED = 130
    TERMINATED = 143


@dataclass(frozen=True, slots=True)
class Failure:
    code: str
    message: str
    operation: str | None = None
    record_index: int | None = None
    field: str | None = None
    step_id: str | None = None
    plugin_id: str | None = None
    path: Path | None = None
    published_output: Path | None = None
    config_path: ConfigPath | None = None


class UsageError(ValueError):
    """Arguments do not match a public command."""


class Parser(argparse.ArgumentParser):
    def error(self, message: str) -> Never:
        # argparse's message can contain the complete unrecognized argument.
        raise UsageError("invalid arguments; use --help for the command syntax")


class Arguments(argparse.Namespace):
    prefer_native: bool
    handler: Callable[[Arguments], object]
    config: Path
    diagnostic_key_file: Path | None
    pseudonymization_key_file: Path | None
    edifact_archive: Path | None
    edifact_version: str
    allow_plugin: list[str]
    trust_distribution: list[str]
    source_root: list[Path]
    output_root: list[Path]
    scratch_root: list[Path]
    plugin_id: str
    parent: Path
    min_age_seconds: int
    manifest: Path


def _read_file(path: Path, *, key: bool = False) -> bytes:
    with file_errors(ErrorOperation.CONFIGURE, path):
        try:
            return read_configuration_file(path, key)
        except ConfigurationFileLimit as exc:
            raise ResourceLimitError(str(exc)) from None
        except InvalidConfigurationFile as exc:
            raise ConfigurationError(str(exc)) from None


def _read_key(path: Path | None) -> bytes | None:
    if path is None:
        return None
    return _read_file(path, key=True)


def _trusted_distributions(specifications: Sequence[str]) -> dict[str, str]:
    try:
        pins = parse_distribution_pins(
            [specification.encode("utf-8", "surrogatepass") for specification in specifications]
        )
    except ValueError as exc:
        raise ConfigurationError(str(exc)) from None
    return {
        name.decode("utf-8", "surrogatepass"): pinned.decode("utf-8", "surrogatepass")
        for name, pinned in pins
    }


def _registry(args: Arguments) -> PluginRegistry:
    directory = (
        load_directory(args.edifact_archive, version=args.edifact_version)
        if args.edifact_archive is not None
        else None
    )
    return PluginRegistry.with_core(
        allowed_external_ids=args.allow_plugin,
        trusted_distributions=_trusted_distributions(args.trust_distribution),
        pseudonymization_key=_read_key(args.pseudonymization_key_file),
        edifact_directory=directory,
    )


def _pipeline(args: Arguments) -> Pipeline:
    filesystem = None
    if args.source_root or args.output_root or args.scratch_root:
        with file_errors(ErrorOperation.CONFIGURE):
            try:
                filesystem = FileSystemPolicy(
                    tuple(args.source_root), tuple(args.output_root), tuple(args.scratch_root)
                )
            except PathPolicyError as exc:
                exc.context = ErrorContext(ErrorOperation.CONFIGURE)
                raise
    config = PipelineConfig.from_json(_read_file(args.config))
    return Pipeline(
        config,
        _registry(args),
        filesystem=filesystem,
        diagnostic_key=_read_key(args.diagnostic_key_file),
    )


def _compile(args: Arguments) -> ExecutionPlan | NativeExecutionPlan:
    pipeline = _pipeline(args)
    if args.prefer_native and pipeline._supports_native_plugins():
        return pipeline.compile_native()
    return pipeline.compile()


def _run(args: Arguments) -> object:
    report = _compile(args).run()
    return {
        "input_rows": report.input_rows,
        "output_rows": report.output_rows,
        "rejected_rows": report.rejected_rows,
        "duplicate_rows_removed": report.duplicate_rows_removed,
        "error_count": report.error_count,
        "error_counts_by_code": dict(report.error_counts_by_code),
        "output_file": report.output_file,
        "error_file": report.error_file,
        "manifest_file": report.manifest_file,
    }


def _validate(args: Arguments) -> object:
    plan = _compile(args)
    return {
        "valid": True,
        "output_schema": {name: str(dtype) for name, dtype in plan.output_schema.items()},
    }


def _explain(args: Arguments) -> object:
    return {"plan": _compile(args).explain()}


def _plugins_list(args: Arguments) -> object:
    return {"plugins": _registry(args).plugin_ids}


def _plugins_inspect(args: Arguments) -> object:
    registry = _registry(args)
    try:
        manifest = registry.manifest(args.plugin_id)
    except KeyError:
        raise ConfigurationError("plugin is not registered") from None
    return {
        "id": manifest.name,
        "api_version": manifest.api_version,
        "kind": manifest.kind,
        "backend": manifest.backend,
        "input_roles": manifest.input_roles,
        "input_dtypes": {item.role: str(item.dtype) for item in manifest.input_dtypes},
        "streamable": manifest.streamable,
        "deterministic": manifest.deterministic,
        "row_preserving": manifest.row_preserving,
        "emits_issues": manifest.emits_issues,
        "distribution": registry.distribution(args.plugin_id),
        "parameters_schema": manifest.params_model.model_json_schema(),
    }


def _schema(args: Arguments) -> object:
    return PipelineConfig.model_json_schema()


def _cleanup(args: Arguments) -> object:
    if os.name != "posix" or args.min_age_seconds < 0:
        raise ConfigurationError("cleanup requires POSIX and a nonnegative minimum age")
    return {"removed": cleanup_workspaces(args.parent, min_age_seconds=args.min_age_seconds)}


def _recover(args: Arguments) -> object:
    if os.name != "posix":
        raise ConfigurationError("recovery requires POSIX")
    return recover_publication(args.manifest).model_dump(mode="json")


def _version(args: Arguments) -> object:
    return {"version": version("chooong.datamorph")}


def _plugin_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--allow-plugin", action="append", default=[], metavar="ID")
    parser.add_argument(
        "--trust-distribution", action="append", default=[], metavar="NAME==VERSION"
    )
    parser.add_argument("--pseudonymization-key-file", type=Path)
    parser.add_argument("--edifact-archive", type=Path)
    parser.add_argument("--edifact-version", default="96A")


def _parser() -> Parser:
    parser = Parser(prog="datamorph", description="Validate and run local file pipelines.")
    commands = parser.add_subparsers(required=True)
    for name, handler in (("run", _run), ("validate", _validate), ("explain", _explain)):
        command = commands.add_parser(name)
        command.add_argument("config", type=Path)
        command.add_argument("--diagnostic-key-file", type=Path)
        command.add_argument("--source-root", type=Path, action="append", default=[])
        command.add_argument("--output-root", type=Path, action="append", default=[])
        command.add_argument("--scratch-root", type=Path, action="append", default=[])
        _plugin_options(command)
        command.set_defaults(handler=handler)
    plugins = commands.add_parser("plugins").add_subparsers(required=True)
    listing = plugins.add_parser("list")
    inspecting = plugins.add_parser("inspect")
    _plugin_options(listing)
    _plugin_options(inspecting)
    listing.set_defaults(handler=_plugins_list)
    inspecting.add_argument("plugin_id")
    inspecting.set_defaults(handler=_plugins_inspect)
    commands.add_parser("schema").set_defaults(handler=_schema)
    cleanup = commands.add_parser("cleanup")
    cleanup.add_argument("parent", type=Path)
    cleanup.add_argument("--min-age-seconds", type=int, default=_DAY_SECONDS)
    cleanup.set_defaults(handler=_cleanup)
    recover = commands.add_parser("recover")
    recover.add_argument("manifest", type=Path)
    recover.set_defaults(handler=_recover)
    commands.add_parser("version").set_defaults(handler=_version)
    return parser


def _encode(value: object) -> object:
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, (Failure, PluginDistribution)):
        return asdict(value)
    raise TypeError(f"unsupported JSON output type: {type(value).__name__}")


def _failure(exc: DataMorphError, status: Exit) -> Failure:
    context = exc.context
    return Failure(
        exc.code,
        {
            Exit.REJECTED: "a pipeline rule rejected the run",
            Exit.CONFIGURATION: "the configuration or command could not be used",
            Exit.PUBLICATION: "publication or recovery failed",
            Exit.FAILED: "a DataMorph operation failed",
        }[status],
        context.operation if context is not None else None,
        exc.record_index,
        exc.field,
        context.step_id if context is not None else None,
        context.plugin_id if context is not None else None,
        context.path if context is not None else None,
        exc.output_file if isinstance(exc, PartialPublicationError) else None,
        context.config_path if context is not None else None,
    )


def _exit_status(exc: DataMorphError, command: Callable[[Arguments], object]) -> Exit:
    if isinstance(exc, PipelineAbort):
        return Exit.REJECTED
    if isinstance(exc, PublicationError):
        return Exit.PUBLICATION
    if (
        isinstance(exc, ConfigurationError)
        or (exc.context is not None and exc.context.operation is ErrorOperation.CONFIGURE)
        or command in (_validate, _explain, _plugins_inspect)
    ):
        return Exit.CONFIGURATION
    return Exit.FAILED


def _execute(args: Arguments) -> tuple[Exit, object]:
    try:
        with cancel_on_sigterm():
            return Exit.OK, args.handler(args)
    except RunInterrupted:
        return Exit.TERMINATED, Failure("INTERRUPTED", "received SIGTERM")
    except KeyboardInterrupt:
        return Exit.INTERRUPTED, Failure("INTERRUPTED", "received keyboard interrupt")
    except DataMorphError as exc:
        status = _exit_status(exc, args.handler)
        return status, _failure(exc, status)
    except DirectoryError as exc:
        return Exit.CONFIGURATION, Failure(exc.code, "the EDIFACT directory could not be loaded")
    except OSError:
        return Exit.FAILED, Failure("IO_ERROR", "local file operation failed")


def _main(argv: Sequence[str] | None, *, prefer_native: bool) -> int:
    result: object
    try:
        args = _parser().parse_args(argv, namespace=Arguments(prefer_native=prefer_native))
    except UsageError as exc:
        status, result = Exit.CONFIGURATION, Failure("USAGE_ERROR", str(exc))
    else:
        status, result = _execute(args)
    stream = sys.stdout if status == Exit.OK else sys.stderr
    output = result if status == Exit.OK else {"error": result}
    json.dump(output, stream, default=_encode, allow_nan=False)
    stream.write("\n")
    return status


def main(argv: Sequence[str] | None = None) -> int:
    """Write one JSON document and return the documented exit code."""
    return _main(argv, prefer_native=False)


def _native_main() -> int:
    return _main(None, prefer_native=True)
