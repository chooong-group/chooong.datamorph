"""Immutable plugin registry and bundled registrations."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Self

from pydantic import BaseModel

from chooong.datamorph.core.errors import ErrorContext, ErrorOperation
from chooong.datamorph.core.plugin_api import (
    ExpressionPluginBase,
    PipelinePluginBase,
    Plugin,
    PluginManifest,
    PluginRegistrationError,
    PythonBatchPlugin,
    ResolvedStep,
    Step,
    StepValidationError,
    has_text,
    step_label,
)
from chooong.datamorph.integrations.entry_points import PluginDistribution, approved_entries
from chooong.datamorph.rust import PluginCatalog

if TYPE_CHECKING:
    from chooong.datamorph_specialized.edifact_directory import EdifactDirectory
    from chooong.datamorph_specialized.edifact_profiles import EdifactProfile


def register(candidate: object, announced: str | None = None) -> Plugin:
    if not isinstance(candidate, (ExpressionPluginBase, PipelinePluginBase, PythonBatchPlugin)):
        raise PluginRegistrationError(
            f"plugin {announced!r}: expected an ExpressionPlugin, PipelinePlugin "
            "or PythonBatchPlugin instance"
        )
    plugin: Plugin = candidate
    manifest = plugin.describe()
    if not isinstance(manifest, PluginManifest):
        raise PluginRegistrationError(f"plugin {announced!r}: expected a PluginManifest")
    try:
        plugin.validate_contract()
        if announced is not None and manifest.name != announced:
            raise ValueError(f"manifest.name {manifest.name!r} does not match the entry point ID")
    except (ValueError, TypeError) as exc:
        raise PluginRegistrationError(f"plugin {announced or manifest.name!r}: {exc}") from exc
    return plugin


@dataclass(frozen=True, slots=True, init=False)
class PluginRegistry:
    """Immutable registry snapshot. Approved plugins execute as trusted host code."""

    registered_plugins: Mapping[str, Plugin]
    origins: Mapping[str, PluginDistribution]
    _catalog: PluginCatalog = field(repr=False, compare=False)

    def __init__(
        self,
        plugins: Iterable[Plugin] = (),
        *,
        allowed_external_ids: Iterable[str] = (),
        trusted_distributions: Mapping[str, str] | None = None,
    ) -> None:
        if isinstance(allowed_external_ids, str):
            raise PluginRegistrationError("allowed_external_ids must be a collection of IDs")
        allowed = frozenset(allowed_external_ids)
        if not all(has_text(name) for name in allowed):
            raise PluginRegistrationError("allowed_external_ids must contain non-empty IDs")
        catalog = PluginCatalog()
        for candidate in tuple(plugins):
            plugin = register(candidate)
            name = plugin.describe().name
            if not catalog.register(name.encode("utf-8", "surrogatepass"), plugin):
                raise PluginRegistrationError(f"plugin {name!r}: duplicate registered ID")

        origins: dict[str, PluginDistribution] = {}
        occupied = {name.decode("utf-8", "surrogatepass") for name in catalog.ids()}
        for entry, origin in approved_entries(occupied, allowed, trusted_distributions or {}):
            try:
                candidate_object: object = entry.load()
            except Exception as exc:
                raise PluginRegistrationError(
                    f"plugin {entry.name!r}: entry point load failed"
                ) from exc
            plugin = register(candidate_object, entry.name)
            if not catalog.register(entry.name.encode("utf-8", "surrogatepass"), plugin):
                raise PluginRegistrationError(f"plugin {entry.name!r}: duplicate registered ID")
            origins[entry.name] = origin

        registered = {
            name.decode("utf-8", "surrogatepass"): plugin for name, plugin in catalog.seal()
        }
        object.__setattr__(self, "registered_plugins", MappingProxyType(registered))
        object.__setattr__(self, "origins", MappingProxyType(origins))
        object.__setattr__(self, "_catalog", catalog)

    @classmethod
    def with_core(
        cls,
        *,
        allowed_external_ids: Iterable[str] = (),
        trusted_distributions: Mapping[str, str] | None = None,
        pseudonymization_key: bytes | None = None,
        edifact_directory: EdifactDirectory | None = None,
        edifact_profile: EdifactProfile | None = None,
    ) -> Self:
        """Build a snapshot of bundled plugins and explicitly approved entry points."""
        from chooong.datamorph.plugins.builtin import BUNDLED_PLUGINS

        plugins: tuple[Plugin, ...] = BUNDLED_PLUGINS
        if pseudonymization_key is not None:
            from chooong.datamorph.plugins.privacy import pseudonymize_plugin

            plugins = (*plugins, pseudonymize_plugin(pseudonymization_key))
        if edifact_directory is not None:
            from chooong.datamorph_specialized.edifact_pipeline import edifact_plugins

            plugins = (*plugins, *edifact_plugins(edifact_directory, edifact_profile))
        elif edifact_profile is not None:
            raise PluginRegistrationError("an EDIFACT profile requires an EDIFACT directory")
        return cls(
            plugins,
            allowed_external_ids=allowed_external_ids,
            trusted_distributions=trusted_distributions,
        )

    @property
    def plugin_ids(self) -> tuple[str, ...]:
        return tuple(sorted(self.registered_plugins))

    def manifest(self, plugin_id: str) -> PluginManifest[BaseModel]:
        """Return the versioned contract and advertised execution capabilities."""
        plugin = self._catalog.get(plugin_id.encode("utf-8", "surrogatepass"))
        if plugin is None:
            raise KeyError(plugin_id)
        return plugin.describe()

    def distribution(self, plugin_id: str) -> PluginDistribution | None:
        """Return the approved entry-point origin, or None for explicit registrations."""
        if plugin_id not in self.registered_plugins:
            raise KeyError(plugin_id)
        return self.origins.get(plugin_id)

    def resolve(self, step: Step) -> ResolvedStep:
        """Validate plugin-specific fields and bind a step without executing data."""
        step = Step.model_validate(step)
        plugin = self._catalog.get(step.plugin.encode("utf-8", "surrogatepass"))
        if plugin is None:
            raise StepValidationError(
                f"{step_label(step.id, step.plugin)}: unknown plugin",
                context=ErrorContext(
                    ErrorOperation.COMPILE,
                    step_id=step.id,
                    plugin_id=step.plugin,
                    config_path=("plugin",),
                ),
            )
        return plugin.resolve_plugin(step)
