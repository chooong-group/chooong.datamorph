"""Immutable plugin registry and bundled registrations."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Self

from chooong.datamorph.core.plugin_api import (
    PluginManifest,
    PluginRegistrationError,
    PythonBatchPlugin,
    ResolvedStep,
    Step,
    StepValidationError,
    _context,
    _ExpressionPlugin,
    _has_text,
    _PipelinePlugin,
    _Plugin,
)
from chooong.datamorph.integrations.entry_points import approved_entries


def _register(candidate: object, announced: str | None = None) -> _Plugin:
    if not isinstance(candidate, (_ExpressionPlugin, _PipelinePlugin, PythonBatchPlugin)):
        raise PluginRegistrationError(
            f"plugin {announced!r}: expected an ExpressionPlugin, PipelinePlugin "
            "or PythonBatchPlugin instance"
        )
    plugin: _Plugin = candidate
    manifest = plugin._manifest()
    if not isinstance(manifest, PluginManifest):
        raise PluginRegistrationError(f"plugin {announced!r}: expected a PluginManifest")
    try:
        plugin._check()
        if announced is not None and manifest.name != announced:
            raise ValueError(f"manifest.name {manifest.name!r} does not match the entry point ID")
    except (ValueError, TypeError) as exc:
        raise PluginRegistrationError(f"plugin {announced or manifest.name!r}: {exc}") from exc
    return plugin


@dataclass(frozen=True, slots=True, init=False)
class PluginRegistry:
    """Immutable registry snapshot. Approved plugins execute as trusted host code."""

    _plugins: Mapping[str, _Plugin]

    def __init__(
        self,
        plugins: Iterable[_Plugin] = (),
        *,
        allowed_external_ids: Iterable[str] = (),
    ) -> None:
        if isinstance(allowed_external_ids, str):
            raise PluginRegistrationError("allowed_external_ids must be a collection of IDs")
        allowed = frozenset(allowed_external_ids)
        if not all(_has_text(name) for name in allowed):
            raise PluginRegistrationError("allowed_external_ids must contain non-empty IDs")
        registered: dict[str, _Plugin] = {}
        for candidate in tuple(plugins):
            plugin = _register(candidate)
            name = plugin._manifest().name
            if name in registered:
                raise PluginRegistrationError(f"plugin {name!r}: duplicate registered ID")
            registered[name] = plugin

        for entry in approved_entries(set(registered), allowed):
            try:
                candidate_object: object = entry.load()
            except Exception as exc:
                raise PluginRegistrationError(
                    f"plugin {entry.name!r}: entry point load failed"
                ) from exc
            registered[entry.name] = _register(candidate_object, entry.name)

        object.__setattr__(self, "_plugins", MappingProxyType(registered))

    @classmethod
    def with_core(
        cls,
        *,
        allowed_external_ids: Iterable[str] = (),
        pseudonymization_key: bytes | None = None,
    ) -> Self:
        """Build a snapshot of bundled plugins and explicitly approved entry points."""
        from chooong.datamorph.plugins.builtin import BUNDLED_PLUGINS

        plugins: tuple[_Plugin, ...] = BUNDLED_PLUGINS
        if pseudonymization_key is not None:
            from chooong.datamorph.plugins.privacy import _pseudonymize_plugin

            plugins = (*plugins, _pseudonymize_plugin(pseudonymization_key))
        return cls(plugins, allowed_external_ids=allowed_external_ids)

    @property
    def plugin_ids(self) -> tuple[str, ...]:
        return tuple(sorted(self._plugins))

    def resolve(self, step: Step) -> ResolvedStep:
        """Validate plugin-specific fields and bind a step without executing data."""
        step = Step.model_validate(step)
        plugin = self._plugins.get(step.plugin)
        if plugin is None:
            raise StepValidationError(f"{_context(step.id, step.plugin)}: unknown plugin")
        return plugin._resolve(step)
