"""Discover entry points without importing names from unapproved distributions."""

from collections.abc import Mapping
from dataclasses import dataclass
from importlib.metadata import EntryPoint, entry_points

from chooong.datamorph.core.plugin_api import ENTRY_POINT_GROUP, PluginRegistrationError
from chooong.datamorph.rust import EntryPointAdmission


@dataclass(frozen=True, slots=True)
class PluginDistribution:
    """Installed distribution identity for a trusted entry point."""

    name: str
    version: str


def approved_entries(
    occupied: set[str], allowed: frozenset[str], distributions: Mapping[str, str]
) -> tuple[tuple[EntryPoint, PluginDistribution], ...]:
    if not allowed:
        return ()
    try:
        policy = EntryPointAdmission(
            occupied,
            [
                (name, version if isinstance(version, str) else None)
                for name, version in distributions.items()
            ],
            allowed,
        )
        approved: list[tuple[EntryPoint, PluginDistribution]] = []
        for entry in sorted(
            entry_points(group=ENTRY_POINT_GROUP), key=lambda candidate: candidate.name
        ):
            if entry.name not in allowed or entry.dist is None:
                continue
            name = policy.trusted_name(entry.dist.name)
            if name is None:
                continue
            try:
                version: str | None = entry.dist.version
            except KeyError:
                version = None
            approved_version = policy.approve(entry.name, name, version)
            approved.append((entry, PluginDistribution(name, approved_version)))
    except ValueError as exc:
        raise PluginRegistrationError(str(exc)) from exc
    return tuple(approved)
