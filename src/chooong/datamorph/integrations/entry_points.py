"""Discover entry points without importing names from unapproved distributions."""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from importlib.metadata import EntryPoint, entry_points

from chooong.datamorph.core.plugin_api import ENTRY_POINT_GROUP, PluginRegistrationError


@dataclass(frozen=True, slots=True)
class PluginDistribution:
    """Installed distribution identity for a trusted entry point."""

    name: str
    version: str


def normalized_name(name: str) -> str:
    if re.fullmatch(r"[a-zA-Z0-9](?:[a-zA-Z0-9._-]*[a-zA-Z0-9])?", name) is None:
        raise PluginRegistrationError("invalid plugin distribution name")
    return re.sub(r"[-_.]+", "-", name).lower()


def approved_entries(
    occupied: set[str], allowed: frozenset[str], distributions: Mapping[str, str]
) -> tuple[tuple[EntryPoint, PluginDistribution], ...]:
    if not allowed:
        return ()
    if not distributions:
        raise PluginRegistrationError(
            "allowed_external_ids requires trusted_distributions with exact package versions"
        )
    trusted = {normalized_name(name): version for name, version in distributions.items()}
    if len(trusted) != len(distributions) or not all(
        isinstance(value, str) and value and not any(char.isspace() for char in value)
        for value in trusted.values()
    ):
        raise PluginRegistrationError("expected distinct distributions and exact package versions")
    approved: list[tuple[EntryPoint, PluginDistribution]] = []
    for entry in sorted(
        entry_points(group=ENTRY_POINT_GROUP), key=lambda candidate: candidate.name
    ):
        if entry.name not in allowed or entry.dist is None:
            continue
        name = normalized_name(entry.dist.name)
        if name not in trusted:
            continue
        version = entry.dist.version
        if version != trusted[name]:
            raise PluginRegistrationError(
                f"plugin {entry.name!r}: installed version of {name!r} is not approved"
            )
        if entry.name in occupied:
            raise PluginRegistrationError(f"plugin {entry.name!r}: duplicate registered ID")
        occupied.add(entry.name)
        approved.append((entry, PluginDistribution(name, version)))
    return tuple(approved)
