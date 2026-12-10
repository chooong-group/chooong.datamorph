"""Discovery of explicitly approved external plugin entry points."""

from importlib.metadata import EntryPoint, entry_points

from chooong.datamorph.core.plugin_api import ENTRY_POINT_GROUP, PluginRegistrationError


def approved_entries(occupied: set[str], allowed: frozenset[str]) -> tuple[EntryPoint, ...]:
    if not allowed:
        return ()
    approved = tuple(
        entry for entry in entry_points(group=ENTRY_POINT_GROUP) if entry.name in allowed
    )
    for entry in approved:
        if entry.name in occupied:
            raise PluginRegistrationError(f"plugin {entry.name!r}: duplicate registered ID")
        occupied.add(entry.name)
    return approved
