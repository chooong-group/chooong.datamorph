"""Catalog of bundled plugins."""

from chooong.datamorph.plugins.cast import PLUGINS as CAST_PLUGINS
from chooong.datamorph.plugins.columns.projection import PLUGINS as PROJECTION_PLUGINS
from chooong.datamorph.plugins.columns.structure import PLUGINS as STRUCTURE_PLUGINS
from chooong.datamorph.plugins.conditional import PLUGINS as CONDITIONAL_PLUGINS
from chooong.datamorph.plugins.date.calendar import PLUGINS as CALENDAR_PLUGINS
from chooong.datamorph.plugins.date.convert import PLUGINS as CALENDAR_CONVERSION_PLUGINS
from chooong.datamorph.plugins.date.timezone import PLUGINS as TIMEZONE_PLUGINS
from chooong.datamorph.plugins.mapping.lookup import PLUGINS as MAPPING_PLUGINS
from chooong.datamorph.plugins.money.amount import PLUGINS as MONEY_PLUGINS
from chooong.datamorph.plugins.money.currency import PLUGINS as CURRENCY_PLUGINS
from chooong.datamorph.plugins.nulls import PLUGINS as NULLS_PLUGINS
from chooong.datamorph.plugins.number.decimal import PLUGINS as NUMBER_PLUGINS
from chooong.datamorph.plugins.reference import PLUGINS as REFERENCE_PLUGINS
from chooong.datamorph.plugins.text.transform import PLUGINS as TEXT_PLUGINS
from chooong.datamorph.plugins.validate.rules import PLUGINS as VALIDATE_PLUGINS

BUNDLED_PLUGINS = (
    *CAST_PLUGINS,
    *PROJECTION_PLUGINS,
    *STRUCTURE_PLUGINS,
    *CONDITIONAL_PLUGINS,
    *CALENDAR_PLUGINS,
    *CALENDAR_CONVERSION_PLUGINS,
    *TIMEZONE_PLUGINS,
    *MAPPING_PLUGINS,
    *MONEY_PLUGINS,
    *CURRENCY_PLUGINS,
    *NULLS_PLUGINS,
    *NUMBER_PLUGINS,
    *TEXT_PLUGINS,
    *VALIDATE_PLUGINS,
    *REFERENCE_PLUGINS,
)
