"""Catalog of bundled plugins."""

from chooong.datamorph.plugins.cast import PLUGINS as CAST_PLUGINS
from chooong.datamorph.plugins.columns.projection import PLUGINS as PROJECTION_PLUGINS
from chooong.datamorph.plugins.columns.structure import PLUGINS as STRUCTURE_PLUGINS
from chooong.datamorph.plugins.conditional import PLUGINS as CONDITIONAL_PLUGINS
from chooong.datamorph.plugins.contact import PLUGINS as CONTACT_PLUGINS
from chooong.datamorph.plugins.country import PLUGINS as COUNTRY_PLUGINS
from chooong.datamorph.plugins.date.calendar import PLUGINS as CALENDAR_PLUGINS
from chooong.datamorph.plugins.date.convert import PLUGINS as CALENDAR_CONVERSION_PLUGINS
from chooong.datamorph.plugins.date.timezone import PLUGINS as TIMEZONE_PLUGINS
from chooong.datamorph.plugins.mapping.lookup import PLUGINS as MAPPING_PLUGINS
from chooong.datamorph.plugins.math import PLUGINS as MATH_PLUGINS
from chooong.datamorph.plugins.money.amount import PLUGINS as MONEY_PLUGINS
from chooong.datamorph.plugins.money.currency import PLUGINS as CURRENCY_PLUGINS
from chooong.datamorph.plugins.money.exchange import PLUGINS as EXCHANGE_PLUGINS
from chooong.datamorph.plugins.nulls import PLUGINS as NULLS_PLUGINS
from chooong.datamorph.plugins.number.decimal import PLUGINS as NUMBER_PLUGINS
from chooong.datamorph.plugins.privacy import PLUGINS as PRIVACY_PLUGINS
from chooong.datamorph.plugins.records import PLUGINS as RECORDS_PLUGINS
from chooong.datamorph.plugins.reference import PLUGINS as REFERENCE_PLUGINS
from chooong.datamorph.plugins.text.transform import PLUGINS as TEXT_PLUGINS
from chooong.datamorph.plugins.units import PLUGINS as UNITS_PLUGINS
from chooong.datamorph.plugins.validate.rules import PLUGINS as VALIDATE_PLUGINS

BUNDLED_PLUGINS = (
    *RECORDS_PLUGINS,
    *COUNTRY_PLUGINS,
    *UNITS_PLUGINS,
    *PRIVACY_PLUGINS,
    *MATH_PLUGINS,
    *CONTACT_PLUGINS,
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
    *EXCHANGE_PLUGINS,
    *NULLS_PLUGINS,
    *NUMBER_PLUGINS,
    *TEXT_PLUGINS,
    *VALIDATE_PLUGINS,
    *REFERENCE_PLUGINS,
)
