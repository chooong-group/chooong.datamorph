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
from chooong.datamorph_automotive.vehicle import (
    COMPARE_ODOMETER,
    CONVERT_ODOMETER,
    NORMALIZE_VIN,
    VALIDATE_VIN,
)
from chooong.datamorph_domains.banking import BIC_VALIDATE, IBAN_NORMALIZE, IBAN_VALIDATE
from chooong.datamorph_domains.commerce import GTIN_NORMALIZE, GTIN_VALIDATE, SKU_LOOKUP
from chooong.datamorph_electronics.catalog import (
    LOOKUP_BOM,
    NORMALIZE_MPN,
    NORMALIZE_PACKAGE,
    VALIDATE_DECLARATION_METADATA,
)
from chooong.datamorph_electronics.component import PARSE_VALUE
from chooong.datamorph_finance.currency import MINOR_UNITS, VALIDATE_SCALE
from chooong.datamorph_finance.fx import CONVERT
from chooong.datamorph_insurance.policy import (
    LOOKUP,
    NORMALIZE_ID,
    VALIDATE_CLAIM_DATES,
    VALIDATE_PERIOD,
)
from chooong.datamorph_specialized.geo import (
    COORDINATES_TRANSFORM,
    COORDINATES_VALIDATE,
    DISTANCE_HAVERSINE,
    GEOJSON_POINT,
)
from chooong.datamorph_specialized.industry import ORDERS_PARSE
from chooong.datamorph_specialized.tax import VAT_VALIDATE
from chooong.datamorph_specialized.vies import VAT_VIES_VALIDATE
from chooong.datamorph_specialized.xml_order import XML_EXTRACT, XML_VALIDATE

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
    NORMALIZE_VIN,
    VALIDATE_VIN,
    CONVERT_ODOMETER,
    COMPARE_ODOMETER,
    IBAN_NORMALIZE,
    IBAN_VALIDATE,
    BIC_VALIDATE,
    GTIN_VALIDATE,
    GTIN_NORMALIZE,
    SKU_LOOKUP,
    NORMALIZE_MPN,
    LOOKUP_BOM,
    NORMALIZE_PACKAGE,
    VALIDATE_DECLARATION_METADATA,
    PARSE_VALUE,
    MINOR_UNITS,
    VALIDATE_SCALE,
    CONVERT,
    NORMALIZE_ID,
    VALIDATE_PERIOD,
    LOOKUP,
    VALIDATE_CLAIM_DATES,
    VAT_VALIDATE,
    VAT_VIES_VALIDATE,
    COORDINATES_VALIDATE,
    COORDINATES_TRANSFORM,
    DISTANCE_HAVERSINE,
    GEOJSON_POINT,
    ORDERS_PARSE,
    XML_VALIDATE,
    XML_EXTRACT,
)
