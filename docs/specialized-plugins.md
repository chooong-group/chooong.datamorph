# Tax, geo and industry plugins

Find plugin IDs, step configuration and runnable scripts in the
[Tax, Geo and Industry integration guide](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md).
The [quickstart](quickstart.md) shows how to assemble and run a pipeline.

## Tax

[Offline VAT format and checksum validation](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md#taxvatvalidate)

### VIES registration status

[Replay a VIES snapshot](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md#taxvatviesvalidate) ·
[Record a live result explicitly](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md#record-a-vies-check)

## Geo

[WGS 84 point validation](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md#geocoordinatesvalidate) ·
[Spherical distance](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md#geodistancehaversine) ·
[GeoJSON Point](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md#geogeojsonpoint)

### Reproject coordinates

[Reprojection between EPSG:4326 and EPSG:3857](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md#geocoordinatestransform)

## Industry

[Supported EDIFACT ORDERS profile](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md#industryedifactordersparse)

[EDIFACT interchange syntax in Python](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md#edifact-interchange-syntax-in-python)

[Generic EDIFACT extraction and transformation](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md#edifact-pipeline-steps)

### XML and UBL 2.1

[Validate against the 65 bundled document XSDs](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md#industryxmlvalidate) ·
[Extract typed order fields](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md#industryxmlextract) ·
[Work with general XML documents](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md#general-xml-in-python) ·
[Validate offline invoice profiles](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md#offline-invoice-profiles)
