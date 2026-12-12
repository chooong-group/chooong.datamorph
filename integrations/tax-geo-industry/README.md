# DataMorph Tax, Geo and Industry plugins

This optional wheel registers entry points for European VAT validation,
WGS 84 point operations, Web Mercator reprojection, UN/EDIFACT ORDERS D.96A
and UBL 2.1 Order XML. The host approves each plugin ID and opts in to Python
batch execution for local VAT, EDIFACT and XML processing. The VIES client
checks VAT IDs explicitly before a pipeline replays the saved results.

Build from the DataMorph checkout with `uv build --wheel integrations/tax-geo-industry`.
Install the resulting wheel with the matching DataMorph version. The
[Tax, Geo and Industry plugin reference](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/specialized-plugins.md)
documents the supported inputs, profiles and error codes. See
[NOTICE-UBL-2.1.txt](NOTICE-UBL-2.1.txt) for the bundled schemas and upstream terms.
