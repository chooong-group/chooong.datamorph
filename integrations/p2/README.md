# DataMorph Tax, Geo and Industry plugins

This optional wheel registers entry points for offline European VAT number
validation, WGS 84 point operations and a bounded UN/EDIFACT ORDERS D.96A
profile. The host approves each plugin ID and opts in to Python batch execution
for VAT and EDIFACT.

Build from the DataMorph checkout with `uv build --wheel integrations/p2`.
Install the resulting wheel with the matching DataMorph version. The
[P2 plugin reference](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/specialized-plugins.md)
documents the supported inputs, profiles and error codes.
