# Insurance

Normalize the policy identifier before searching revisions. The lookup
uses the covered event date to select the applicable revision. Validate
the policy period and reporting sequence independently. An unknown
policy and an out-of-period claim require different handling.

When claims include a vehicle key, validate the VIN before using it to
associate the claim with a policy. The combined vehicle-claim example
uses both registries' bundled contracts in one pipeline.

[Parameters, error codes and examples](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/insurance/README.md)
