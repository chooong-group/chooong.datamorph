# Banking and commerce

Use `banking.iban.normalize` to remove formatting before checking a
country's IBAN length, BBAN structure and MOD 97 checksum. Pass the
normalized value to `banking.iban.validate`. An unsupported country
produces a separate diagnostic from a malformed number or bad checksum.
`banking.bic.validate` checks the BIC format and country.

Use the GS1 check digit and the expected GTIN length when normalizing
trade item identifiers. Store supplier SKUs as strings and use the exact
supplier and SKU as the lookup key, so leading zeros remain significant.

[Parameters, error codes and examples](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/banking-commerce/README.md)
