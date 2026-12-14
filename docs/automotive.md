# Automotive

Normalize VIN text, then validate using the documented regional profile.
Use the US profile where the ninth-character check digit is required.
Treat a VIN check as a format and checksum check.

Supply the unit with each odometer reading. The converter produces a
fixed-scale decimal amount. Check readings in timestamp order to detect
decreases. Handle meter replacements or resets before comparing the
readings.

[Parameters, error codes and examples](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/automotive/README.md)
