# Release of Vitess v23.0.10

## Summary

### Variable names with special characters

VTGate now reads a user variable under its own name if the name contains special characters or starts with a digit, such as `@a.b`, `@1a` or `` @`a b` ``. Before, such a variable could read as `NULL` or as the value of another variable, so queries that use these names can now match different rows. A scope inside the quotes, as in ``@@`global.x` ``, is now part of the name. Both match MySQL.

See [#22594](https://github.com/vitessio/vitess/pull/22594) for details.
