# Release of Vitess v23.0.10

## Summary

### Versioned comments in statements sent to MySQL as written are refused

VTTablet now refuses a statement that it sends to MySQL as the client wrote it when its text contains a versioned comment (`/*!` or `/*M!`), with `versioned comments are not supported in a statement that is sent to MySQL as written` (error 1235). VTGate and VTTablet expand or skip a versioned comment by `--mysql-server-version`, not by the server's actual version, so MySQL could run a different statement from the one Vitess planned. Savepoint, `FLUSH` and `SHOW ENGINE` statements are now sent as Vitess parsed them, and a versioned comment that applies now fails to parse when it is nested inside another one that applies.

#### Impact

- These statements fail when they contain `/*!` or `/*M!`, even inside a quoted string or identifier: `SHOW` forms that VTTablet sends as written, such as `SHOW GRANTS`; `OPTIMIZE` and `REPAIR`, for example with `/*!40000 NO_WRITE_TO_BINLOG */`; `DO`; `LOAD DATA`; DDL that Vitess parses only partially; `UNLOCK TABLES` sent straight to VTTablet; and reserved-connection settings that a gRPC client writes itself. Remove the comment, or write out the statement MySQL should run.
- Statements that Vitess sends as SQL generated from the parse are unaffected, including the `SHOW /*!40100 ENGINE*/ INNODB STATUS` that Percona Toolkit and innotop send, and most versioned comments in mysqldump output. A column's `/*!50606 STORAGE DISK */` or `/*!50606 STORAGE MEMORY */` is an exception: Vitess parses such a `CREATE TABLE` only partially, so VTTablet refuses it.
- The refusal is in VTTablet and takes effect once VTTablet is upgraded. The parser changes take effect in each of VTGate and VTTablet as soon as it is upgraded.
- While only some VTTablets are upgraded, a direct DDL that Vitess parses only partially and that contains a versioned comment runs on the shards whose VTTablet isn't upgraded yet and is refused on the others. VTGate sends such a DDL to every shard as written and doesn't undo it on the shards where it ran, so the shards' schemas can differ. Remove the comment from such DDL before you upgrade the first VTTablet.

See [#22540](https://github.com/vitessio/vitess/pull/22540) for details.

### Variable names with special characters

VTGate now reads a user variable under its own name if the name contains special characters or starts with a digit, such as `@a.b`, `@1a` or `` @`a b` ``. Before, such a variable could read as `NULL` or as the value of another variable, so queries that use these names can now match different rows. A scope inside the quotes, as in ``@@`global.x` ``, is now part of the name. Both match MySQL.

See [#22594](https://github.com/vitessio/vitess/pull/22594) for details.
