# Release of Vitess v23.0.10

## Summary

### Versioned comments in statements sent to MySQL as written are refused

VTTablet now refuses a statement that it sends to MySQL as the client wrote it when its text contains a versioned comment (`/*!` or `/*M!`), with `versioned comments are not supported in a statement that is sent to MySQL as written` (error 1235). VTGate and VTTablet expand or skip a versioned comment by `--mysql-server-version`, not by the server's actual version, so MySQL could run a different statement from the one Vitess planned. Savepoint and `FLUSH` statements are now sent as Vitess parsed them, and a versioned comment nested inside another one that applies now fails to parse.

#### Impact

- These statements fail when they contain `/*!` or `/*M!`, even inside a quoted string or identifier: `SHOW` forms that VTTablet sends as written, such as the `SHOW /*!40100 ENGINE*/ INNODB STATUS` that Percona Toolkit and innotop send; `OPTIMIZE` and `REPAIR`, for example with `/*!40000 NO_WRITE_TO_BINLOG */`; `DO`; `LOAD DATA`; DDL that Vitess parses only partially; `UNLOCK TABLES` sent straight to VTTablet; and reserved-connection settings that a gRPC client writes itself. Remove the comment, or write out the statement MySQL should run.
- Statements that Vitess sends as SQL generated from the parse are unaffected, including the versioned comments in mysqldump output.
- `SAVEPOINT`, `ROLLBACK TO` and `RELEASE SAVEPOINT`, and `FLUSH TABLES` sent straight to VTTablet, fail for a few backtick-quoted names: `cube`, `except`, `intersect`, `io_before_gtids`, `master_ssl_verify_server_cert` on MySQL 8.0, and names that start like a dollar quote, such as `$$`, on MySQL 8.4.
- The change is in VTTablet; it takes effect once VTTablet is upgraded.

See [#22540](https://github.com/vitessio/vitess/pull/22540) for details.
