# Tests

Every integration test runs against a real database: a StarRocks 4.2.1 container
(`starrocks/allin1-ubuntu:4.2.1`) or an Apache Doris 4.1.5 container (`apache/doris:all-in-one-4.1.5`), each with
one frontend and one backend. Nothing is mocked.

## How the suite is organised

The test classes named `TestOlapMySql*` run against StarRocks. `TestDoris*` subclasses run the same tests against
Doris: `Pushdown`, `Expressions`, `NegatedPredicates`, `CreateTable`, `TypeMapping`, `MetadataAndWrites`,
`CaseInsensitiveStrings`, `TaskFailureRecovery`, `QueryFailureRecovery`, `MultiWorkerWrites` and, for Stream Load,
`StreamLoad`, `StreamLoadThroughFrontend`, `StreamLoadWrongPassword`, `StreamLoadTaskFailureRecovery`,
`StreamLoadQueryFailureRecovery` and `ClusterStreamLoad`. Where the databases differ, the test says what is
expected of each (`isDoris()`). The TLS and LDAP tests, `TestStreamLoadCoordinatorFailure` and
`TestStreamLoadSoak` are for StarRocks only.

| Test class | What it checks |
|---|---|
| `TestOlapMySqlPushdown` | Filters, aggregations, Top-N, joins and limits are fully pushed down and return the right rows |
| `TestOlapMySqlCreateTable` | `CREATE TABLE` and `CREATE TABLE AS` for every key type, table properties, validation errors |
| `TestOlapMySqlNegatedPredicates` | `NOT` and `IS NULL` over predicates on dates, timestamps, decimals, booleans, `REAL` and `DOUBLE`, the last two with `NaN` and infinities |
| `TestOlapMySqlExpressions` | Arithmetic, `coalesce` and casts that are evaluated remotely, at the limits of the types, against Trino's own answers |
| `TestOlapMySqlTypeMapping` | Types written by Trino, types read from remote tables, edge values |
| `TestOlapMySqlMetadataAndWrites` | System databases, `INSERT`, `DELETE`, `UPDATE`, `MERGE`, `TRUNCATE`, DDL, `system.query`, `system.execute` |
| `TestOlapMySqlTaskFailureRecovery`, `TestOlapMySqlStreamLoadTaskFailureRecovery` | Trino's failure recovery tests for JDBC connectors with `retry-policy=TASK`, writing with JDBC and with Stream Load |
| `TestOlapMySqlQueryFailureRecovery`, `TestOlapMySqlStreamLoadQueryFailureRecovery` | The same with `retry-policy=QUERY` |
| `TestOlapMySqlTls` | TLS on the SQL connection and HTTPS for Stream Load, against a StarRocks container of its own with a keystore |
| `TestOlapMySqlLdapLogin` | A catalog user that StarRocks authenticates against an OpenLDAP container, over LDAP and LDAPS (Linux only) |
| `TestOlapMySqlMultiWorkerWrites` | `INSERT` and `CREATE TABLE AS` written by several Trino nodes at once, with JDBC and with Stream Load |
| `TestOlapMySqlStreamLoad` | `INSERT` and `CREATE TABLE AS` with `olap.insert-mode=STREAM_LOAD`, sent directly to the backend |
| `TestStreamLoadCoordinatorFailure` | What a Stream Load statement leaves behind when the Trino process is killed while it commits |
| `TestStreamLoadSoak` | Many Stream Load statements at the same time into a cluster with three backends, some failing on purpose, as a user without system privileges. Runs only with `-Dolap.soak=true` |
| `TestStreamLoadWrongPassword` | StarRocks refuses the password on its HTTP ports from a certain step of a load on; the user has no system privileges |
| `TestStreamLoadThroughFrontend` | Stream Load with only frontend addresses configured, following the frontend's redirects; retries when a backend fails |
| `TestStreamLoadHttpClient` | Time limits and failure classification of Stream Load requests, and that a request never gets the answer meant for another one, against local servers; needs no database |
| `TestStreamLoadCommitter` | What is done when the answer to a commit on Doris is lost, late or a refusal, and when a transaction has expired; needs no database |
| `TestStarRocksClusterStreamLoad` | Stream Load against a cluster of one frontend and three backends, each in its own container |
| `TestOlapMySqlCaseInsensitiveStrings` | `olap.case-sensitive-strings=false` turns string pushdown off |
| `TestStarRocksDialect`, `TestDorisDialect` | Generated DDL and dialect rules, without a database |
| `TestOlapMySqlConfig` | Catalog properties |
| `BenchmarkOlapMySqlPushdown` | 5 million rows, this connector against Trino's MySQL connector; also asserts both return the same rows |
| `BenchmarkOlapMySqlInsert` | Insert of TPC-H `lineitem` rows with JDBC and with Stream Load |

Three kinds of assertion are used:

1. **Same as remote**: the query through Trino returns exactly what the same query returns when it is
   run directly in the database (`assertSameAsRemote`).
2. **Fully pushed down**: the Trino plan is a single table scan with no `Aggregate`, `Filter`, `TopN` or
   `Join` above it (`isFullyPushedDown`). This assertion also re-runs the query with pushdown disabled and
   compares the rows, so a pushed-down query is checked against Trino's own evaluation as well.
3. **Remote DDL**: the `SHOW CREATE TABLE` output of the database contains the expected clauses.

## Coverage

The tables show StarRocks. The checks of the classes listed above for Doris pass there as well, with the
differences described in the [documentation](DOCUMENTATION.md#apache-doris). In addition, on Doris only:

| Check | Doris |
|---|---|
| Filters on `DOUBLE` with `NaN`, infinities and NULL, alone, inside `OR` and `NOT`, and between two columns: pushed down, also under an aggregation, same rows as Trino computes | pass |
| `ORDER BY` a `DOUBLE` with `NaN`: pushed down with `NULLS LAST`, left to Trino with `NULLS FIRST` | pass |
| The session variables are set on every connection | pass |
| `LIKE` with a literal backslash before the wildcard `_` is left to Trino | pass |
| Stream Load: the rows of 30 statements in a row are visible as soon as each statement ends, on a `UNIQUE` table | pass |
| Stream Load: a column name with a dot is refused | pass |
| Stream Load: transactions are looked up by exact label; an unknown label counts as missing, and a missing database is an error | pass |


### Pushdown and string semantics

| Check | StarRocks |
|---|---|
| `SELECT status, count(*), sum(amount) FROM t GROUP BY status`: no `Aggregate` above the scan | pass |
| `... WHERE status = 'paid' GROUP BY status`: no `Aggregate` or `Filter` above the scan | pass |
| `=`, `<>`, `IN`, `NOT IN`, ranges, `BETWEEN`, `IS NULL` on strings, pushed down without a re-check | pass |
| Case: `'paid'`, `'Paid'`, `'PAID'` are three values | pass |
| Trailing spaces: `'paid'` and `'paid '` are two values, also in `CHAR` columns | pass |
| Turkish letters `İ`, `I`, `ı`, `i` are four values with code point order | pass |
| Empty string is not NULL; NULL groups and NULL keys | pass |
| Unicode beyond the BMP (emoji) in filters and grouping keys | pass |
| `LIKE` and `NOT LIKE` with a constant pattern are pushed down with the pattern rewritten for StarRocks: about 70 patterns over 35 values (wildcards, backslashes, `ESCAPE` with `!`, backslash, `%`, `_` and `ü`, regular expression characters, quotes, multi-byte characters, line breaks, case), each compared with Trino's own answer | pass |
| `NOT` over predicates on columns that contain NULL and over `AND`/`OR` combinations of pushed-down predicates: pushed down, same rows as Trino computes | pass |
| `IS NULL` and `IS NOT NULL` over comparisons, `LIKE`, `NOT` and `AND`/`OR` combinations on columns that contain NULL (about 30 predicates): pushed down, same rows as Trino computes | pass |
| `NOT`, `IS NULL` and `IS NOT NULL` over comparisons, `IN`, `BETWEEN`, `IS DISTINCT FROM`, and their `AND`/`OR` with another column, on dates, timestamps, decimals, booleans and `REAL`, with NULL and the smallest and largest values: same rows as Trino computes | pass |
| The same on `REAL` and `DOUBLE` columns holding `NaN`, infinities and negative zero (570 predicates): same rows as Trino computes; `NOT` over `<`, `<=`, `>`, `>=` between `DOUBLE` columns stays in Trino | pass |
| `IS NULL` over an expression with a part that cannot be pushed down (function call, arithmetic, pattern that is not a constant): the whole predicate stays in Trino, same rows | pass |
| 41 expressions with `+`, `-`, `*`, `%`, `coalesce` and casts in 1,109 queries (selected, grouped, aggregated, compared, negated, tested for NULL): the same rows as Trino, and pushed down | pass |
| 17 expressions that could overflow, round or fail (`b + 1`, `w * d`, `d / 2`, `i % 0`) stay in Trino; an overflow still fails the query, also for a `LARGEINT` that does not fit | pass |
| `DELETE`, `UPDATE` and `MERGE` with expressions in conditions and assignments, on `PRIMARY` and `UNIQUE` key tables: the right rows change; without a key nothing is deleted and the error is clear | pass |
| `IS NULL` over booleans, `IN`, `BETWEEN`, `CASE`, `coalesce`, NULL constants and with `olap.case-sensitive-strings=false`: same rows as Trino computes, pushed down or not | pass |
| `NOT IN` and `NOT (... IN ...)` with 300 values (more than `domain-compaction-threshold`), on numbers and strings, alone and inside `AND`/`OR`: same rows as Trino computes, re-checked by Trino | pass |
| `NOT` over `AND`/`OR` where one side cannot be pushed down (function call, pattern that is not a constant): the whole predicate stays in Trino, same rows | pass |
| With `olap.case-sensitive-strings=false`: `NOT (col = 'x')`, `<>`, `NOT LIKE`, `NOT IN` with few and with 300 values stay in Trino, same rows as Trino computes | pass |
| `LIKE` with a pattern Trino rejects fails as in Trino; with a pattern that is not a constant, or with a character outside the Basic Multilingual Plane, it stays in Trino; with `olap.case-sensitive-strings=false` it stays in Trino | pass |
| Numeric, decimal (edge values up to 38 digits), date, timestamp and boolean predicates | pass |
| `LARGEINT` predicates; a value of 39 digits fails the query when read | pass |
| `count`, `count(DISTINCT)`, `min`, `max`, `sum`, `avg`, `stddev_pop`, `var_pop` with and without grouping | pass |
| `stddev_samp`, `var_samp` and their other names `stddev`, `variance` | pushed down |
| `stddev_pop`, `var_pop`, `stddev_samp`, `var_samp`, `stddev`, `variance` over `TINYINT`, `SMALLINT`, `INT` and `BIGINT` columns, with values at the limits of each type and beyond 2^53, single values and no values: pushed down and equal to Trino's own result | pass |
| `sum` over `decimal(38,s)` and `LARGEINT` | pushed down in `DECIMAL(76,s)` |
| `sum(bigint)` that overflows fails instead of wrapping to -2 | pass |
| `sum(decimal(38,0))` that overflows fails | fails when the wide remote result is read |
| `avg(decimal)` is not pushed down by default | pass |
| With `convert_avg_to_sum_count`: averages over `decimal(5,0)`, `(18,2)`, `(38,10)` and `(38,0)` equal Trino's own to the last digit and type, for exact halves of both signs, values at the limits, groups without values, no rows, several averages next to other aggregates, `HAVING`; the plan has a projection and no aggregation | pass |
| With `convert_avg_to_sum_count`: a sum beyond 38 digits fails instead of returning a wrong average; `avg(DISTINCT x)` equals Trino's own; an average with `FILTER` stays in Trino | pass |
| Top-N on strings, numbers and several keys, ascending and descending, `NULLS FIRST` and `NULLS LAST` | pass |
| Inner, left and right joins on string keys, including keys of different `varchar` lengths | pass |
| `LIMIT` | pass |

### CREATE TABLE

| Check | StarRocks |
|---|---|
| Default table: `DUPLICATE KEY`, no `ENGINE=InnoDB`, charset or collation | pass |
| `DUPLICATE` with keys, hash distribution, buckets, `replication_num` | pass |
| `PRIMARY` key table; a second insert replaces the row; key columns forced `NOT NULL` | pass |
| `UNIQUE` key table; a second insert replaces the row | pass |
| `AGGREGATE` key table with `SUM` and `REPLACE` columns; inserts are aggregated | pass (StarRocks widens the `SUM` column to `decimal(38,2)`) |
| `partitioned_by` with columns | `PARTITION BY (region, day)` |
| `partitioned_by` with an expression; rows of two days are inserted | `date_trunc('day', created)` |
| Pass-through `properties`, column and table comments with quotes | `compression = ZSTD` |
| `CREATE TABLE AS` with a key type; no temporary table left behind | `PRIMARY` |
| `SHOW CREATE TABLE` in Trino reports `key_type`, `keys`, `distributed_by`, `buckets`, `partitioned_by` | pass |
| 17 validation errors (keys not leading, unknown columns, missing distribution, buckets without distribution, bad aggregate function, conflicting replication, unsupported types) | pass |

### Type mapping

| Check | StarRocks |
|---|---|
| Write and read back `boolean`, `tinyint` to `bigint` (min and max), `real`, `double`, `decimal(38,10)`, `decimal(9,2)`, `date`, `json`, NULLs | pass |
| `timestamp(6)` and `timestamp(3)` | both `DATETIME`, read as `timestamp(6)` |
| `timestamp(9)` is rounded to microseconds | pass |
| `varchar` | `STRING`, reads as `varchar(65533)` |
| `varchar(10)` becomes `VARCHAR(40)` and holds 10 Turkish characters | pass |
| `varchar(500000)` | `VARCHAR(1048576)` |
| `varbinary` | pass |
| Read `LARGEINT`, `STRING`, `CHAR`, `VARCHAR`, `JSON`, `BOOLEAN`, `TINYINT`, `DATETIME`, `FLOAT`, `DECIMAL(9,3)` from a remote table | pass |
| `ARRAY`, `MAP`, `STRUCT` columns are hidden; readable as text with `CONVERT_TO_VARCHAR` | pass |
| Insert into remote-only types (`LARGEINT`, `CHAR`, `BOOLEAN`) | pass |
| A value with too many bytes fails the insert instead of being truncated | pass |
| `NaN`, `Infinity`, `-Infinity` and the largest and smallest normal values of `real` and `double` are read back | pass (non-finite rows written with Stream Load; writing them over SQL is refused) |
| A filter on `Infinity` or below `-1e308` | refused |
| With `NaN` and infinities in a `double` and a `real` column, 19 query shapes (aggregates, Top-N, filters, `IN`, `BETWEEN`, `GROUP BY`, joins) return what Trino computes itself | pass |
| 300 doubles, including denormals and `-0.0`, come back bit for bit; an equality filter on one of them is pushed down | pass |

### Metadata and writes

| Check | StarRocks |
|---|---|
| System databases hidden | `sys`, `_statistics_` |
| `system.query` table function, including remote-only functions | pass |
| `system.execute` procedure | pass |
| Non-transactional `INSERT` of 1525 rows; defaults of `non_transactional_insert` and `write_batch_size` | pass |
| Transactional `INSERT` through a temporary table with batches of 7 rows | pass |
| `DELETE` and `UPDATE` as one remote statement, on the unique-row table model | `PRIMARY` |
| Row-by-row `UPDATE` (`SET amount = amount + 1`) and `DELETE` (`amount % 10 = 0`) | pass |
| `MERGE` with delete, update and insert branches | pass |
| `DELETE` without `WHERE` | pass |
| `DELETE ... WHERE` on a `DUPLICATE` table | pass; row count not asserted (StarRocks reports 0) |
| Row-by-row changes on a `DUPLICATE` table fail with a clear message | pass |
| `ALTER TABLE ... RENAME TO`, `COMMENT ON TABLE` | pass |
| `ALTER TABLE ... ADD COLUMN`, also `AFTER` a column and with a comment | pass |
| `RENAME COLUMN`, also of the primary key and to names with spaces, non-ASCII letters or a reserved word; reads, pushed-down filters, `INSERT` and `UPDATE` use the new name; a name that is taken is refused | pass |
| `DROP COLUMN`; adding a column of the same name again does not bring the old values back; a primary key or distribution column is refused and the data stays | pass |
| `DROP COLUMN` of a sort key column right after other changes: the statement ends when the column is gone, and the table takes the next insert and change | pass |
| Changing a column type and dropping `NOT NULL` are refused, the data stays | pass |
| `TRUNCATE TABLE` | pass |
| `CREATE SCHEMA`, `DROP SCHEMA` | pass |
| Reading a remote view | pass |
| TLS with `sslMode=VERIFY_IDENTITY` and a truststore: create, insert, pushed-down filter and aggregation, `CREATE TABLE AS`, drop all work; nothing the connector sends is readable on the wire (recorded by a relay between Trino and the frontend) | pass |
| Control: with `sslMode=DISABLED` the same relay shows the table name and the literal of the statements | pass |
| A truststore that holds another certificate (`sslMode=VERIFY_CA`): the connection is refused | pass |
| `sslMode=REQUIRED` without a truststore: encrypted, certificate not verified | pass |
| Stream Load over HTTPS, to the frontend's own HTTPS port and to the backend through a proxy that terminates TLS, with `olap.stream-load.truststore-path`: `INSERT`, a rejected row that leaves nothing, `CREATE TABLE AS` | pass |
| LDAP user as `connection-user`, StarRocks reaching the directory over LDAP (389): pushed-down query, `system.query` runs as that user, `CREATE TABLE AS`, `INSERT`, `DROP TABLE` | pass |
| The same with StarRocks reaching the directory over LDAPS (636), its certificate verified against the directory's certificate authority | pass |
| Stream Load as the LDAP user, with StarRocks reaching the directory over LDAP and over LDAPS: `CREATE TABLE AS`, `INSERT`, a rejected row that leaves nothing | pass |
| LDAP user with a wrong password: refused (`Invalid Credentials`), over LDAP and LDAPS | pass |
| LDAP user on a connection without TLS: refused by the driver, which does not send the password in clear text | pass |
| LDAPS with another certificate authority configured in StarRocks: nobody logs in | pass |
| Stream Load over HTTPS without a truststore, and with a truststore that holds another certificate: refused, no rows | pass |
| Types of a `system.query` result: `sum`, `avg`, `min`, `max` of decimals with their exact precision and scale (`sum(decimal(15,2))` is `decimal(38,2)`), `count`, `max` of a varchar, `sum`/`avg` of `BIGINT` and `DOUBLE`, decimal arithmetic, `LARGEINT` as `varchar` with 39-digit values; values at the limits; filters on the result | pass |
| `SHOW STATS` | pass |

### Stream Load

A batch size of 16 kB makes every writer use many load transactions.

| Check | StarRocks |
|---|---|
| Every writable type with edge values: integers at their limits, `decimal(38, 10)`, `NaN` and infinities, year 1 dates, microsecond timestamps, empty string against `NULL`, control characters, quotes, backslashes, emoji, JSON objects, arrays and scalars | pass, plus `varbinary` |
| `timestamp(9)` rounded to microseconds, also before 1970 | pass |
| Remote-only types: 38-digit `LARGEINT` values of both signs, `CHAR` with trailing space, `BOOLEAN`, `DATETIME` | pass |
| `INSERT` (2 × 1500 rows) and `CREATE TABLE AS` (15000 rows) match the source; every load transaction of the query ends `VISIBLE`; no temporary table left | pass |
| 8 writers for 150 seconds into one table on three backends, 60,175 rows per statement, as a user without system privileges: 352 statements succeeded, each with all its rows once (count, sum and checksum); 118 failed in Trino and 118 were refused by StarRocks on purpose, and left no rows and no open transactions; no other failure (`TestStreamLoadSoak`, 2026-12-22) | pass |
| `INSERT` of no rows | pass |
| A value that is too long remotely in the last of 1500 rows fails the statement with the database's reason; no row of the statement is visible; every load transaction ends `ABORTED`; the table stays writable | pass |
| Writers on more than one Trino node (checked from the tasks of the query): 60175 `lineitem` rows by JDBC `INSERT`, Stream Load `INSERT`, Stream Load `CREATE TABLE AS` and Stream Load with `non_transactional_insert=false` arrive complete and once | pass |
| Writers on several nodes, one row rejected on one of them (Stream Load): the statement fails and no row of any writer stays | pass |
| Four Stream Load `INSERT` statements at the same time into one table, each written by several nodes: every statement's rows arrive complete and once | pass |
| JDBC `INSERT` of a value that is too long remotely: the error carries the reason from StarRocks' tracking log (column and maximum length) | pass |
| Fault-tolerant execution with `retry-policy=TASK` and with `retry-policy=QUERY`, JDBC writes and Stream Load writes: with injected task failures, failed task requests and request timeouts, `SELECT` (also with joins and aggregations), `CREATE TABLE AS`, `INSERT`, a single-statement `DELETE` and `EXPLAIN ANALYZE` finish with the right result, and fail the same way without retries | pass |
| With a retry policy: `MERGE` and row-by-row `UPDATE`/`DELETE` are refused and leave the table unchanged; a single-statement `UPDATE` on a `PRIMARY` key table works | pass |
| Transactional insert through a temporary table (`non_transactional_insert=false`) | pass |
| Temporary tables are dropped with `FORCE`, after a successful and after a failed insert, and the tables of users without it (from the audit log of StarRocks) | pass |
| Column names with non-ASCII letters, spaces, hyphens, reserved words; insert into a subset of columns in another order | pass, also a name with a dot |
| Columns left out of the `INSERT` get their remote default | pass |
| `UPDATE` and `MERGE` still work in a Stream Load catalog | pass |
| Only frontend addresses configured: loads follow the redirect, data is never sent to a frontend, redirect addresses with credentials are handled, failed insert leaves nothing | pass |
| The first backend refuses the connection: the batch is loaded again in a new transaction, all rows arrive once | pass |
| The first backend begins the transaction and never answers the load: given up after `load-request-timeout` (5 s in the test), loaded on another backend, all rows arrive once | pass |
| The answer to a prepare request is lost, so the transaction is prepared unknown to the connector: the batch is loaded again, the first transaction is aborted, no duplicate rows | pass |
| Every attempt fails: the insert fails, no rows, no open transactions | pass |
| `olap.stream-load.max-retries=0`: the first failure fails the insert, no rows | pass |
| The frontend answers the first commit request with HTTP 503: the commit is sent again, all rows arrive once | pass |
| The frontend commits a transaction and closes the connection without an answer: the commit is sent again for the committed transaction, which neither fails nor duplicates rows | pass |
| The frontend takes no commit request at all: the insert fails, no rows, the prepared transactions are aborted | pass |
| The frontend goes away after the first of several commits: the insert fails, the rows of the one committed transaction stay (each once), the other transactions are aborted | pass, the documented limit of the default mode |
| The password is refused on the HTTP ports from begin, load, prepare or commit on: the statement fails with `Access denied` without repeating the request, no rows, no password in the message; once it is accepted again the left-over transactions are aborted and the statement works | pass |
| Trino is killed before the first commit request: no rows; running the `INSERT` again gives every row once; the left-over transactions are `PREPARED` and can be aborted by label | pass |
| Trino is killed after the first of several commits: the rows of the one committed transaction stay (each once), the others stay `PREPARED` and invisible | pass, the documented limit of the default mode |
| Trino is killed during the commits of an `INSERT` with `non_transactional_insert=false` and of a `CREATE TABLE AS`: the target has no rows or does not exist, a temporary table is left, and the statement can be run again | pass |
| Only the coordinator is killed, and its two workers live on: after the first commit, the committed rows stay and the workers neither commit nor abort the rest; during a load, no row becomes visible, and the same `INSERT` run again gives every row once | pass |
| A request without an answer, and a 256 MB write to a server that does not read, end at their time limit | pass (local server) |
| HTTP 503 counts as "no answer" and is retried; HTTP 403 and reported failures are final; a failed backend is avoided while another is configured | pass (local server) |

#### Clusters with three backends

`TestStarRocksClusterStreamLoad` and `TestDorisClusterStreamLoad` start one frontend and three backends from
the image of the database, each in a container of its own, and configure only the frontend address. The tests
reach the containers at their addresses in the container network, so they run on Linux only.

| Check | StarRocks |
|---|---|
| `INSERT` of 15000 rows into a unique-row table with 6 buckets and 3 replicas matches the source; every backend holds a replica of every bucket | pass (`PRIMARY`) |
| The load transactions of that query were begun on more than one backend, and all ended `VISIBLE` | pass |
| `CREATE TABLE AS` from that table | pass |
| A failed `INSERT` leaves no row; all its load transactions end `ABORTED` | pass |
| 12 prepared transactions, loaded and then committed or aborted through different routes (frontend redirects, or `olap.stream-load.be-urls` listing the backends): rows are invisible until the commit, aborted rows never appear, none is left open | pass |
| A transaction that is not prepared yet, begun on each of the three backends in turn, is aborted through the frontend's redirect and with `olap.stream-load.be-urls` | pass |

## Running the tests

```bash
# everything, with all code checks; starts StarRocks and Doris containers
./mvnw -Dair.check.skip-enforcer=true verify

# a subset of the test classes
./mvnw -Dair.check.skip-all=true test -Dtest='TestOlapMySql*,TestStarRocksDialect'
./mvnw -Dair.check.skip-all=true test -Dtest='TestDoris*'

# against servers that are already running (much faster while developing)
# (the Stream Load tests also need the HTTP addresses of the frontend and the backend)
OLAP_TEST_STARROCKS_URL=jdbc:mysql://127.0.0.1:9030 \
OLAP_TEST_STARROCKS_FE_HTTP_URL=http://127.0.0.1:8030 \
OLAP_TEST_STARROCKS_BE_HTTP_URL=http://127.0.0.1:8040 \
OLAP_TEST_DORIS_URL=jdbc:mysql://127.0.0.1:9031 \
./mvnw -Dair.check.skip-all=true test

# benchmark
./mvnw -Dair.check.skip-all=true test -Dtest=BenchmarkOlapMySqlPushdown -Dolap.benchmark=true
./mvnw -Dair.check.skip-all=true test -Dtest=BenchmarkOlapMySqlPushdown -Dolap.benchmark=true -Dolap.benchmark.dialect=doris
./mvnw -Dair.check.skip-all=true test -Dtest=BenchmarkOlapMySqlInsert -Dolap.benchmark=true
./mvnw -Dair.check.skip-all=true test -Dtest=BenchmarkOlapMySqlInsert -Dolap.benchmark=true -Dolap.benchmark.dialect=doris
```

The build needs a JDK 25 or newer with a compiler. `-Dair.check.skip-enforcer=true` skips only Trino's rule
that the JDK vendor is Temurin or Oracle.

Notes on the containers:

- StarRocks refuses to create tablets on a disk that is more than about 90% full; the test server raises those limits.
- The backend of the Doris image crashes at startup on some hosts (`SIGFPE` in `disk_used_percentage`) unless its file
  cache is off, so the test server starts it with `BE_CONFIG_EXTRA="enable_file_cache = false"`.

## Latest results

On 2026-12-30, one test class after the other, each in a JVM of its own, with StarRocks 4.2.1 and Doris 4.1.5. The
code checks (checkstyle, formatting, license headers, modernizer, dependency analysis) ran separately and pass.
The classes that do not use Stream Load ran just before it was added for Doris; all others ran with it.
The Doris Stream Load classes, the Doris dialect unit tests and the tests of the commit were repeated after the
look-up by exact label was added.

| Tests | StarRocks | Doris |
|---|---:|---:|
| Pushdown | 18 passed | 21 passed |
| Expressions | 3 passed | 3 passed |
| NegatedPredicates | 3 passed | 3 passed |
| CreateTable | 10 passed | 10 passed |
| TypeMapping | 9 passed | 10 passed |
| MetadataAndWrites | 20 passed | 20 passed |
| CaseInsensitiveStrings | 2 passed | 2 passed |
| MultiWorkerWrites | 6 passed | 6 passed |
| TaskFailureRecovery (JDBC writes) | 10 passed, 3 skipped | 10 passed, 3 skipped |
| QueryFailureRecovery (JDBC writes) | 11 passed, 2 skipped | 11 passed, 2 skipped |
| StreamLoadTaskFailureRecovery | 10 passed, 3 skipped | 10 passed, 3 skipped |
| StreamLoadQueryFailureRecovery | 11 passed, 2 skipped | 11 passed, 2 skipped |
| StreamLoad | 13 passed | 13 passed, 1 skipped |
| StreamLoadThroughFrontend | 11 passed | 11 passed |
| StreamLoadWrongPassword | 6 passed | 4 passed, 2 skipped |
| ClusterStreamLoad (three backends) | 5 passed | 4 passed, 1 skipped |
| StreamLoadCoordinatorFailure | 7 passed | not run |
| Tls | 7 passed | not run |
| LdapLogin | 2 passed | not run |
| Dialect unit tests | 8 passed | 13 passed |
| **Total** | **172 passed, 10 skipped, 0 failed** | **162 passed, 14 skipped, 0 failed** |

Plus 5 configuration tests, 12 tests of the Stream Load HTTP client and 7 of the Stream Load commit that need no
database. `TestStreamLoadSoak` was not run; its last run was on 2026-12-22.

The skipped tests of the failure recovery classes are Trino's own skips: `ANALYZE` and materialized views are not supported by JDBC connectors, and the distributed sort test only runs with query-level retries.
The others are checks that only concern StarRocks.

The two benchmark classes are skipped in a normal run.

### On a Kubernetes cluster

On 2026-12-30 the connector was also checked in Trino 484 on a Kubernetes cluster, against StarRocks 4.2.1 and Doris 4.1.6
running on the same cluster. This is a small set of checks that is not part of this repository, on a small
installation (for Doris, one Trino worker and one compute node). This Doris keeps its data in separate storage, which
the test suite does not cover.

Each check ran with and without TLS on the connection to the frontend.

| Check | StarRocks | Doris |
|---|---|---|
| Insert, update and delete rows, and read them back | pass | pass |
| A filter and `GROUP BY` on text: no `Aggregate` or `Filter` above the scan | pass | pass |
| `LIKE` and calculations are pushed down, with the expected result | pass | not checked |
| `LIKE` and calculations, also with `NaN`: same result as Trino computes | not checked | pass |
| `CREATE TABLE AS`, and an `INSERT` that replaces rows by key | pass | not checked |
| `MERGE` | not checked | pass |
| Drop a column | pass | pass |
| Stream Load of 200,000 rows: count and sum are right, and a refused `INSERT` leaves nothing | pass | pass |

With TLS, the rows of a Stream Load on Doris still went to the backends over plain HTTP.

An earlier version was tested on 2026-12-21 against StarRocks on Kubernetes. The separate time limits and the retries of
Stream Load came out of that test.

## Benchmark

5 million rows, single node, median of 5 runs, milliseconds. "MySQL" is Trino's unmodified MySQL connector
(with `statistics.enabled=false`, because its statistics queries fail on StarRocks); "olap" is this connector.

| Query | StarRocks MySQL | StarRocks olap | Speedup |
|---|---:|---:|---:|
| one row by key | 172 | 151 | 1.1x |
| group by number | 133 | 138 | 1.0x |
| group by text | 3629 | 124 | 29.3x |
| filtered group by text | 857 | 109 | 7.9x |
| 100 newest rows | 305 | 312 | 1.0x |
| group by text, order by text, limit 100 | 2431 | 132 | 18.4x |

The benchmark also asserts that both connectors return the same rows.

Measured on 2026-12-21 against a container started for that run. Absolute times
vary by tens of milliseconds between runs; the ratios for the three text queries are the stable part.

The same on Doris 4.1.5, measured on 2026-12-30, with two more queries:

| Query | Doris MySQL | Doris olap | Speedup |
|---|---:|---:|---:|
| one row by key | 108 | 107 | 1.0x |
| group by number | 134 | 140 | 1.0x |
| group by text | 3649 | 87 | 41.9x |
| filtered group by text | 824 | 84 | 9.8x |
| sum of a product | 4525 | 69 | 65.6x |
| filter on an expression | 3184 | 72 | 44.2x |
| 100 newest rows | 65 | 74 | 0.9x |
| 100 first customers by name | 2454 | 71 | 34.6x |

## Insert benchmark

`BenchmarkOlapMySqlInsert`: `INSERT INTO ... SELECT` of TPC-H `lineitem` rows (scale factor 1, 10 columns) from
Trino's `tpch` catalog into an empty `DUPLICATE` table, single node, one run, seconds. The time includes
generating and selecting the source rows in Trino, which both modes pay equally, so the difference between the
write paths themselves is larger than the ratio shown. "JDBC" is the default insert mode with
`write.batch-size=10000`; "Stream Load" uses the default 32 MB batches.

| Rows | StarRocks JDBC | StarRocks Stream Load | Speedup |
|---:|---:|---:|---:|
| 100,000 | 10.8 | 3.7 | 2.9x |
| 1,000,000 | 43.4 | 11.5 | 3.8x |
| 6,001,215 | not run | 33.4 | |

The same on Doris 4.1.5, measured on 2026-12-30:

| Rows | Doris JDBC | Doris Stream Load | Speedup |
|---:|---:|---:|---:|
| 100,000 | 17.5 | 3.3 | 5.3x |
| 1,000,000 | 108.0 | 11.6 | 9.3x |
| 6,001,215 | not run | 32.2 | |
