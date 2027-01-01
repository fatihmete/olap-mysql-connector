# olap-mysql-connector

A Trino connector for OLAP databases that speak the MySQL protocol. It supports **StarRocks** and
**Apache Doris**. It is built on the unmodified sources of Trino's MySQL connector, with one goal: **run as
much of a query as possible inside the remote database instead of pulling rows into Trino.**

| | |
|---|---|
| Connector name | `olap_mysql` |
| Trino version | 484 only (see `patches/BASE_VERSION`). Every version of the connector is built for one Trino version. |
| Dialects (`olap.dialect`) | `starrocks`, tested with StarRocks 4.2.1, and `doris`, tested with Apache Doris 4.1.5, and with [separate storage](DOCUMENTATION.md#stream-load-on-doris) on 4.1.6 |

> **Beta.** The connector is tested against real StarRocks and Doris servers, and in Trino on a
> [Kubernetes cluster](TEST.md#on-a-kubernetes-cluster) with both databases, but we know of no production use yet.
> Try it with your own data and compare the results before you rely on it. Please report what you find.

This is an independent project. It is not affiliated with or endorsed by the Trino, StarRocks or Apache Doris
projects or the Apache Software Foundation. Their names are used only to say what the connector works with.

## Before you use it

This connector runs parts of your queries and your writes inside the remote database. Read this section
first, and the [documentation](DOCUMENTATION.md) for the details behind each point.

**It behaves differently from Trino's MySQL connector**

- Strings are treated as case-sensitive, unpadded and ordered by code point, which is how StarRocks
  compares them. Filters, `GROUP BY`, `ORDER BY ... LIMIT`, joins, `min`/`max` and `LIKE` on strings
  therefore run remotely. If your database compares strings differently, set
  `olap.case-sensitive-strings=false`.
- StarRocks is the main target. On Apache Doris the same work is pushed down and Stream Load works too, with a few
  [differences](DOCUMENTATION.md#apache-doris). Set `olap.dialect=doris` there: with the wrong dialect results
  can be wrong.
- `VARCHAR(n)` is created as `VARCHAR(4n)` remotely, because the remote length is in bytes, and reads
  back as `varchar(4n)`. `CHAR` columns are read as `varchar`.
- `LARGEINT` is read as `decimal(38,0)`; a value that does not fit fails the query. In a `system.query`
  result it comes back as `varchar`.
- `system.query` runs with StarRocks' own semantics. A `sum` over `BIGINT` that overflows wraps around
  there, where the connector's pushed-down `sum` fails the query.
- Not everything is pushed down: `avg` over decimals (unless `convert_avg_to_sum_count` is on), `min`,
  `max` and Top-N on `REAL` and `DOUBLE`, window functions, `CASE` expressions, division and arithmetic
  that could overflow (such as `bigint_column + 1`) stay in Trino, which
  then reads the rows over a single connection per table scan.

**Risky cases**

- **A failed `INSERT` can leave part of its rows written.** This is the default
  (`insert.non-transactional-insert.enabled=true`). Turn it off when a write must be
  all or nothing. Stream Load narrows the risk to a failure during the commit, see below.
- **`MERGE`, `UPDATE` and `DELETE` that work row by row are not atomic** and are slow for many rows.
- **Stream Load, the recommended way to write many rows, has to be turned on.** It needs HTTP access from
  every Trino node to the frontends and backends.
- **With Stream Load, a coordinator that dies while it commits can leave a part of an `INSERT`**, and so can a
  frontend that stays unreachable during the commit. Check the
  target table before you run the statement again, or the rows that did arrive are there twice. To rule this
  out, set `insert.non-transactional-insert.enabled=false`; see [Stream Load](DOCUMENTATION.md#stream-load).
- **On Doris, an `INSERT` with Stream Load that runs longer than an hour fails** unless you raise a limit of the
  frontend first; see [Stream Load on Doris](DOCUMENTATION.md#stream-load-on-doris).
- **Fault-tolerant execution** needs `insert.non-transactional-insert.enabled=false` for writes; `MERGE`
  and row-by-row changes are refused with retries on.
- **Encryption is not on by itself.** StarRocks keeps accepting plain connections after a keystore is
  set, so require TLS in `connection-url` (`sslMode`). Stream Load sends the user's password with every
  HTTP request; it is only encrypted with `https` addresses, and a StarRocks 4.2.1 backend needs a
  TLS-terminating proxy for that. An LDAP user only works over TLS.
- **Table statistics are the row count only**, and it can lag behind recent loads, so Trino's join
  planning has little to go on.
- **There is no connection pool, and none is planned.** Every query opens several connections, which
  matters for very short queries.

## Why

Trino's MySQL connector decides how to treat string columns from `information_schema.columns.COLLATION_NAME`.
StarRocks reports `NULL` there, so every string column is treated as case-insensitive: `GROUP BY`,
`ORDER BY` and joins on strings stay in Trino, and string filters are re-checked by Trino. Its strings are in
fact case-sensitive, not space-padded and ordered by code point, exactly like Trino `varchar`, so all of this
can safely run remotely.

Measured on 5 million rows (single node, median of 5 runs, Trino's MySQL connector against this connector,
both reading the same table), in milliseconds:

| Query | MySQL connector | olap_mysql |
|---|---:|---:|
| one row by key | 172 | 151 |
| group by number | 133 | 138 |
| group by text | 3629 | 124 (29x) |
| filtered group by text | 857 | 109 (8x) |
| 100 newest rows | 305 | 312 |
| group by text, order by text, limit 100 | 2431 | 132 (18x) |

Both columns were measured in the same run, against a StarRocks container started for that run.

Expressions, measured in a later run while the machine was also busy with other work, so only to be compared
with each other:

| Query | MySQL connector | olap_mysql |
|---|---:|---:|
| `sum(region_id * amount)`, group by text | 4604 | 229 (20x) |
| filter on `id % 10` and `amount * (1 - 0.18)` | 3815 | 137 (28x) |

Reproduce with `./mvnw test -Dtest=BenchmarkOlapMySqlPushdown -Dolap.benchmark=true -Dair.check.skip-all=true`.

**For bulk loads, use Stream Load:** the bulk load interface of the database instead of `INSERT ... VALUES`
(`olap.insert-mode=STREAM_LOAD`, off by default). Loading 1 million TPC-H `lineitem` rows from Trino took
11.5 s instead of 43.4 s on StarRocks and 11.6 s instead of 108 s on Doris. A statement that fails before its commit leaves no rows behind; one that is
interrupted during the commit can leave a part of an `INSERT`. See [Stream Load](DOCUMENTATION.md#stream-load).

## Install

Download `olap-mysql-connector-<version>.zip` from the
[releases](https://github.com/fatihmete/olap-mysql-connector/releases), unpack it into the `plugin/` directory of every
Trino node and restart. The version has to be that of your Trino. The zip contains the libraries the connector needs.

**Slim zip.** All but two of those jars are the same as in Trino's own MySQL plugin. `olap-mysql-connector-<version>-slim.zip`
holds only the two jars of the connector (0.2 MB instead of 44 MB), which is handy for a container image or a Helm
chart. Your Trino must have its MySQL plugin, and exactly the same version. Unpack the slim zip in one of two places:

- into `plugin/mysql/`, next to the jars that are there. Trino then offers both connectors, `mysql` and `olap_mysql`.
- into a folder of its own, such as `plugin/olap-mysql/`, together with a copy of every jar of `plugin/mysql/` except
  `trino-mysql-<version>.jar` and `trino-mysql-<version>-services.jar`.

Do not put the two jars into a folder of their own without the others: Trino does not start then
(`NoClassDefFoundError: io/trino/plugin/jdbc/JdbcPlugin`).

## Build

```bash
./mvnw -Dair.check.skip-enforcer=true -DskipTests verify   # plugin only
./mvnw -Dair.check.skip-enforcer=true verify               # with tests (needs Docker)
```

The build needs a JDK 25 or newer that includes `javac`. `-Dair.check.skip-enforcer=true` skips Trino's rule
that the JDK must be Temurin or Oracle; drop it if you build with one of those.

The plugin is `target/olap-mysql-connector-<version>.zip`.

## Quick start

```properties
# etc/catalog/olap.properties
connector.name=olap_mysql
olap.dialect=starrocks
connection-url=jdbc:mysql://fe.example.net:9030
connection-user=trino
connection-password=...
# cache table metadata; without it every query looks its tables up again
metadata.cache-ttl=10m
```

```sql
CREATE TABLE olap.sales.orders (order_id bigint NOT NULL, status varchar(20), amount decimal(18, 2))
WITH (key_type = 'PRIMARY', keys = ARRAY['order_id'], distributed_by = ARRAY['order_id']);

-- runs entirely in the remote database: EXPLAIN shows a single TableScan
SELECT status, count(*), sum(amount) FROM olap.sales.orders WHERE status = 'paid' GROUP BY status;
```

## Documentation

- **[DOCUMENTATION.md](DOCUMENTATION.md)**: the connector reference, in the format of the Trino connector
  documentation. Catalog and table properties, type mapping, SQL support (`INSERT`, also with Stream Load,
  `DELETE`, `UPDATE`, `MERGE`, DDL), what is pushed down and what is not, differences between the dialects,
  limitations.
- **[TEST.md](TEST.md)**: what the test suite checks for each dialect, how to run it, and the latest results.
- **[REPORT.md](REPORT.md)**: how StarRocks and Doris were found to behave, and what the connector does about it.

## Repository layout and upgrading Trino

| Path | Content |
|---|---|
| `src/main/java/io/trino/plugin/mysql/` | Unmodified sources of Trino's MySQL connector. Do not edit. |
| `src/main/java/io/fatihmete/trino/olap/` | This project: `OlapMySqlClient` (extends `MySqlClient`), the `OlapDialect` interface, and `StarRocksDialect` and `DorisDialect` on top of `BaseOlapDialect`. |
| `patches/` | Everything that differs from upstream `plugin/trino-mysql`: one `pom.xml` patch and the list of upstream files not carried. |
| `scripts/rebase-on-trino.sh` | Re-creates the module on another Trino tag and builds it. |
| `scripts/make-patches.sh` | Regenerates `patches/` from the current tree. |

```bash
scripts/rebase-on-trino.sh 485               # fetch tag 485, re-apply patches, build
scripts/rebase-on-trino.sh 485 --with-tests  # same, and run the tests
```

If Trino changed a method that `OlapMySqlClient` overrides, the build fails at that method; fix it there.

Once the upgrade is on `main`, [GitHub Actions](.github/workflows/release.yml) builds it and publishes the release for
that Trino version, such as `v485`. It does not run the tests against StarRocks and Doris, so run them before merging.
A release that exists is never replaced; for a fix on the same Trino version push a tag such as `v485-2`.

To add a dialect: extend `BaseOlapDialect` (or implement `OlapDialect`), add a value to `OlapDialectType` and
a case in `OlapMySqlClientModule.createDialect`, and add a subclass of each test class that overrides `dialect()`.

## Tests

```bash
./mvnw -Dair.check.skip-enforcer=true verify     # starts StarRocks and Doris containers
```

See [TEST.md](TEST.md) for the test matrix and for running against servers that are already up.

## Contributing

**Pull requests are welcome**, and so are bug reports and questions. See [CONTRIBUTING.md](CONTRIBUTING.md) for the
design rules and how to run the tests. Report security problems privately, as described in [SECURITY.md](SECURITY.md).

## Acknowledgements

Developed with [Claude](https://claude.com/product/claude-code), Anthropic's AI assistant.

## License

Apache License 2.0. See `LICENSE` and `NOTICE`.
