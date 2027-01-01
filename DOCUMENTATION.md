# OLAP MySQL connector

The OLAP MySQL connector lets Trino query and write tables in analytical databases that speak the
MySQL protocol. It supports **StarRocks** and **Apache Doris**. It is built on Trino's MySQL connector
and differs from it in one goal: filters, aggregations, sorting and joins run in the remote database
whenever the result is guaranteed to be the same as if Trino had computed it.

## Requirements

- Trino 484.
- StarRocks 4.2 or Apache Doris 4.1. Other versions are untested.
- Network access from the Trino coordinator and workers to the frontend (FE) query port, 9030 by default.

## Configuration

Create a catalog properties file, for example `etc/catalog/olap.properties`:

```properties
connector.name=olap_mysql
olap.dialect=starrocks
connection-url=jdbc:mysql://fe.example.net:9030
connection-user=trino
connection-password=secret
# recommended, see "Latency of short queries" below
metadata.cache-ttl=10m
```

### TLS

TLS on the connection to the query port is configured with the properties of the MySQL driver in the
connection URL. StarRocks accepts TLS connections when a keystore is set in `fe.conf`
(`ssl_keystore_location`, `ssl_keystore_password`, `ssl_key_password`; StarRocks 3.4.1 and later).

```properties
connection-url=jdbc:mysql://fe.example.net:9030?sslMode=VERIFY_IDENTITY&trustCertificateKeyStoreUrl=file:/etc/trino/starrocks-truststore.p12&trustCertificateKeyStoreType=PKCS12&trustCertificateKeyStorePassword=secret
```

| `sslMode` | Meaning |
|---|---|
| `VERIFY_IDENTITY` | Encrypted; the certificate must chain to the truststore and name the host in the URL. Use this. |
| `VERIFY_CA` | Encrypted; the certificate must chain to the truststore. |
| `REQUIRED` | Encrypted, but any certificate is accepted, so the server is not authenticated. |
| `PREFERRED` (the driver's default) | TLS when the server offers it, without verification; a plain connection otherwise. |
| `DISABLED` | No TLS. |

The truststore file has to exist at the same path on the coordinator and on every worker. In the tests,
StarRocks 4.2.1 did not refuse plain connections when a keystore was set, so the encryption has to be
required on the client side as above.

This covers the SQL connection only. [Stream Load](#stream-load) uses the HTTP ports of the frontends and
backends, and is encrypted when `olap.stream-load.fe-urls` and `olap.stream-load.be-urls` are `https`
addresses:

```properties
olap.stream-load.fe-urls=https://fe.example.net:8443
olap.stream-load.be-urls=https://be1.example.net:443,https://be2.example.net:443
olap.stream-load.truststore-path=/etc/trino/starrocks-truststore.p12
olap.stream-load.truststore-password=secret
```

- A frontend serves HTTPS itself, on `https_port` (8443), with `enable_https = true` and the keystore
  settings above in `fe.conf`.
- A backend of StarRocks 4.2.1 does not serve HTTPS: `enable_https` in `be.conf` was accepted, but the HTTP
  port kept answering plain HTTP only. Encrypting the data therefore takes a proxy that terminates TLS in
  front of every backend (an ingress or a load balancer), and `olap.stream-load.be-urls` has to list those
  proxy addresses, because the frontend redirects to the backends' plain HTTP addresses.
- The certificates must name the hosts of the addresses. They are checked against the truststore, or
  against the trust store of the JVM when none is configured. The check cannot be turned off.

### LDAP users

`connection-user` can be a user that StarRocks authenticates against an LDAP directory
(`CREATE USER ... IDENTIFIED WITH authentication_ldap_simple`, or an LDAP security integration). Nothing
is configured in the catalog for it, but two things follow from how it works:

- StarRocks asks the client for the password in clear text, and the MySQL driver only sends it over a
  TLS connection. The catalog therefore needs `sslMode=REQUIRED` or stricter in `connection-url`, which in
  turn needs a keystore on the frontend. Without TLS the connection fails with
  `SSL connection required for plugin 'mysql_clear_password'`.
- Whether StarRocks talks LDAP or LDAPS to the directory is a setting of the frontend, not of the
  connector. LDAPS is supported: `authentication_ldap_simple_server_port = 636`,
  `authentication_ldap_simple_ssl_conn_allow_insecure = false` and
  `authentication_ldap_simple_ssl_conn_trust_store_path` (a PEM or JKS file with the certificate authority
  of the directory). The certificate of the directory is verified; with another certificate authority in
  that file nobody logs in.

Tested with StarRocks 4.2.1 and OpenLDAP, over LDAP and over LDAPS.

[Stream Load](#stream-load) works with an LDAP user as well: it sends the same user and password to the
HTTP ports with HTTP basic authentication, and StarRocks checks them against the directory there too.
The driver's rule does not apply to HTTP, so the password travels unencrypted unless
`olap.stream-load.fe-urls` and `olap.stream-load.be-urls` are `https` addresses.

### Kerberos

StarRocks has no Kerberos login: `CREATE USER ... IDENTIFIED WITH authentication_kerberos` is refused by
StarRocks 4.2.1, which offers its native password, LDAP, JWT and OAuth 2.0. Kerberos in StarRocks only
concerns its own access to HDFS, Hive or Kafka.

The connection URL must not contain a database name. Every remote database is a Trino schema, except the
system databases (`sys` and `_statistics_` on StarRocks), which are hidden.

### Dialects

| `olap.dialect` | Remote database | Tested version |
|---|---|---|
| `starrocks` (default) | StarRocks | 4.2.1 |
| `doris` | Apache Doris | 4.1.5 |

The dialect selects the DDL syntax, the type mapping details and which operations are safe to push down.

#### Apache Doris

`olap.dialect=doris` supports reading, everything under [Pushdown](#pushdown), `INSERT` over JDBC and with
[Stream Load](#stream-load), `DELETE`, `UPDATE`, `MERGE` and DDL.

The sections below describe StarRocks. This is what differs on Doris:

| Area | On Doris |
|---|---|
| Session variables | Every connection sets `push_topn_to_agg=false`, because Doris 4.1 returns wrong aggregates for `GROUP BY` with `LIMIT` with it, and `enable_decimal256=true`, because wide sums wrap around silently without it. |
| `mysql.auto-reconnect` | `false` by default. Leave it: a connection the driver opens again on its own has lost the session variables. |
| Filters on `DOUBLE` with `NaN` | Doris treats `NaN` as the largest number. The connector sends `x > 1` as `x > 1 AND x <= Infinity`, so the filter is still pushed down completely. Comparisons of two `DOUBLE` columns, and of a column with a constant inside `OR`, are pushed down with a test for `NaN`, also under `NOT`. |
| `ORDER BY ... LIMIT` on `REAL` and `DOUBLE` | Pushed down with `NULLS LAST`, Trino's default, but not with `NULLS FIRST`, where Trino moves `NaN` as well. |
| Joins on `DOUBLE` | Not pushed down: `NaN` equals `NaN` on Doris. |
| `stddev`, `stddev_samp`, `variance`, `var_samp` | Pushed down inside a `CASE`, because Doris returns 0 for a single value where Trino returns `NULL`. |
| `LIKE` | A pattern with a literal backslash directly before the wildcard `_`, such as `'a\_c'`, stays in Trino: Doris does not match it correctly. |
| `NaN` and the infinities | Can be written with `INSERT` and used in filters. |
| Table models | There is no `PRIMARY` key. Use `key_type = 'UNIQUE'`, which is merge-on-write by default. `distributed_by` is required for `UNIQUE` tables only. |
| `DELETE`, `UPDATE`, `MERGE` | Need a `UNIQUE` key table wherever the text below says `PRIMARY`. A `DELETE` with any pushed-down condition is one statement there. |
| `partitioned_by` | A list of columns becomes `AUTO PARTITION BY LIST`, a single expression `AUTO PARTITION BY RANGE`. Expressions use the syntax of Doris, `date_trunc(created, 'day')`, and their column must be `NOT NULL`. |
| `TIMESTAMP(p)` | `DATETIME(p)`, which keeps the precision. A `DATETIME` column without a precision reads as `TIMESTAMP(0)`. |
| `VARCHAR` | `STRING`, which reads back as `VARCHAR` without a length. `VARCHAR(n)` with `n` above 16383 also becomes `STRING`, which cannot be a key column. |
| `VARBINARY` | Cannot be written: Doris tables have no such columns. |
| `system.query` | A decimal wider than 38 digits, which is the type of every decimal sum and average, is read as `decimal(38, s)`; a value that does not fit fails the query. |
| [Stream Load](#stream-load) | Works the same, through another interface of the database; see [Stream Load on Doris](#stream-load-on-doris). |
| Hidden schemas | `mysql` and `__internal_schema`. |

The test suite runs against Doris 4.1.5, one frontend and one backend, without TLS or LDAP. Stream Load is also
tested against a cluster with three backends. A Doris with separate storage (cloud mode) is not part of the test
suite. It was tested with a smaller set of checks [on a Kubernetes cluster](TEST.md#on-a-kubernetes-cluster), on Doris
4.1.6 with and without TLS. See [Separate storage](#stream-load-on-doris) for what is different.

### Connector properties

| Property | Description | Default |
|---|---|---|
| `olap.dialect` | SQL dialect of the remote database: `starrocks` or `doris`. | `starrocks` |
| `olap.case-sensitive-strings` | Treat remote strings as case-sensitive, unpadded and ordered by code point, which is how StarRocks and Doris compare them. Enables pushdown of filters, `GROUP BY`, `ORDER BY ... LIMIT`, `min`, `max`, `count(DISTINCT)` and joins on strings. Set to `false` to fall back to the conservative behaviour of the MySQL connector. | `true` |
| `olap.convert-avg-to-sum-count` | Push `avg` over a decimal down as `sum` and `count` and let Trino divide them. See [Average over decimals](#average-over-decimals). | `false` |
| `insert.non-transactional-insert.enabled` | Insert directly into the target table instead of through a temporary table. | `true` |
| `merge.non-transactional-merge.enabled` | Allow `MERGE` and row-by-row `UPDATE` and `DELETE`. There is no transactional implementation, so `false` disables them. | `true` |
| `write.batch-size` | Rows per `INSERT` statement. One statement is one remote load transaction. Not used with Stream Load. | `10000` |
| `olap.insert-mode` | How `INSERT` and `CREATE TABLE AS` write rows: `JDBC` (batched `INSERT ... VALUES` statements) or `STREAM_LOAD` (HTTP bulk load, recommended for writing many rows, see [Stream Load](#stream-load)). | `JDBC` |
| `olap.stream-load.fe-urls` | Comma-separated HTTP addresses of the frontends, for example `http://fe1:8030,http://fe2:8030`. Required for `STREAM_LOAD`. | |
| `olap.stream-load.be-urls` | Comma-separated HTTP addresses of the backends, for example `http://be1:8040,http://be2:8040`. When set, data is sent to these addresses instead of the ones the frontends redirect to. Only needed when the backends are reached through a different address than the one they register with, for example behind port mappings. Leave it unset when Trino can reach the addresses the frontend redirects to, as with the pod DNS names of a StarRocks cluster on Kubernetes, also from another namespace. | |
| `olap.stream-load.batch-size` | Encoded size at which a writer sends its rows as one load transaction. At most `90MB`; StarRocks rejects JSON loads above 100 MB. | `32MB` |
| `olap.stream-load.timeout` | Time after which StarRocks aborts a load transaction that is not prepared. It is not a time limit for requests. | `10m` |
| `olap.stream-load.connect-timeout` | Time to wait for a connection to a frontend or a backend. | `10s` |
| `olap.stream-load.request-timeout` | Time a request that begins, commits or aborts a load transaction may take in all. | `1m` |
| `olap.stream-load.load-request-timeout` | Time a request that sends or prepares one batch may take in all. Never more than `olap.stream-load.timeout`. | `5m` |
| `olap.stream-load.max-retries` | How often a batch is loaded again, in a new transaction and on another backend, after a request got no answer. `0` disables retries. | `1` |
| `olap.stream-load.truststore-path` | Truststore (PKCS #12 or JKS) with the certificates to accept from `https` frontend and backend addresses. Without it the trust store of the JVM is used. See [TLS](#tls). | |
| `olap.stream-load.truststore-password` | Password of the truststore. | |
| `join-pushdown.strategy` | `EAGER` pushes every join that can be pushed; `AUTOMATIC` decides from statistics. | `EAGER` |
| `statistics.enabled` | Expose the remote row count to the Trino optimizer. | `true` |
| `unsupported-type-handling` | `IGNORE` hides columns of unsupported types; `CONVERT_TO_VARCHAR` reads them as text. | `IGNORE` |

The four defaults in the middle differ from Trino's MySQL connector (`false`, `false`, `1000`, `AUTOMATIC`).
All other properties of Trino's JDBC connectors keep their names, defaults and session properties, for example
`mysql.connection-timeout`, `mysql.max-reconnects`, `case-insensitive-name-matching`, `metadata.cache-ttl`,
`domain-compaction-threshold` and `query.comment-format`.

## Type mapping

### Remote to Trino

| Remote type | Trino type | Notes |
|---|---|---|
| `BOOLEAN` | `BOOLEAN` | |
| `TINYINT` | `TINYINT` | |
| `SMALLINT` | `SMALLINT` | |
| `INT` | `INTEGER` | |
| `BIGINT` | `BIGINT` | |
| `LARGEINT` | `DECIMAL(38,0)` | `LARGEINT` holds up to 39 digits. Reading a value that does not fit fails the query. |
| `DECIMAL(p,s)` | `DECIMAL(p,s)` | Up to precision 38. |
| `FLOAT` | `REAL` | Filters on `REAL` are not pushed down. `NaN` and the infinities are read. |
| `DOUBLE` | `DOUBLE` | `NaN` and the infinities are read. |
| `CHAR(n)` | `VARCHAR(n)` | StarRocks does not pad `CHAR` values, so Trino's `CHAR` semantics would be wrong. |
| `VARCHAR(n)` | `VARCHAR(n)` | `n` counts bytes remotely and characters in Trino, so the Trino type is an upper bound. |
| `STRING` | `VARCHAR(65533)` | |
| `DATE` | `DATE` | |
| `DATETIME` | `TIMESTAMP(6)` | |
| `JSON` | `JSON` | |
| `VARBINARY` | `VARBINARY` | |

`ARRAY`, `MAP`, `STRUCT` and other types (`BITMAP`, `HLL`, `VARIANT`, `IPV4`, ...) are not supported.
Their columns are hidden unless `unsupported-type-handling=CONVERT_TO_VARCHAR` is set.

### Trino to remote

| Trino type | StarRocks | Notes |
|---|---|---|
| `BOOLEAN` | `BOOLEAN` | |
| `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT` | same | |
| `REAL` | `FLOAT` | `NaN` and the infinities: see below. |
| `DOUBLE` | `DOUBLE` | Every finite value is stored bit for bit. `NaN` and the infinities: see below. |
| `DECIMAL(p,s)` | `DECIMAL(p,s)` | |
| `VARCHAR` | `STRING` | |
| `VARCHAR(n)` | `VARCHAR(4n)`, at most `VARCHAR(1048576)` | The remote length is in bytes and a character takes up to 4. The column reads back as `VARCHAR(4n)`. |
| `DATE` | `DATE` | |
| `TIMESTAMP(p)` | `DATETIME` | Values with `p` > 6 are rounded to microseconds. |
| `JSON` | `JSON` | |
| `VARBINARY` | `VARBINARY` | |

`CHAR`, `TIME`, `TIMESTAMP WITH TIME ZONE` and structural types cannot be written.

A value that is too long for its column fails the `INSERT`; it is never truncated. StarRocks only reports
`Insert has filtered data` and a query that returns the reason; the connector runs that query and adds the
reason to the error, for example `String '…' (length=10) is too long. The max length of 'v' is 8`. If the
reason cannot be fetched, the error is reported as StarRocks sent it.

`NaN`, `Infinity` and `-Infinity` can be read. StarRocks turns them into `NULL` in every SQL expression, so an
`INSERT` (or a pushed-down filter) that contains such a value fails in the `JDBC` insert mode instead of
storing `NULL`; with [Stream Load](#stream-load) the values are written as they are. The largest `REAL`,
`3.4028235e38`, is the other way round: StarRocks refuses it as an overflow in a Stream Load, which fails the
statement, and takes it over SQL.

## SQL support

The connector supports:

- `SELECT`, with the pushdown described under [Performance](#performance)
- `INSERT`
- `DELETE`, `UPDATE`, `MERGE`
- `TRUNCATE TABLE`
- `CREATE TABLE`, `CREATE TABLE AS`, `DROP TABLE`
- `ALTER TABLE ... RENAME TO` (within a schema), `ALTER TABLE ... ADD COLUMN`,
  `RENAME COLUMN`, `DROP COLUMN`
- `COMMENT ON TABLE`
- `CREATE SCHEMA`, `DROP SCHEMA`
- `SHOW CREATE TABLE`, including the table properties below, which are read from `information_schema.tables_config`

`ALTER TABLE ... ADD COLUMN` and `DROP COLUMN` wait for the remote schema change job to finish. Most are done
at once; dropping a sort key column, or any change of a table with `fast_schema_evolution=false`, rewrites the
table. StarRocks refuses to drop a primary key column or a column the rows are distributed by. Changing the type
of a column and dropping `NOT NULL` are not supported.

### Table properties

| Property | Type | Description |
|---|---|---|
| `key_type` | `varchar` | Table model: `DUPLICATE` (default), `PRIMARY`, `UNIQUE` or `AGGREGATE`. |
| `keys` | `array(varchar)` | Key columns. They must be the leading columns of the table, in table order. Required unless `key_type` is `DUPLICATE`. |
| `distributed_by` | `array(varchar)` | Hash distribution columns. Must be key columns unless `key_type` is `DUPLICATE`. Required for `UNIQUE` and `AGGREGATE` tables. |
| `buckets` | `integer` | Number of buckets; chosen by the remote database when absent. Requires `distributed_by`. |
| `partitioned_by` | `array(varchar)` | Partition columns, or a partition expression in the syntax of the remote database. See below. |
| `replication_num` | `integer` | Number of replicas. |
| `aggregations` | `map(varchar, varchar)` | For `AGGREGATE` tables: the aggregate function (`SUM`, `MAX`, `MIN`, `REPLACE`, ...) of every non-key column. |
| `properties` | `map(varchar, varchar)` | Passed through to the `PROPERTIES (...)` clause. |

The connector validates these properties before it sends any DDL, and it never generates MySQL-only
syntax such as `ENGINE=InnoDB`, character sets or collations.

```sql
-- primary key table
CREATE TABLE olap.sales.orders (
    order_id bigint NOT NULL,
    status varchar(20),
    amount decimal(18, 2),
    created timestamp(6)
)
COMMENT 'orders'
WITH (
    key_type = 'PRIMARY',
    keys = ARRAY['order_id'],
    distributed_by = ARRAY['order_id'],
    buckets = 8,
    replication_num = 3,
    properties = MAP(ARRAY['compression'], ARRAY['ZSTD'])
);

-- aggregate key table
CREATE TABLE olap.sales.daily (day date, status varchar(20), amount decimal(18, 2))
WITH (
    key_type = 'AGGREGATE',
    keys = ARRAY['day', 'status'],
    distributed_by = ARRAY['day'],
    aggregations = MAP(ARRAY['amount'], ARRAY['SUM'])
);

-- CREATE TABLE AS takes the same properties
CREATE TABLE olap.sales.nation
WITH (distributed_by = ARRAY['nationkey'])
AS SELECT nationkey, name, regionkey FROM tpch.tiny.nation;
```

#### Partitioning

| `partitioned_by` | StarRocks |
|---|---|
| `ARRAY['region', 'day']` | `PARTITION BY region, day` |
| one expression | `PARTITION BY <expression>` |

An element that is not a column name is passed through as written, so use the function syntax of
StarRocks, for example `date_trunc('day', created)`.
`SHOW CREATE TABLE` reports the partition columns only, not the expression.

### Stream Load

This section describes StarRocks; [Stream Load on Doris](#stream-load-on-doris) lists the differences.

> **Recommended for writing many rows.** A statement that fails before its commit leaves no rows behind; an
> `INSERT` that is interrupted during the commit can, see "Atomicity" below. It is off by default because it needs the addresses of the frontends and HTTP access from every Trino node to the frontends
> and backends. It is tested against a cluster with three backends, with failing backends, frontends and
> coordinators, and with many statements at the same time. We know of no production use yet, so check your first
> loads by comparing row counts.

With `olap.insert-mode=STREAM_LOAD`, `INSERT` and `CREATE TABLE AS` send their rows to the backends over HTTP
instead of as SQL statements. This is the bulk load interface of StarRocks and is several times faster
than `INSERT ... VALUES`; see the [benchmark](TEST.md#insert-benchmark).

```properties
olap.insert-mode=STREAM_LOAD
olap.stream-load.fe-urls=http://fe1:8030,http://fe2:8030
```

Every Trino worker that writes must be able to reach the HTTP port of the frontends (8030 by default) and of
the backends (8040 by default). The user and password of the catalog are used. When StarRocks refuses the
password there, the statement fails at once with `Access denied` and leaves no rows. With a wrong password in the
catalog a statement already fails on the SQL connection, with `Attempted reconnect 3 times`; the reason
is in the cause of the error, or in the message with `mysql.auto-reconnect=false`.

**How a statement is executed.** Each writer buffers rows as JSON and sends them when
`olap.stream-load.batch-size` is reached. Every such load is a transaction of its own that is *prepared*:
written durably, but not visible to queries. When all writers have finished, the coordinator commits the
transactions. If the query fails or is cancelled, the transactions are aborted and no row becomes visible.

| | StarRocks |
|---|---|
| Load | transaction interface: `/api/transaction/begin`, `load`, `prepare` on a backend |
| Commit and abort | `/api/transaction/commit`, `rollback` on a frontend |
| Label of a transaction | `trino_<query id>_<random number>` |
| Lifetime of a prepared transaction that is never committed | 24 hours (`prepared_transaction_default_timeout_second`) |

Things to know:

- **Atomicity.** Nothing is visible before every row of the statement is loaded and prepared. The commit itself
  is one request per transaction, sent one after the other. A commit request that gets no answer is sent
  again, also when the transaction was in fact committed. If the frontend stays unreachable during those
  requests, the statement fails, the transactions already committed stay committed and the others are
  aborted. If the coordinator dies during them, the transactions already committed stay committed too, and
  nobody aborts the others, see "Left-over transactions" below. After such a crash an `INSERT` can have
  written a part of its rows: check the target before running it again, or the rows that did arrive are
  there twice. `CREATE TABLE AS` is not affected, because it fills a temporary table and renames it at the
  end. For an `INSERT` that is committed as a
  single remote transaction, also set `insert.non-transactional-insert.enabled=false` (session property
  `non_transactional_insert`): the rows are then loaded into a temporary table and copied to the target with
  one `INSERT ... SELECT`. For production the default (`true`) is the one to keep in most cases: a statement
  that fails before its commit already leaves no rows behind, and the temporary table doubles the write. Choose `false` only
  when a statement must not be half visible even if the coordinator or a frontend fails while it commits,
  or when Trino runs with fault-tolerant execution.
- **Strict mode.** Loads run with `strict_mode: true` and `max_filter_ratio: 0`. A value that does not fit its
  column (a number out of range, a string that is too long) fails the statement, and the reason reported by
  the database is part of the error message. Without strict mode StarRocks would store `NULL` instead.
- **Several backends.** The frontend picks a backend for every load transaction. A transaction
  is loaded and prepared on the backend that began it. This is tested against a cluster with three backends.
  When `olap.stream-load.be-urls` is set, list every backend: a transaction that is not prepared yet can only
  be rolled back by the backend that began it, and the connector then asks the listed backends in turn.
- **Time limits.** Every request has a limit for the whole exchange, not only for the wait between two
  bytes: `olap.stream-load.request-timeout` for the short requests and
  `olap.stream-load.load-request-timeout` for the two that write data. When it runs out the connection is
  closed, also when the request is stuck sending to a node that no longer answers. A lost backend therefore
  holds a writer for at most the load request limit, and for `olap.stream-load.connect-timeout` when it
  cannot be reached at all.
- **Retries.** A request that fails to connect, runs out of time or is answered with a server error (HTTP
  5xx) leaves its transaction in an unknown state. The writer then gives that transaction up, asks a frontend
  to abort it, waits a moment (1, 2, 4 … seconds, at most 10) and loads the same batch again under a new
  label, up to `olap.stream-load.max-retries` times. The backend that failed is not used for the retry as
  long as there is another one. This cannot duplicate rows: only transactions whose prepare request was
  answered are ever committed. That includes the case where the answer to a prepare request is lost and
  the transaction is in fact prepared; it is aborted, not committed. An answer that reports a failure,
  such as a value that does not fit its column, is final and is not retried. Commit requests are repeated
  the same way, which is safe because committing a transaction twice is not an error.
- **Writers that are still loading when a query fails** prepare their transaction after the coordinator has
  aborted the others. The coordinator therefore looks for transactions of the failed query again after 2, 10,
  30 and 120 seconds and once more after the load timeout, and aborts what it finds.
- **Left-over transactions.** If the coordinator dies before it commits or aborts, or a transaction that a
  writer gave up could not be aborted, the prepared transactions
  stay invisible and are removed by the database when they time out. The user of the catalog can list them in
  `information_schema.stream_loads` (`STATE` is `PREPARED`), an administrator also with
  `SHOW PROC '/transactions/<db>/running'`. They can be aborted by label (`POST /api/transaction/rollback` on a
  frontend, with the headers `label` and `db`). They are not in the way of other statements on the table.
  `CREATE TABLE AS`, and `INSERT` with `non_transactional_insert=false`, also leave their temporary table
  `tmp_trino_...` behind, which has to be dropped by hand.
- **Cancellation** takes effect when the load request in flight has been answered.
- `MERGE`, `UPDATE` and `DELETE` are not affected by the insert mode; they always use SQL statements.
- With `non_transactional_insert=false` the rows go to a temporary table together with the identifier of
  their writer, and only the rows of successful writers are copied to the target. This is the mechanism
  Trino's fault-tolerant execution relies on, see [Fault-tolerant execution](#fault-tolerant-execution).
- `varbinary` values are sent as hexadecimal text and decoded with `unhex`. `timestamp` values
  with more than 6 fractional digits are rounded to microseconds.

#### Stream Load on Doris

The catalog properties, strict mode and retries of a batch are the same, and so is the clean-up after a failure, except
with separate storage (see below). What differs:

| Area | On Doris |
|---|---|
| Load | One request, `/api/<db>/<table>/_stream_load` with `two_phase_commit: true`, which leaves the transaction prepared |
| Commit and abort | `/api/<db>/_stream_load_2pc` with the headers `label` and `txn_operation`, on any backend |
| A commit request without an answer | Doris refuses to commit a transaction twice, and says the same of an aborted one. The connector therefore looks the transaction up with `SHOW TRANSACTION`, and repeats the commit only when it is still open. |
| Visibility | Doris answers a commit some milliseconds before queries see the rows. The statement waits for them, for at most `olap.stream-load.timeout`. After that an `INSERT` still succeeds, because its rows are committed, and logs a warning. A statement that writes through a temporary table fails instead, because copying the table too early would lose rows. |
| Column names | A name with a dot is refused: Doris would store `NULL` in that column without an error. |
| `varbinary` | Cannot be written: Doris tables have no such columns. |
| Left-over transactions | `SHOW TRANSACTION FROM <db> WHERE LABEL LIKE 'trino_%'` lists them for the user of the catalog (`PRECOMMITTED`). Not with separate storage, see below. |

**Separate storage (cloud mode).** Such a Doris refuses `LIKE` in `SHOW TRANSACTION` and only finds a transaction by
its exact label. Commits are not affected, because the connector knows the labels it commits. After a failed query the
coordinator cannot search for transactions that are still prepared. Writers that are still running abort their own; what
other writers had prepared stays invisible, and the command above does not list it. Do not count on it being gone after
the hour described below: with the limit set to 20 seconds, a prepared load on Doris 4.1.6 was still there after 100.

**Long statements need a longer limit on Doris.** A prepared transaction expires after one hour by default
(`stream_load_default_precommit_timeout_second` of the frontend, 3600). The transactions of a statement are
committed at its end, so the first ones of an `INSERT` that runs longer are gone by then. The connector checks all
of them before the first commit, and such a statement fails without leaving rows. Raise the setting above the
duration of your longest statement (`ADMIN SET FRONTEND CONFIG`, and `fe.conf` to keep it after a restart). It
applies to the transactions that begin afterwards.

### DELETE, UPDATE and MERGE

A `DELETE` or `UPDATE` whose `WHERE` clause can be pushed down completely, and whose assignments are
constants, is sent as one remote statement. Whether the remote database accepts it depends on the table model:

| Statement | StarRocks |
|---|---|
| `DELETE ... WHERE` as one statement | tested on `PRIMARY` and `DUPLICATE` tables; StarRocks reports a row count of 0 for a `DUPLICATE` table. With an expression in the condition, such as `LIKE` or `b % 10 = 0`, only `PRIMARY` tables |
| `UPDATE ... WHERE` as one statement | `PRIMARY` tables |
| `DELETE` without `WHERE` | runs as `TRUNCATE TABLE` |

Every other `DELETE` or `UPDATE` (a predicate Trino has to evaluate, an assignment such as
`SET amount = amount + 1`) and every `MERGE` is executed row by row: Trino reads the affected rows and sends
batched `DELETE`, `UPDATE` and `INSERT` statements that identify each row by the table key. This requires a
`PRIMARY` key table, or for `DELETE` a `UNIQUE` key table; on other tables the statement fails with
`The connector can not perform merge on the target table without primary keys`. It is not atomic, and it is
slow for many rows because StarRocks is not built for single-row changes. Prefer statements
that are pushed down as a whole, or `system.execute`.

### Fault-tolerant execution

The connector works with Trino's fault-tolerant execution (`retry-policy=TASK` or `QUERY`), like Trino's
MySQL connector. Queries that only read need nothing: a retried task runs its remote query again.

Writes need one setting, because this connector's default differs from the MySQL connector's:

```properties
insert.non-transactional-insert.enabled=false
```

Without it, Trino refuses `INSERT` and `CREATE TABLE AS` on a cluster with a retry policy
(`Query and task retries are incompatible with non-transactional inserts`). With it, every writer's rows
go to a temporary table together with the writer's identifier, and the coordinator copies only the rows of
the writers that succeeded to the target, with one `INSERT ... SELECT`. A task that is retried therefore
cannot leave its rows twice. This holds for both insert modes; with Stream Load every writer commits its
loads into the temporary table. The price is that every row is written twice.

`MERGE` and the `UPDATE` and `DELETE` statements that Trino executes row by row are refused with a retry
policy (`Query and task retries are incompatible with non-transactional merge`): they have no transactional
implementation, and a retried task could apply its changes twice. An `UPDATE` or `DELETE` that is sent
to StarRocks as one statement works as always.

Tested with `retry-policy=TASK` and with `retry-policy=QUERY`, using Trino's own failure recovery tests for
JDBC connectors, with JDBC and with Stream Load writes: injected task failures, failed requests and request
timeouts during `SELECT`, `CREATE TABLE AS` and `INSERT`.

### Procedures

- `system.execute('statement')` runs a statement in the remote database as written.
- `system.flush_metadata_cache()` clears the metadata cache.

```sql
CALL olap.system.execute('ALTER TABLE sales.orders SET ("replication_num" = "1")');
```

### Table functions

`system.query` runs a query in the remote database as written and returns its result:

```sql
SELECT * FROM TABLE(olap.system.query(query => 'SELECT status, bitmap_union_count(to_bitmap(user_id)) FROM sales.orders GROUP BY status'));
```

The column types of the result are the ones StarRocks gives the query: `sum` over a `DECIMAL(15,2)` is a
`decimal(38,2)`, `avg` over it a `decimal(38,8)`, `count` a `bigint`. Two things differ from a table:

- A `LARGEINT` value in a query result is returned as `varchar`, because StarRocks sends it as text
  there. Cast it in the remote query, for example `CAST(x AS DECIMAL(38,0))`, to get a number.
- The query runs with StarRocks' semantics, not Trino's: a `sum` over `BIGINT` that overflows wraps around
  there, where the pushed-down `sum` of this connector fails.

## Performance

### Pushdown

With `olap.case-sensitive-strings=true`, the connector pushes down:

- **Predicates** on numbers, dates, timestamps, booleans and strings: `=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`,
  `NOT IN`, `BETWEEN`, `IS NULL`. Trino does not re-check them.
- **`LIKE` and `NOT LIKE`** on strings with a constant pattern, with or without `ESCAPE`. StarRocks has no
  `ESCAPE` clause and always treats the backslash as the escape character, so the pattern is rewritten: a
  literal `%`, `_` or backslash is sent with a backslash before it. `name LIKE '50!%\_%' ESCAPE '!'`
  becomes `name LIKE '50\%\\_%'` remotely. Apart from that StarRocks matches as Trino does:
  case-sensitive, `_` for one character whatever its length in bytes, wildcards also for line breaks.
  `NOT` is pushed down around these and the other predicates only when the whole predicate under it is
  evaluated remotely. It stays in Trino when the predicate compares two `DOUBLE` columns with `<`, `<=`, `>`
  or `>=`: StarRocks reads `NOT (x < y)` as `x >= y`, which loses the rows that hold `NaN`.
- **`IS NULL` and `IS NOT NULL` over an expression**, such as `(a = 1 OR name LIKE 'x%') IS NULL`, when the
  expression under it is evaluated remotely as a whole. StarRocks follows the same three-valued logic as
  Trino: `false AND NULL` is false, `true OR NULL` is true.
  Left to Trino: a pattern that is not a constant, and a pattern with a character outside the Basic
  Multilingual Plane (such as an emoji), where Trino is not consistent with itself.
- **Arithmetic, `coalesce` and casts**, in filters and under aggregations, such as `sum(quantity * price)`,
  `price * (1 - discount) > 100`, `id % 10 = 3` or `GROUP BY coalesce(status, 'unknown')`:
  - `+`, `-`, `*` over integers and decimals, and `%` over integers with a positive constant;
  - `coalesce` over integers, decimals and strings;
  - casts from an integer to a wider integer or a decimal, and from a decimal to one with at least its scale.

  Only when the types of the columns and the values of the constants prove that nothing can overflow. Trino
  fails a query on overflow; StarRocks returns a wrong number for `BIGINT` and `NULL` for decimals. So
  `quantity * price` over `integer` and `decimal(12, 2)` is pushed down, but `integer_column + 1` and
  `bigint_column * 2` are not. `CAST(integer_column AS bigint) + 1` is.
- **Aggregations** with any grouping columns: `count(*)`, `count(x)`, `count(DISTINCT x)`, `min` and `max`
  (not over `REAL` or `DOUBLE`), `sum`, `avg` over integers and floating point, and `stddev_pop`, `var_pop`,
  `stddev`, `stddev_samp`, `variance`, `var_samp` over integer and `DOUBLE` columns (not `REAL` or decimals).
- **Top-N**: `ORDER BY ... LIMIT` on any orderable column except `REAL` and `DOUBLE`. `NULLS FIRST` or
  `NULLS LAST` is always written out, because Trino sorts NULLs last by default and StarRocks sorts them first.
- **Joins**: inner, left and right joins on numeric and string columns.
- **Limit**.
- **Widening casts** between integer types and between `varchar` lengths, which Trino inserts when
  columns of different width are compared or summed.

Not pushed down, because the result could differ from Trino's:

- `avg` over a decimal: the remote division rounds to a different scale. See
  [Average over decimals](#average-over-decimals) for an option that pushes it down as a sum and a count.
- `min` and `max` over `REAL` or `DOUBLE`: StarRocks returns the largest finite number, not `-Infinity`, for
  the maximum of negative infinities.
- `ORDER BY ... LIMIT` on a `REAL` or `DOUBLE` column: StarRocks does not order `NaN` after all other numbers,
  as Trino does.
- Arithmetic that could overflow, any division (Trino rounds differently and fails on a division by zero),
  arithmetic over `DOUBLE`, and expressions over `LARGEINT` columns, whose values may not fit `decimal(38, 0)`.
- `FULL OUTER JOIN`, joins with `IS NOT DISTINCT FROM`, and anything on a `REAL` column.

Window functions cannot be pushed down: Trino 484 offers connectors no way to take over a window function,
and that includes the "top N per group" shape (`row_number() OVER (PARTITION BY ...)` with a filter on the
row number). Trino reads all the rows the window needs and computes it itself. When that is too slow, run
the statement in StarRocks with the [`query` table function](#table-functions):

```sql
SELECT * FROM TABLE(olap.system.query(query => '
    SELECT * FROM (
        SELECT o.*, row_number() OVER (PARTITION BY status ORDER BY amount DESC) AS rn FROM sales.orders o
    ) t WHERE rn <= 3'));
```

Use `EXPLAIN` to check a query. A fully pushed-down query is a single `TableScan` without `Aggregate`,
`Filter`, `TopN` or `Join` nodes above it.

### Latency of short queries

Trino adds a fixed cost to every query, whatever is pushed down: it opens a connection to the frontend and
looks up the tables and columns the query uses. For a lookup that StarRocks answers in a few milliseconds,
that overhead was measured at 80 to 100 ms on a Kubernetes cluster.

Set `metadata.cache-ttl` to remove the metadata queries from all but the first query, for example
`metadata.cache-ttl=10m`. The price is that tables and columns created or changed outside of Trino are seen
with that delay; changes made through this catalog are seen at once, and
`CALL olap.system.flush_metadata_cache()` clears the cache. The cache is off by default.

The connector has no connection pool, and none is planned: every query opens its own connections. This
matters for queries of a few milliseconds, and more with TLS and an LDAP user, where each connection is
also a TLS handshake and an LDAP bind. A pool would add code that has to be adapted to every new Trino
version, which the connector keeps as small as it can.

### Average over decimals

| Property | Session property | Default |
|---|---|---|
| `olap.convert-avg-to-sum-count` | `convert_avg_to_sum_count` | `false` |

When enabled, `avg(x)` over a decimal column is pushed down as `sum(x)` and `count(x)`, and Trino divides the
two. The sum and the count are exact, and the division is Trino's own decimal division, which rounds half
away from zero to the scale of the column, exactly like Trino's `avg`. The plan then shows a `Project` above
the `TableScan` instead of an `Aggregate`.

One difference remains: the sum has to fit 38 digits. Trino's own `avg` can average values whose sum does not
fit; with this option such a query fails with an out-of-range error instead of returning a result. An average
with a `FILTER` clause is not converted and is computed by Trino.

### Overflow of sums

StarRocks computes `sum` over `BIGINT` and `DECIMAL(38,s)` in fixed-width types and wraps around
silently on overflow, where Trino fails the query. The connector sums integers as `LARGEINT` and
wide decimals as `DECIMAL(76,s)`, and fails the query when the result does not fit the Trino type.

### Table statistics

Only the row count is available (`information_schema.tables`). It is an estimate maintained by the remote
database and may lag behind recent loads.

## Semantics the pushdown relies on

Verified on StarRocks 4.2.1 and Doris 4.1.5, and re-checked by the test suite (see [TEST.md](TEST.md)):

- String comparison is case-sensitive: `'Paid' = 'paid'` is false.
- Trailing spaces are significant, also in `CHAR` columns: `'a' = 'a '` is false.
- Strings are ordered by UTF-8 code point: `'I' < 'i' < 'İ' < 'ı'`. No letters are folded.
- An empty string is not `NULL`.
- `NULLS FIRST` and `NULLS LAST` are honoured.
- `information_schema.columns.COLLATION_NAME` is `NULL` for every column, which is why Trino's MySQL
  connector treats every string as case-insensitive and pushes almost nothing down.

## Limitations

- Reads are a single JDBC stream per table scan. Distributed reads are not a goal.
- By default `INSERT` sends batched `INSERT ... VALUES` statements, and with the default non-transactional
  insert a failed query can leave part of its rows written. [Stream Load](#stream-load) is faster and leaves rows
  behind only when the commit itself is interrupted, but has to be enabled and needs HTTP access to the backends.
- `MERGE` and row-by-row `UPDATE` and `DELETE` are not atomic.
- Column types cannot be changed.
- Remote views can be read; creating views through Trino is not supported.
- Connection properties keep the `mysql.` prefix of the MySQL connector.
