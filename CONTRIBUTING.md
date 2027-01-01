# Contributing

Bug reports, questions and pull requests are welcome. Report security problems [privately](SECURITY.md).

## Reporting a bug

Please include the versions of the connector, Trino and StarRocks or Doris, the catalog properties without passwords,
the remote table definition (`SHOW CREATE TABLE`), the query, and what you expected. For a wrong result or a missing
pushdown, add the output of `EXPLAIN`.

## Design rules

- **Correct before fast.** A pushed-down query must return what Trino would have computed itself. What cannot be
  shown to be the same stays in Trino. Edge cases such as `NULL`, `NaN`, overflow, trailing spaces and characters
  outside ASCII need a test.
- **Do not edit `src/main/java/io/trino/plugin/mysql/`.** These are unmodified sources of Trino. Changes go into
  `src/main/java/io/fatihmete/trino/olap/`, by subclassing.
- **Keep the difference to Trino small.** Every override has to be maintained for every new Trino version. Discuss a
  large feature in an issue first.
- **What differs between databases belongs in the dialect** (`OlapDialect`), not in the client.
- Distributed reads and a connection pool are not goals.

[REPORT.md](REPORT.md) lists how StarRocks and Doris behave where it matters for the connector. Add what you find.

## Building and testing

The [README](README.md#build) describes the build. The code checks run with it; this fixes the formatting:

```bash
./mvnw airstyle:format -Dair.check.skip-enforcer=true
```

The integration tests need Docker, and [TEST.md](TEST.md) explains how they are organised. Running all of them at once
takes a lot of memory. Run single classes while you work:

```bash
./mvnw -Dair.check.skip-all=true test -Dtest=TestOlapMySqlPushdown
```

## Pull requests

- Add or change a test for every change in behaviour, for both databases where it applies.
- Update `DOCUMENTATION.md` when a property, a type mapping or a limitation changes.
- After a change to `pom.xml`, regenerate `patches/` with `scripts/make-patches.sh`.
- Say which tests you ran, and against which database versions. Only the code checks and the tests that need no
  database run automatically, after the merge.

Contributions are accepted under the [Apache License 2.0](LICENSE).
