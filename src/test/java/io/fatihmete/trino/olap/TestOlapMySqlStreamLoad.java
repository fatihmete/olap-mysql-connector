/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.fatihmete.trino.olap;

import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.testing.QueryFailedException;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * INSERT and CREATE TABLE AS through Stream Load ({@code olap.insert-mode=STREAM_LOAD}).
 * The batch size is tiny so that a writer needs many load transactions.
 */
class TestOlapMySqlStreamLoad
        extends BaseOlapMySqlTest
{
    @Override
    protected Map<String, String> connectorProperties()
    {
        return ImmutableMap.<String, String>builder()
                .putAll(streamLoadProperties())
                .put("olap.stream-load.batch-size", "16kB")
                .buildOrThrow();
    }

    @Test
    void testAllTypes()
    {
        // Doris tables cannot have VARBINARY columns
        String binaryColumn = isDoris() ? "" : ", c_varbinary varbinary";
        assertUpdate(
                """
                CREATE TABLE sl_types (
                    id integer,
                    c_boolean boolean,
                    c_tinyint tinyint,
                    c_smallint smallint,
                    c_bigint bigint,
                    c_real real,
                    c_double double,
                    c_decimal decimal(38, 10),
                    c_short_decimal decimal(9, 2),
                    c_date date,
                    c_timestamp timestamp(6),
                    c_timestamp_3 timestamp(3),
                    c_varchar varchar,
                    c_varchar_10 varchar(10),
                    c_json json%s)
                WITH (distributed_by = ARRAY['id'])
                """.formatted(binaryColumn));
        assertUpdate(
                """
                INSERT INTO sl_types VALUES
                (1, true, 127, 32767, 9223372036854775807, REAL '1.5', 1.25e0,
                 DECIMAL '9999999999999999999999999999.9999999999', DECIMAL '-1234567.89',
                 DATE '2024-02-29', TIMESTAMP '2024-02-29 23:59:59.123456', TIMESTAMP '2024-02-29 23:59:59.123',
                 'İstanbul ığüşöç 😀 "quoted" \\ back', 'ıııııııııı', JSON '{"a":[1,2,{"b":"ç \\"q\\""}]}'%s),
                (2, false, -128, -32768, -9223372036854775808, REAL '-0.25', -1e300,
                 DECIMAL '-9999999999999999999999999999.9999999999', DECIMAL '0.01',
                 DATE '0001-01-01', TIMESTAMP '0001-01-01 00:00:00.000001', TIMESTAMP '1970-01-01 00:00:00.000',
                 '', '', JSON '[]'%s),
                (3, NULL, NULL, NULL, NULL, nan(), infinity(), NULL, NULL, NULL, NULL, NULL,
                 'line\nbreak\ttab' || chr(1) || chr(127), NULL, JSON '"text"'%s),
                (4, NULL, NULL, NULL, NULL, NULL, -infinity(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, JSON '12'%s),
                (5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL%s)
                """.formatted(
                        isDoris() ? "" : ", X'00FF10'",
                        isDoris() ? "" : ", X''",
                        isDoris() ? "" : ", X'C3'",
                        isDoris() ? "" : ", NULL",
                        isDoris() ? "" : ", NULL"),
                5);

        assertThat(query(
                """
                SELECT id, c_boolean, c_tinyint, c_smallint, c_bigint, c_real, c_decimal, c_short_decimal, c_date,
                       CAST(c_timestamp AS timestamp(6)), CAST(c_timestamp_3 AS timestamp(6)), CAST(c_varchar AS varchar), CAST(c_varchar_10 AS varchar), json_format(c_json)
                FROM sl_types WHERE id <= 2
                """))
                .matches(
                        """
                        VALUES
                        (1, true, TINYINT '127', SMALLINT '32767', 9223372036854775807, REAL '1.5',
                         DECIMAL '9999999999999999999999999999.9999999999', CAST(-1234567.89 AS decimal(9, 2)),
                         DATE '2024-02-29', TIMESTAMP '2024-02-29 23:59:59.123456', TIMESTAMP '2024-02-29 23:59:59.123000',
                         VARCHAR 'İstanbul ığüşöç 😀 "quoted" \\ back', VARCHAR 'ıııııııııı', VARCHAR '{"a":[1,2,{"b":"ç \\"q\\""}]}'),
                        (2, false, TINYINT '-128', SMALLINT '-32768', -9223372036854775808, REAL '-0.25',
                         DECIMAL '-9999999999999999999999999999.9999999999', CAST(0.01 AS decimal(9, 2)),
                         DATE '0001-01-01', TIMESTAMP '0001-01-01 00:00:00.000001', TIMESTAMP '1970-01-01 00:00:00.000000',
                         VARCHAR '', VARCHAR '', VARCHAR '[]')
                        """);
        assertThat(query("SELECT id, c_double FROM sl_types WHERE id IN (1, 2)")).matches("VALUES (1, 1.25e0), (2, -1e300)");
        assertThat(query("SELECT id, c_real, c_double FROM sl_types WHERE id IN (3, 4)"))
                .matches("VALUES (3, CAST(nan() AS real), infinity()), (4, CAST(NULL AS real), -infinity())");
        assertThat(query("SELECT CAST(c_varchar AS varchar) = 'line\nbreak\ttab' || chr(1) || chr(127) FROM sl_types WHERE id = 3")).matches("VALUES true");
        assertThat(query("SELECT id, json_format(c_json) FROM sl_types WHERE id IN (3, 4, 5)")).matches("VALUES (3, VARCHAR '\"text\"'), (4, VARCHAR '12'), (5, CAST(NULL AS varchar))");
        assertThat(query("SELECT count(*) FROM sl_types WHERE c_varchar IS NULL")).matches("VALUES BIGINT '2'");
        assertThat(query("SELECT count(*) FROM sl_types WHERE c_varchar = ''")).matches("VALUES BIGINT '1'");
        if (!isDoris()) {
            assertThat(query("SELECT id, c_varbinary FROM sl_types")).matches("VALUES (1, X'00FF10'), (2, X''), (3, X'C3'), (4, CAST(NULL AS varbinary)), (5, CAST(NULL AS varbinary))");
        }
        assertUpdate("DROP TABLE sl_types");
    }

    @Test
    void testTimestampWithHigherPrecisionIsRounded()
    {
        assertUpdate("CREATE TABLE sl_ts9 (id integer, ts timestamp(9))");
        assertUpdate("INSERT INTO sl_ts9 VALUES (1, TIMESTAMP '2024-01-01 00:00:00.123456789'), (2, TIMESTAMP '2024-01-01 00:00:00.999999500'), (3, TIMESTAMP '1969-12-31 23:59:59.999999499')", 3);
        assertThat(query("SELECT ts FROM sl_ts9 ORDER BY id")).ordered()
                .matches("VALUES TIMESTAMP '2024-01-01 00:00:00.123457', TIMESTAMP '2024-01-01 00:00:01.000000', TIMESTAMP '1969-12-31 23:59:59.999999'");
        assertUpdate("DROP TABLE sl_ts9");
    }

    @Test
    void testRemoteOnlyTypes()
    {
        onRemote("CREATE TABLE ${schema}.sl_remote (id INT, c_largeint LARGEINT, c_char CHAR(5), c_boolean BOOLEAN, c_datetime DATETIME) DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        assertUpdate(
                """
                INSERT INTO sl_remote VALUES
                (1, DECIMAL '99999999999999999999999999999999999999', 'ab ', true, TIMESTAMP '2024-01-01 01:02:03.000004'),
                (2, DECIMAL '-99999999999999999999999999999999999999', '', false, NULL)
                """,
                2);
        assertThat(queryRemote("SELECT id, CAST(c_largeint AS STRING), concat('[', c_char, ']'), CAST(c_boolean AS INT), CAST(c_datetime AS STRING) FROM ${schema}.sl_remote ORDER BY id"))
                .containsExactly(
                        java.util.List.of(1, "99999999999999999999999999999999999999", "[ab ]", 1, "2024-01-01 01:02:03.000004"),
                        java.util.Arrays.asList(2, "-99999999999999999999999999999999999999", "[]", 0, null));
    }

    @Test
    void testInsertAndCreateTableAsWithManyTransactions()
    {
        assertUpdate("CREATE TABLE sl_customer (custkey bigint, name varchar(25), address varchar(40), acctbal decimal(12, 2), comment varchar(117)) WITH (distributed_by = ARRAY['custkey'])");
        String firstInsert = update("INSERT INTO sl_customer SELECT custkey, name, address, CAST(acctbal AS decimal(12, 2)), comment FROM tpch.tiny.customer", 1500);
        String secondInsert = update("INSERT INTO sl_customer SELECT custkey + 10000, name, address, CAST(acctbal AS decimal(12, 2)), comment FROM tpch.tiny.customer", 1500);
        assertThat(query("SELECT count(*), count(DISTINCT custkey), sum(acctbal), CAST(min(comment) AS varchar), CAST(max(address) AS varchar) FROM sl_customer"))
                .matches("SELECT 2 * count(*), 2 * count(DISTINCT custkey), 2 * sum(CAST(acctbal AS decimal(12, 2))), CAST(min(comment) AS varchar), CAST(max(address) AS varchar) FROM tpch.tiny.customer");
        assertLoadTransactions(firstInsert, "VISIBLE");
        assertLoadTransactions(secondInsert, "VISIBLE");
        assertUpdate("DROP TABLE sl_customer");

        String createTableAs = update(
                """
                CREATE TABLE sl_orders WITH (key_type = '%s', keys = ARRAY['orderkey'], distributed_by = ARRAY['orderkey'])
                AS SELECT orderkey, custkey, CAST(totalprice AS decimal(12, 2)) AS totalprice, orderdate, comment FROM tpch.tiny.orders
                """.formatted(uniqueKeyType()),
                15000);
        assertThat(query("SELECT count(*), sum(totalprice), min(orderdate), CAST(max(comment) AS varchar) FROM sl_orders"))
                .matches("SELECT count(*), sum(CAST(totalprice AS decimal(12, 2))), min(orderdate), CAST(max(comment) AS varchar) FROM tpch.tiny.orders");
        assertThat(query("SHOW TABLES LIKE 'tmp_trino_%'")).returnsEmptyResult();
        assertLoadTransactions(createTableAs, "VISIBLE");
        assertUpdate("DROP TABLE sl_orders");
    }

    /**
     * Doris answers a commit before queries see the rows. The connector waits for them.
     */
    @Test
    void testRowsAreVisibleWhenTheStatementEnds()
    {
        assertUpdate("CREATE TABLE sl_visible (id bigint, name varchar(10)) WITH (key_type = '" + uniqueKeyType() + "', keys = ARRAY['id'], distributed_by = ARRAY['id'])");
        for (int row = 1; row <= 30; row++) {
            assertUpdate("INSERT INTO sl_visible VALUES (" + row + ", 'x')", 1);
            assertThat(query("SELECT count(*) FROM sl_visible")).matches("VALUES BIGINT '" + row + "'");
        }
        assertUpdate("DROP TABLE sl_visible");
    }

    @Test
    void testEmptyInsert()
    {
        assertUpdate("CREATE TABLE sl_empty (id bigint, name varchar(10))");
        assertUpdate("INSERT INTO sl_empty SELECT nationkey, 'x' FROM tpch.tiny.nation WHERE nationkey < 0", 0);
        assertThat(query("SELECT count(*) FROM sl_empty")).matches("VALUES BIGINT '0'");
        assertUpdate("DROP TABLE sl_empty");
    }

    @Test
    void testFailedInsertWritesNothing()
    {
        // varchar(2) becomes VARCHAR(8) remotely: five two-byte characters pass Trino's length check and are too long remotely
        assertUpdate("CREATE TABLE sl_atomic (id bigint, v varchar(2), padding varchar(117)) WITH (distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO sl_atomic VALUES (0, 'ok', 'before')", 1);
        // the offending row is the last of 1500, so many transactions are already prepared when it fails
        String insert =
                """
                INSERT INTO sl_atomic
                SELECT custkey, IF(custkey = 1500, 'ııııı', 'ok'), comment FROM tpch.tiny.customer
                """;
        assertThatThrownBy(() -> getQueryRunner().execute(insert))
                .hasMessageContaining("Stream Load failed to load into " + schema + ".sl_atomic")
                // the reason the remote database gives for the rejected row is part of the message
                .hasMessageMatching("(?s).*(Value length is beyond the capacity|the length of input is too long than schema).*");
        assertThat(query("SELECT id FROM sl_atomic")).matches("VALUES BIGINT '0'");
        String failedInsert = ((QueryFailedException) catchThrowable(() -> getQueryRunner().execute(insert.replace("'ok'", "'no'")))).getQueryId().getId();
        assertThat(query("SELECT id FROM sl_atomic")).matches("VALUES BIGINT '0'");
        assertLoadTransactions(failedInsert, "ABORTED");
        // the table is still writable
        assertUpdate("INSERT INTO sl_atomic VALUES (1, 'ok', 'after')", 1);
        assertThat(query("SELECT count(*) FROM sl_atomic")).matches("VALUES BIGINT '2'");
        assertUpdate("DROP TABLE sl_atomic");
    }

    /**
     * StarRocks refuses to drop a table while a load into it is committed but not visible yet. That moment cannot be
     * brought about on purpose, so this looks at the statements StarRocks received.
     */
    @Test
    void testTemporaryTablesAreDroppedWithForce()
    {
        assumeFalse(isDoris(), "reads the audit log of StarRocks");
        assumeTrue(server.runsInContainer(), "reads the audit log in the container");
        Session transactional = Session.builder(getSession())
                .setCatalogSessionProperty("olap", "non_transactional_insert", "false")
                .build();
        assertUpdate("CREATE TABLE sl_force (id bigint) WITH (distributed_by = ARRAY['id'])");
        // one insert that succeeds and one that is rolled back
        assertUpdate(transactional, "INSERT INTO sl_force SELECT nationkey FROM tpch.tiny.nation", 25);
        assertQueryFails(transactional, "INSERT INTO sl_force SELECT 1 / (nationkey - 24) FROM tpch.tiny.nation", "Division by zero");
        assertThat(query("SELECT count(*) FROM sl_force")).matches("VALUES BIGINT '25'");
        assertUpdate("DROP TABLE sl_force");

        assertEventually(new Duration(1, MINUTES), () -> {
            List<String> drops = server.executeInContainer("bash", "-c", "cat /data/deploy/starrocks/fe/log/fe.audit.log*").lines()
                    .filter(line -> line.contains("DROP TABLE") && line.contains(schema))
                    .toList();
            assertThat(drops.stream().filter(line -> line.contains("tmp_trino_"))).isNotEmpty().allMatch(line -> line.contains("FORCE"));
            // the table of a user goes to the recycle bin as usual
            assertThat(drops.stream().filter(line -> line.contains("sl_force"))).isNotEmpty().noneMatch(line -> line.contains("FORCE"));
        });
    }

    @Test
    void testTransactionalInsertThroughTemporaryTable()
    {
        Session session = Session.builder(getSession())
                .setCatalogSessionProperty("olap", "non_transactional_insert", "false")
                .build();
        assertUpdate("CREATE TABLE sl_tx (id bigint, name varchar(25)) WITH (key_type = '" + uniqueKeyType() + "', keys = ARRAY['id'], distributed_by = ARRAY['id'])");
        assertUpdate(session, "INSERT INTO sl_tx SELECT nationkey, name FROM tpch.tiny.nation", 25);
        assertThat(query("SELECT count(*), sum(id) FROM sl_tx")).matches("VALUES (BIGINT '25', BIGINT '300')");
        assertUpdate("DROP TABLE sl_tx");
    }

    @Test
    void testColumnNamesThatAreNotIdentifiers()
    {
        if (isDoris()) {
            assertUpdate("CREATE TABLE sl_dot (id bigint, \"a.b\" integer)");
            assertThat(query("INSERT INTO sl_dot VALUES (1, 10)")).failure().hasMessageContaining("Stream Load cannot write column 'a.b' on Doris");
            assertUpdate("INSERT INTO sl_dot (id) VALUES (1)", 1);
            assertUpdate("DROP TABLE sl_dot");
        }
        String dot = isDoris() ? "a b" : "a.b";
        assertUpdate("CREATE TABLE sl_names (\"sipariş no\" bigint, \"select\" varchar(10), \"a.b\" integer, \"x y-z\" integer) WITH (distributed_by = ARRAY['sipariş no'])".replace("a.b", dot));
        assertUpdate("INSERT INTO sl_names VALUES (1, 'x', 10, 100), (2, NULL, 20, 200)", 2);
        assertUpdate("INSERT INTO sl_names (\"a.b\", \"sipariş no\") VALUES (30, 3)".replace("a.b", dot), 1);
        assertThat(query("SELECT \"sipariş no\", CAST(\"select\" AS varchar), \"a.b\", \"x y-z\" FROM sl_names".replace("a.b", dot)))
                .matches("VALUES (BIGINT '1', VARCHAR 'x', 10, 100), (2, NULL, 20, 200), (3, NULL, 30, NULL)");
        assertUpdate("DROP TABLE sl_names");
    }

    @Test
    void testInsertSubsetOfColumnsUsesDefaults()
    {
        onRemote("CREATE TABLE ${schema}.sl_defaults (id INT, status VARCHAR(10) DEFAULT 'new', qty INT) DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        assertUpdate("INSERT INTO sl_defaults (id) VALUES (1)", 1);
        assertUpdate("INSERT INTO sl_defaults (qty, id) VALUES (5, 2)", 1);
        assertThat(query("SELECT id, CAST(status AS varchar), qty FROM sl_defaults")).matches("VALUES (1, VARCHAR 'new', CAST(NULL AS integer)), (2, 'new', 5)");
    }

    @Test
    void testMergeAndDeleteUseJdbc()
    {
        assertUpdate("CREATE TABLE sl_dml (id bigint, name varchar(10), amount bigint) WITH (key_type = '" + uniqueKeyType() + "', keys = ARRAY['id'], distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO sl_dml VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)", 3);
        assertUpdate("UPDATE sl_dml SET amount = amount + 1 WHERE name IN ('a', 'b')", 2);
        assertUpdate(
                """
                MERGE INTO sl_dml t USING (VALUES (1, 'a1', 0), (4, 'new', 40)) s(id, name, amount) ON t.id = s.id
                WHEN MATCHED THEN DELETE
                WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.name, s.amount)
                """,
                2);
        assertThat(query("SELECT * FROM sl_dml")).skippingTypesCheck().matches("VALUES (BIGINT '2', 'b', BIGINT '21'), (3, 'c', 30), (4, 'new', 40)");
        assertUpdate("DROP TABLE sl_dml");
    }

    /**
     * Runs a statement and returns the identifier of its query.
     */
    private String update(String sql, long expectedCount)
    {
        var result = getDistributedQueryRunner().executeWithPlan(getSession(), sql);
        assertThat(result.result().getUpdateCount()).hasValue(expectedCount);
        return result.queryId().getId();
    }

    /**
     * The query needed several load transactions, and all of them ended in the given state.
     */
    private void assertLoadTransactions(String queryId, String expectedStatus)
    {
        // the writers of a failed query abort their transactions when their tasks end, shortly after the query has failed
        assertEventually(new Duration(1, MINUTES), () -> {
            assertThat(loadTransactions("trino_" + queryId + "_").values())
                    .hasSizeGreaterThan(1)
                    .allSatisfy(status -> assertThat(status).isEqualTo(expectedStatus));
        });
    }
}
