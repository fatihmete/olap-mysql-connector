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

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Arithmetic, coalesce and casts that are evaluated remotely. A remote database that computes one of them differently
 * returns wrong rows without an error, so every expression is compared with what Trino answers for the same rows, at
 * the limits of the types, and all differences are reported at once.
 */
class TestOlapMySqlExpressions
        extends BaseOlapMySqlTest
{
    private static final String ROWS =
            """
            (BIGINT '1', TINYINT '127', SMALLINT '32767', INTEGER '2147483647', BIGINT '9223372036854775807', DECIMAL '9999999999.99', DECIMAL '99999999999999.9999', CAST(DECIMAL '9999999999999999999999999999999999.9999' AS decimal(38, 4)), CAST('paid' AS varchar(20)), CAST('x' AS varchar(5))),
            (2, TINYINT '-128', SMALLINT '-32768', -2147483648, -9223372036854775807 - 1, DECIMAL '-9999999999.99', DECIMAL '-99999999999999.9999', DECIMAL '-9999999999999999999999999999999999.9999', '', NULL),
            (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
            (4, 0, 0, 0, 0, 0, 0, 0, 'Paid', ''),
            (5, 7, 7, 7, 7, 0.05, 0.0001, 0.0001, 'paid ', 'ü'),
            (6, -7, -7, -7, -7, -0.05, -0.0001, -0.0001, 'İ', '😀'),
            (7, NULL, 3, NULL, 12, NULL, 1.5, NULL, NULL, 'paid'),
            (8, 3, NULL, 5, NULL, 1.10, NULL, 2.5, 'unknown', NULL),
            (9, 1, 1, 100, 1, 12.34, 0.1000, 1, 'it''s', 'a\\b'),
            (10, -1, -1, -1, -1, 9999999999.98, 99999999999999.9998, -1, '%', '?')""";
    private static final String COLUMNS = "(id, t, s, i, b, d, e, w, v, u)";

    @Override
    protected void setUpTables()
    {
        onRemote("CREATE TABLE ${schema}.numbers (id BIGINT, t TINYINT, s SMALLINT, i INT, b BIGINT, d DECIMAL(12, 2), e DECIMAL(18, 4), w DECIMAL(38, 4), v VARCHAR(20), u VARCHAR(5), l LARGEINT, n DOUBLE) DUPLICATE KEY (id) DISTRIBUTED BY HASH (id) BUCKETS 2 PROPERTIES ('replication_num' = '1')");
    }

    @Test
    void testExpressions()
    {
        assertUpdate("INSERT INTO numbers " + COLUMNS + " SELECT id, t, s, i, b, d, e, w, v, CAST(u AS varchar(5)) FROM (VALUES " + ROWS + ") AS x " + COLUMNS, 10);
        String local = "(SELECT id, CAST(t AS tinyint) t, CAST(s AS smallint) s, i, b, CAST(d AS decimal(12, 2)) d, CAST(e AS decimal(18, 4)) e, w, v, CAST(u AS varchar(5)) u FROM (VALUES " + ROWS + ") AS x " + COLUMNS + ")";

        // evaluated remotely
        List<String> numbers = List.of(
                "CAST(t AS smallint) + 1",
                "CAST(t AS smallint) * CAST(2 AS smallint)",
                "CAST(s AS integer) * s",
                "CAST(s AS integer) - i % 1000",
                "CAST(i AS bigint) + 1",
                "CAST(i AS bigint) * i",
                "CAST(i AS bigint) * i - s",
                "1 - CAST(i AS bigint)",
                "b % 7",
                "b % 9223372036854775807",
                "i % 1",
                "t % TINYINT '5'",
                "d + d",
                "d - e",
                "d * d",
                "d * e",
                "e * e",
                "1 - d",
                "d * (1 - d)",
                "d * (1 - d) * DECIMAL '1.18'",
                "i * d",
                "b * e",
                "s * d + t",
                "d + 1",
                "d * 0",
                "d * DECIMAL '-0.5'",
                "e - DECIMAL '99999999999999.9999'",
                "coalesce(i, 0)",
                "coalesce(b, i, -1)",
                "coalesce(d, 0)",
                "coalesce(d, e, i)",
                "coalesce(d, 0) * coalesce(i, 1)",
                "coalesce(w, -1)",
                "coalesce(t, s)",
                "CAST(i AS decimal(12, 2))",
                "CAST(d AS decimal(38, 10))",
                "CAST(b AS decimal(19, 0))");
        List<String> strings = List.of("coalesce(v, 'unknown')", "coalesce(u, v)", "coalesce(v, u, '')", "coalesce(u, 'longer than five')");
        // left to Trino, because the result could overflow, be rounded or fail
        List<String> notPushedDown = List.of(
                "i + 1",
                "i * 2",
                "b + 1",
                "t + t",
                "CAST(i AS bigint) * b",
                "w + w",
                "w * d",
                "i % 0",
                "i % s",
                "b % -1",
                "d / 2",
                "i / 2",
                "d % 2",
                "CAST(e AS decimal(18, 2))",
                "CAST(d AS bigint)",
                "CAST(b AS integer)",
                "CAST(b AS decimal(18, 0))");

        List<String> queries = new ArrayList<>();
        for (String expression : ImmutableList.<String>builder().addAll(numbers).addAll(strings).build()) {
            queries.add("SELECT id, " + expression + " FROM <table>");
            queries.add("SELECT " + expression + ", count(*) FROM <table> GROUP BY 1");
            queries.add("SELECT min(" + expression + "), max(" + expression + "), count(" + expression + "), count(DISTINCT " + expression + ") FROM <table>");
            queries.add("SELECT id FROM <table> WHERE (" + expression + ") IS NULL");
            queries.add("SELECT id FROM <table> WHERE " + expression + " = (" + expression + ")");
        }
        for (String expression : numbers) {
            for (String operator : List.of("=", "<>", "<", ">=")) {
                for (String value : List.of("0", "1", "-7", "0.05", "9999999999.99")) {
                    queries.add("SELECT id FROM <table> WHERE " + expression + " " + operator + " " + value);
                }
            }
            queries.add("SELECT id FROM <table> WHERE NOT (" + expression + " > 5 OR id = 1)");
            queries.add("SELECT id FROM <table> WHERE " + expression + " BETWEEN -1 AND 100");
            // the sum of these numbers fits, or fails in both
            queries.add("SELECT sum(" + expression + ") FROM <table> WHERE id > 2");
            queries.add("SELECT id % 3, sum(" + expression + ") FROM <table> WHERE id BETWEEN 3 AND 9 GROUP BY 1");
        }
        for (String expression : strings) {
            queries.add("SELECT id FROM <table> WHERE " + expression + " = 'paid'");
            queries.add("SELECT id FROM <table> WHERE " + expression + " < 'paid'");
            queries.add("SELECT id FROM <table> WHERE " + expression + " LIKE '%i%'");
            queries.add("SELECT id FROM <table> WHERE NOT (" + expression + " <> 'unknown' AND id < 9)");
        }

        List<String> differences = queries.parallelStream()
                .map(sql -> {
                    try {
                        assertThat(query(sql.replace("<table>", "numbers"))).matches(sql.replace("<table>", local));
                        return "";
                    }
                    catch (AssertionError | RuntimeException e) {
                        return sql + ": " + e.getMessage();
                    }
                })
                .filter(difference -> !difference.isEmpty())
                .toList();
        assertThat(differences).describedAs("%s of %s queries differ from Trino", differences.size(), queries.size()).isEmpty();

        for (String expression : ImmutableList.<String>builder().addAll(numbers).addAll(strings).build()) {
            assertThat(query("SELECT " + expression + ", count(*) FROM numbers GROUP BY 1")).describedAs(expression).isFullyPushedDown();
            assertThat(query("SELECT id FROM numbers WHERE " + expression + " <> " + (strings.contains(expression) ? "'paid'" : "5"))).describedAs(expression).isFullyPushedDown();
        }
        for (String expression : notPushedDown) {
            assertThat(computeActual("EXPLAIN SELECT id FROM numbers WHERE (" + expression + ") = 1").getOnlyValue().toString()).describedAs(expression).containsPattern("Filter[A-Za-z]*\\[");
            assertThat(computeActual("EXPLAIN SELECT max(" + expression + ") FROM numbers").getOnlyValue().toString()).describedAs(expression).contains("Aggregate");
        }
        // an overflow still fails the query
        assertThat(query("SELECT id FROM numbers WHERE b + 1 > 0")).failure().hasMessageContaining("bigint addition overflow");
        assertThat(query("SELECT w + w FROM numbers")).failure().hasMessageContaining("Decimal overflow");
        assertUpdate("TRUNCATE TABLE numbers");
    }

    @Test
    void testCommonAggregations()
    {
        onRemote("CREATE TABLE ${schema}.sales (id BIGINT, quantity INT, price DECIMAL(12, 2), discount DECIMAL(12, 2), tax DECIMAL(12, 2), status VARCHAR(10), large LARGEINT) DUPLICATE KEY (id) DISTRIBUTED BY HASH (id) BUCKETS 2 PROPERTIES ('replication_num' = '1')");
        onRemote("INSERT INTO ${schema}.sales VALUES (1, 2, 10.50, 0.10, 0.18, 'paid', 170141183460469231731687303715884105727), (2, 3, 0.99, 0.00, 0.08, null, 1), (3, null, 5.00, 0.05, 0.18, 'paid', 2)");
        assertThat(query("SELECT sum(quantity * price) FROM sales")).isFullyPushedDown().matches("VALUES CAST(23.97 AS decimal(38, 2))");
        assertThat(query("SELECT sum(price * (1 - discount)) FROM sales")).isFullyPushedDown().matches("VALUES CAST(15.19 AS decimal(38, 4))");
        assertThat(query("SELECT sum(price * (1 - discount) * (1 + tax)) FROM sales")).isFullyPushedDown().matches("VALUES CAST(17.8252 AS decimal(38, 6))");
        assertThat(query("SELECT coalesce(status, 'none'), sum(quantity * price) FROM sales WHERE quantity * price > 1 GROUP BY 1"))
                .isFullyPushedDown().matches("VALUES (CAST('paid' AS varchar(10)), CAST(21.00 AS decimal(38, 2))), ('none', 2.97)");
        // a value of LARGEINT may not fit decimal(38, 0), which must fail and not become NULL
        assertThat(computeActual("EXPLAIN SELECT id FROM sales WHERE coalesce(large, 0) = 1").getOnlyValue().toString()).containsPattern("Filter[A-Za-z]*\\[");
        assertThat(computeActual("EXPLAIN SELECT max(coalesce(large, 0)) FROM sales").getOnlyValue().toString()).contains("Aggregate");
        assertThat(query("SELECT id FROM sales WHERE coalesce(large, 0) = 1")).failure().hasMessageContaining("170141183460469231731687303715884105727");
        assertThat(query("SELECT max(coalesce(large, 0)) FROM sales")).failure().hasMessageContaining("170141183460469231731687303715884105727");
        // a DELETE with such a condition is one remote statement
        assertUpdate("CREATE TABLE sales_pk WITH (key_type = '" + uniqueKeyType() + "', keys = ARRAY['id'], distributed_by = ARRAY['id']) AS SELECT coalesce(id, 0) AS id, quantity, price FROM sales", 3);
        assertUpdate("DELETE FROM sales_pk WHERE quantity * price > 5", 1);
        assertThat(query("SELECT id FROM sales_pk")).matches("VALUES BIGINT '2', 3");
        assertUpdate("DROP TABLE sales_pk");
        assertUpdate("DROP TABLE sales");
    }
}
