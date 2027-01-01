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
import io.trino.Session;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.query.QueryAssertions;
import io.trino.testing.MaterializedResult;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks that work is pushed into StarRocks and that the pushed-down result is what StarRocks itself returns.
 * <p>
 * {@code isFullyPushedDown()} asserts that the plan is a bare table scan: no Trino {@code Aggregate},
 * {@code Filter}, {@code TopN} or {@code Join} above it. It also re-runs the query with pushdown disabled
 * and compares, which checks the remote semantics against Trino's own.
 */
class TestOlapMySqlPushdown
        extends BaseOlapMySqlTest
{
    @Override
    protected void setUpTables()
    {
        onRemote(
                """
                CREATE TABLE ${schema}.orders (
                    id BIGINT NOT NULL,
                    status VARCHAR(20),
                    code CHAR(5),
                    note STRING,
                    amount DECIMAL(18, 2),
                    big DECIMAL(38, 4),
                    qty INT,
                    small SMALLINT,
                    tiny TINYINT,
                    huge LARGEINT,
                    price DOUBLE,
                    ratio FLOAT,
                    flag BOOLEAN,
                    created DATETIME,
                    day DATE
                )
                DUPLICATE KEY (id) DISTRIBUTED BY HASH (id) BUCKETS 2
                PROPERTIES ('replication_num' = '1')
                """);
        onRemote(
                """
                INSERT INTO ${schema}.orders VALUES
                (1, 'paid', 'ab', 'plain', 10.00, 1.0000, 1, 1, 1, 1, 1.5, 0.5, true, '2024-01-01 10:00:00.123456', '2024-01-01'),
                (2, 'Paid', 'AB', 'upper first', 20.50, 2.5000, 2, 2, 2, 2, 2.5, 1.5, false, '2024-01-02 00:00:00', '2024-01-02'),
                (3, 'PAID', 'ab ', 'all upper', 0.01, 99999999999999999999999999999999.9999, 3, 3, 3, 170141183460469231731687303715884105727, -1.25, 2.5, true, '2023-12-31 23:59:59.999999', '2023-12-31'),
                (4, 'paid ', 'ab', 'trailing space', 0.02, -1.0001, 2147483647, 32767, 127, -170141183460469231731687303715884105728, 0, 0, false, '1970-01-01 00:00:00', '1970-01-01'),
                (5, ' paid', 'a', 'leading space', -5.55, 0.0000, -2147483648, -32768, -128, 0, 1e300, 1, null, '9999-12-31 23:59:59', '9999-12-31'),
                (6, 'paid', '', 'duplicate status', 7.25, 3.3333, 10, 10, 10, 99999999999999999999999999999999999999, 3.75, 3, true, '2024-06-15 12:30:00', '2024-06-15'),
                (7, '', null, 'empty string', 0.00, null, 0, 0, 0, null, null, null, null, null, null),
                (8, null, 'x', null, null, null, null, null, null, null, null, null, null, null, null),
                (9, 'İ', 'İ', 'Turkish capital dotted I', 1.00, 1.0000, 1, 1, 1, 1, 1, 1, true, '2024-01-01 00:00:00', '2024-01-01'),
                (10, 'I', 'I', 'Latin capital I', 2.00, 1.0000, 1, 1, 1, 1, 1, 1, true, '2024-01-01 00:00:00', '2024-01-01'),
                (11, 'ı', 'ı', 'Turkish small dotless i', 3.00, 1.0000, 1, 1, 1, 1, 1, 1, false, '2024-01-01 00:00:00', '2024-01-01'),
                (12, 'i', 'i', 'Latin small i', 4.00, 1.0000, 1, 1, 1, 1, 1, 1, false, '2024-01-01 00:00:00', '2024-01-01'),
                (13, 'şğüöç', 'ş', 'Turkish lower', 5.00, 1.0000, 1, 1, 1, 1, 1, 1, true, '2024-01-01 00:00:00', '2024-01-01'),
                (14, 'ŞĞÜÖÇ', 'Ş', 'Turkish upper', 6.00, 1.0000, 1, 1, 1, 1, 1, 1, true, '2024-01-01 00:00:00', '2024-01-01'),
                (15, '😀 emoji', '日', 'outside the BMP', 7.00, 1.0000, 1, 1, 1, 1, 1, 1, true, '2024-01-01 00:00:00', '2024-01-01'),
                (16, 'it''s', 'a\\\\b', 'quote and backslash', 8.00, 1.0000, 1, 1, 1, 1, 1, 1, true, '2024-01-01 00:00:00', '2024-01-01'),
                (17, '50%_off', '%', 'LIKE wildcards', 9.00, 1.0000, 1, 1, 1, 1, 1, 1, true, '2024-01-01 00:00:00', '2024-01-01'),
                (18, 'refunded', 'ab', 'other status', 9999999999999999.99, 12345678901234567890.1234, 5, 5, 5, 5, 0.1, 0.1, false, '2024-03-10 08:00:00', '2024-03-10'),
                (19, 'Refunded', 'ab', 'other status upper', -9999999999999999.99, -12345678901234567890.1234, 5, 5, 5, 5, 0.2, 0.2, false, '2024-03-10 08:00:00', '2024-03-10'),
                (20, 'paid', 'ab', 'third paid', 1.99, 0.0001, 7, 7, 7, 7, 0.3, 0.3, null, '2024-03-11 08:00:00', '2024-03-11')
                """);
        onRemote(
                """
                CREATE TABLE ${schema}.statuses (
                    status VARCHAR(30),
                    label VARCHAR(50),
                    rank_no INT
                )
                DUPLICATE KEY (status) DISTRIBUTED BY HASH (status) BUCKETS 1
                PROPERTIES ('replication_num' = '1')
                """);
        onRemote(
                """
                INSERT INTO ${schema}.statuses VALUES
                ('paid', 'lower', 1), ('Paid', 'capitalized', 2), ('paid ', 'trailing space', 3),
                ('İ', 'dotted', 4), ('i', 'latin', 5), ('', 'empty', 6), (null, 'null', 7), ('missing', 'no orders', 8)
                """);
    }

    // The two queries this connector was started for

    @Test
    void testGroupByTextIsFullyPushedDown()
    {
        assertThat(query("SELECT status, count(*), sum(amount) FROM orders GROUP BY status")).isFullyPushedDown();
        assertSameAsRemote("SELECT status, count(*), sum(amount) FROM orders GROUP BY status");
    }

    @Test
    void testFilteredGroupByTextIsFullyPushedDown()
    {
        assertThat(query("SELECT status, count(*), sum(amount) FROM orders WHERE status = 'paid' GROUP BY status")).isFullyPushedDown();
        assertSameAsRemote("SELECT status, count(*), sum(amount) FROM orders WHERE status = 'paid' GROUP BY status");
    }

    @Test
    void testStringPredicates()
    {
        // case, trailing and leading spaces, empty string, NULL
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = 'paid'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = 'Paid'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = 'PAID'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = 'paid '");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = ' paid'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = ''");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status IS NULL");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status IS NOT NULL");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status <> 'paid'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status IN ('paid', 'PAID', 'refunded', '')");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status NOT IN ('paid', 'PAID')");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = 'paid' OR status IS NULL");
        // ranges rely on the remote ordering being by code point
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status > 'paid'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status >= 'paid'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status < 'paid'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status <= 'Paid'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status BETWEEN 'A' AND 'q'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status > 'paid' AND status < 'paid!'");
        // Turkish letters are four distinct values
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = 'İ'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = 'I'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = 'ı'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = 'i'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status IN ('İ', 'ı')");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status >= 'i' AND status <= 'ı'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = 'şğüöç'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = 'ŞĞÜÖÇ'");
        // other unicode and characters that need escaping in a literal
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = '😀 emoji'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status > '😀'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = 'it''s'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE status = '50%_off'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE note = 'trailing space'");
        // a backslash is an ordinary character in Trino and an escape character in a StarRocks literal
        assertThat(query("SELECT id FROM orders WHERE code = 'a\\b'")).isFullyPushedDown();
        assertSameAsRemote("SELECT id FROM orders WHERE code = 'a\\b'", "SELECT id FROM ${schema}.orders WHERE code = 'a\\\\b'", false);
    }

    @Test
    void testCharColumnIsReadAsVarchar()
    {
        assertThat(computeScalar("SELECT data_type FROM information_schema.columns WHERE table_schema = '" + schema + "' AND table_name = 'orders' AND column_name = 'code'"))
                .isEqualTo("varchar(5)");
        // StarRocks does not pad CHAR: 'ab' and 'ab ' are different values
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE code = 'ab'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE code = 'ab '");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE code = ''");
        assertPushedDownSameAsRemote("SELECT code, count(*) FROM orders GROUP BY code");
        assertThat(computeActual("SELECT id FROM orders WHERE code = 'ab '").getOnlyValue()).isEqualTo(3L);
    }

    /**
     * LIKE with a constant pattern is pushed down. StarRocks has no ESCAPE clause and always treats the backslash
     * as the escape character, so the pattern is rewritten. Every pattern is checked against what Trino itself
     * answers for the same values.
     */
    @Test
    void testLike()
    {
        List<String> values = List.of(
                "'abc'",
                "'a%c'",
                "'a_c'",
                "'a\\c'",
                "'aüc'",
                "'a😀c'",
                "'a' || chr(10) || 'c'",
                "'ABC'",
                "''",
                "CAST(NULL AS varchar)",
                "'a.c'",
                "'a*c'",
                "'a[c'",
                "'a(c'",
                "'abc '",
                "'a\\%c'",
                "'a' || chr(13) || 'c'",
                "'ac'",
                "'a\\'",
                "'a^c'",
                "'a$c'",
                "'a|c'",
                "'a?c'",
                "'a+c'",
                "'a{1}c'",
                "'a' || chr(9) || 'c'",
                "'a\\bc'",
                "'a!c'",
                "'a\\_c'",
                "'%'",
                "'_'",
                "'\\'",
                "'a''c'",
                "'a\"c'",
                "'a\\\\c'");
        StringBuilder rows = new StringBuilder();
        for (int i = 0; i < values.size(); i++) {
            rows.append(i == 0 ? "" : ", ").append("(BIGINT '").append(i + 1).append("', CAST(").append(values.get(i)).append(" AS varchar(40)))");
        }
        assertUpdate("CREATE TABLE like_patterns (id bigint, s varchar(40)) WITH (distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO like_patterns VALUES " + rows, values.size());
        String local = "(VALUES " + rows + ") AS t (id, s)";

        List<String> patterns = List.of(
                "a_c",
                "a%c",
                "a%",
                "%",
                "",
                "abc",
                "abc%",
                "%c",
                "%b%",
                "a__c",
                "a____c",
                "_",
                "__",
                "a_%_c",
                "_%_",
                // in Trino a backslash is an ordinary character
                "a\\c",
                "a\\%c",
                "a\\_c",
                "%\\",
                "a\\",
                "\\",
                "%\\%",
                "a\\\\c",
                "%\\\\%",
                "a\\bc",
                "\\%",
                "\\_",
                // nothing else is special either
                "a.c",
                "a*c",
                "a[c",
                "a(c",
                "a^c",
                "a$c",
                "a|c",
                "a?c",
                "a+c",
                "a{1}c",
                "a.*c",
                "[a-z]%",
                "a''c",
                "a\"c",
                "%ü%",
                "_ü_",
                "ABC",
                "abc ",
                "abc_",
                "A%",
                "%C");
        for (String pattern : patterns) {
            assertLike("s LIKE '" + pattern + "'", local);
            assertLike("s NOT LIKE '" + pattern + "'", local);
        }
        List<List<String>> escaped = List.of(
                List.of("a!%c", "!"),
                List.of("a!_c", "!"),
                List.of("a!!c", "!"),
                List.of("a!%%", "!"),
                List.of("%!_%", "!"),
                List.of("a_c", "!"),
                List.of("!%", "!"),
                // the backslash as the escape character, as in MySQL
                List.of("a\\%c", "\\"),
                List.of("a\\_c", "\\"),
                List.of("a\\\\c", "\\"),
                List.of("a\\\\%", "\\"),
                List.of("a\\\\\\%c", "\\"),
                List.of("a\\\\\\\\c", "\\"),
                // a wildcard or a character of several bytes as the escape character
                List.of("a%%c", "%"),
                List.of("a__c", "_"),
                List.of("a%_c", "%"),
                List.of("aü%c", "ü"),
                List.of("aüüc", "ü"));
        for (List<String> pattern : escaped) {
            assertLike("s LIKE '" + pattern.get(0) + "' ESCAPE '" + pattern.get(1) + "'", local);
            assertLike("s NOT LIKE '" + pattern.get(0) + "' ESCAPE '" + pattern.get(1) + "'", local);
        }
        // A pattern with a character outside the Basic Multilingual Plane stays in Trino. Trino 484 is not consistent
        // with itself there: 'a😀c' LIKE '_😀_' is true for a row of a table, as in StarRocks, but false for a constant
        Map<String, String> outsideBmp = ImmutableMap.<String, String>builder()
                .put("s LIKE 'a😀_'", "id = 6")
                .put("s LIKE '_😀_'", "id = 6")
                .put("s LIKE '%😀%'", "id = 6")
                .put("s NOT LIKE '_😀%'", "s IS NOT NULL AND id <> 6")
                .buildOrThrow();
        outsideBmp.forEach((predicate, same) -> {
            assertThat(query("SELECT id FROM like_patterns WHERE " + predicate)).describedAs(predicate).isNotFullyPushedDown(FilterNode.class);
            assertThat(query("SELECT id FROM like_patterns WHERE " + predicate)).describedAs(predicate).matches("SELECT id FROM " + local + " WHERE " + same);
        });
        assertThat(query("SELECT 'a😀c' LIKE '_😀_'")).matches("VALUES false");
        // combined with other predicates
        assertLike("s LIKE 'a_c' AND id > 3 AND s NOT LIKE '%.%'", local);
        assertLike("s LIKE 'a\\%' OR s LIKE '!_' ESCAPE '!' OR id = 1", local);
        assertThat(query("SELECT count(*) FROM like_patterns WHERE s LIKE 'a\\%'")).matches("VALUES BIGINT '6'").isFullyPushedDown();

        // a pattern that Trino rejects is left to Trino, which fails the query
        assertThat(query("SELECT id FROM like_patterns WHERE s LIKE 'a!c' ESCAPE '!'")).failure().hasMessageContaining("Escape character must be followed by '%', '_' or the escape character itself");
        assertThat(query("SELECT id FROM like_patterns WHERE s LIKE 'abc!' ESCAPE '!'")).failure().hasMessageContaining("Escape character must be followed by '%', '_' or the escape character itself");
        assertThat(query("SELECT id FROM like_patterns WHERE s LIKE 'abc' ESCAPE '!!'")).failure().hasMessageContaining("Escape string must be a single character");
        assertThat(query("SELECT id FROM like_patterns WHERE s LIKE 'a_c' ESCAPE '😀'")).failure().hasMessageContaining("Escape string must be a single character");
        // a pattern that is not a constant stays in Trino
        assertThat(query("SELECT id FROM like_patterns WHERE 'abc' LIKE s")).isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT id FROM like_patterns WHERE 'abc' LIKE s")).matches("SELECT id FROM " + local + " WHERE 'abc' LIKE s");
        assertThat(query("SELECT id FROM like_patterns WHERE s LIKE s")).isNotFullyPushedDown(FilterNode.class);
        assertUpdate("DROP TABLE like_patterns");

        assertThat(query("SELECT id FROM orders WHERE status LIKE '%aid%'")).matches("VALUES BIGINT '1', 4, 5, 6, 2, 20").isFullyPushedDown();
        assertThat(query("SELECT id FROM orders WHERE status LIKE '50!%!_o%' ESCAPE '!'")).matches("VALUES BIGINT '17'").isFullyPushedDown();
        assertThat(query("SELECT id FROM orders WHERE status LIKE '50%\\_off'")).returnsEmptyResult();
        assertThat(query("SELECT id FROM orders WHERE code LIKE '%\\b'")).matches("VALUES BIGINT '16'").isFullyPushedDown();
    }

    /**
     * NOT is only sent to the remote database around a predicate that is evaluated there exactly. A predicate
     * is rewritten as a whole or not at all, and what is pushed down as a mere pre-filter (a compacted list of
     * values, for example) is a domain of a column, which never takes this path. Every result is compared with
     * what Trino answers for the same rows.
     */
    @Test
    void testNot()
    {
        String rows = "(BIGINT '1', BIGINT '1', CAST('a' AS varchar(20)), CAST('a%' AS varchar(20))), (2, 2, 'b', 'b'), (3, NULL, 'ab', '%'), (4, 4, NULL, 'x'), (5, NULL, NULL, NULL), " +
                "(6, 600, 'v600', '_____'), (7, 7, 'A', NULL), (8, -1, '', ''), (9, 150, 'v150', 'v%'), (10, 1000, 'v1000', 'V%')";
        assertUpdate("CREATE TABLE not_predicates (id bigint, n bigint, s varchar(20), p varchar(20)) WITH (distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO not_predicates VALUES " + rows, 10);
        String local = "(VALUES " + rows + ") AS t (id, n, s, p)";
        // more values than domain-compaction-threshold (256 by default): Trino compacts the list to a range
        String numbers = IntStream.range(0, 300).mapToObj(i -> Integer.toString(i * 2)).collect(joining(", "));
        String strings = IntStream.range(0, 300).mapToObj(i -> "'v" + i * 2 + "'").collect(joining(", "));

        List<String> pushedDown = List.of(
                // over columns that contain NULL
                "NOT (n = 1)",
                "NOT (n > 2)",
                "NOT (s = 'a')",
                "NOT (s < 'b')",
                "NOT (n IS NULL)",
                "NOT (s LIKE 'a%')",
                "NOT (s LIKE '%')",
                "NOT (s LIKE '')",
                "NOT (n = 1) OR n IS NULL",
                "NOT (NOT (s LIKE 'a%'))",
                // over combinations
                "NOT (n = 1 OR s = 'b')",
                "NOT (n = 1 AND s = 'a')",
                "NOT (n > 1 AND s LIKE '%b')",
                "NOT (s LIKE 'a%' OR s LIKE 'v%' OR n < 0)",
                "NOT (n = 1 OR (s LIKE 'v%' AND NOT (n = 150)))",
                "NOT (s LIKE 'a%') AND NOT (n = 2)",
                "NOT (s LIKE 'a%') OR NOT (n = 2)",
                "NOT (s NOT LIKE 'v%' OR n NOT IN (150, 600))",
                "s NOT IN ('a', 'b') AND NOT (s LIKE 'v1%')");
        for (String predicate : pushedDown) {
            assertThat(query("SELECT id FROM not_predicates WHERE " + predicate))
                    .describedAs(predicate)
                    .matches("SELECT id FROM " + local + " WHERE " + predicate)
                    .isFullyPushedDown();
        }

        List<String> notOrPartlyPushedDown = List.of(
                // long lists of values
                "n NOT IN (" + numbers + ")",
                "NOT (n IN (" + numbers + "))",
                "s NOT IN (" + strings + ")",
                "NOT (s IN (" + strings + "))",
                "n IN (" + numbers + ")",
                "s IN (" + strings + ")",
                "NOT (n IN (" + numbers + ") OR s LIKE 'a%')",
                "NOT (s IN (" + strings + ") AND n > 100)",
                "NOT (s NOT IN (" + strings + ") OR s LIKE 'v6%')",
                "n NOT IN (" + numbers + ") AND NOT (s LIKE 'a%')",
                // one side cannot be pushed down
                "NOT (n = 1 OR length(s) = 2)",
                "NOT (n = 1 AND length(s) = 1)",
                "NOT (s LIKE 'a%' OR s LIKE p)",
                "NOT (s LIKE 'a%' AND s LIKE p)",
                "NOT (s LIKE p)",
                "NOT (n = 1 OR sqrt(n) > 20)",
                "NOT (s LIKE 'a%' OR lower(s) = 'a')",
                "NOT (s LIKE 'a%') AND NOT (s LIKE p)",
                "NOT (s LIKE 'a%') OR NOT (lower(p) = 'b')",
                "NOT (n = 1 OR (s LIKE 'v%' AND length(p) > 1))",
                "NOT (s LIKE '_😀%' OR n = 1)");
        for (String predicate : notOrPartlyPushedDown) {
            assertThat(query("SELECT id FROM not_predicates WHERE " + predicate))
                    .describedAs(predicate.length() > 80 ? predicate.substring(0, 80) : predicate)
                    .matches("SELECT id FROM " + local + " WHERE " + predicate);
        }
        // the part that cannot be evaluated remotely keeps the whole predicate in Trino
        for (String predicate : List.of("NOT (n = 1 OR length(s) = 2)", "NOT (s LIKE 'a%' OR s LIKE p)", "NOT (s LIKE 'a%' AND lower(p) = 'b')", "NOT (s LIKE '_😀%' OR n = 1)")) {
            assertThat(query("SELECT id FROM not_predicates WHERE " + predicate)).describedAs(predicate).isNotFullyPushedDown(FilterNode.class);
        }
        // a compacted list is re-checked by Trino
        assertThat(query("SELECT id FROM not_predicates WHERE s NOT IN (" + strings + ")")).isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT id FROM not_predicates WHERE NOT (n IN (" + numbers + ") OR s LIKE 'a%')")).isNotFullyPushedDown(FilterNode.class);
        assertUpdate("DROP TABLE not_predicates");
    }

    /**
     * IS NULL and IS NOT NULL over an expression are pushed down when the expression itself is evaluated remotely
     * exactly, as a whole. Every result is compared with what Trino answers for the same rows.
     */
    @Test
    void testIsNullOverExpressions()
    {
        String rows = "(BIGINT '1', BIGINT '1', CAST('a' AS varchar(20)), CAST('a%' AS varchar(20)), true, 1.5e0), (2, 2, 'b', 'b', false, 2.5e0), (3, NULL, 'ab', '%', NULL, NULL), " +
                "(4, 4, NULL, 'x', true, -4e0), (5, NULL, NULL, NULL, NULL, NULL), (6, 600, 'v600', '_____', false, 0e0), (7, 7, 'A', NULL, NULL, 7e0), (8, -1, '', '', true, NULL)";
        assertUpdate("CREATE TABLE null_tests (id bigint, n bigint, s varchar(20), p varchar(20), b boolean, f double) WITH (distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO null_tests VALUES " + rows, 8);
        String local = "(VALUES " + rows + ") AS t (id, n, s, p, b, f)";

        List<String> pushedDown = List.of(
                "(n = 1) IS NULL",
                "(n = 1) IS NOT NULL",
                "(n > 2) IS NULL",
                "(n <> 2) IS NOT NULL",
                "(s = 'a') IS NULL",
                "(s < 'b') IS NOT NULL",
                "(s LIKE 'a%') IS NULL",
                "(s LIKE 'a%') IS NOT NULL",
                "(s NOT LIKE 'a%') IS NULL",
                "(NOT (s LIKE 'a%')) IS NULL",
                "(s LIKE 'a!%' ESCAPE '!') IS NULL",
                "(f > 1) IS NULL",
                "(f = 0) IS NOT NULL",
                // three-valued logic: false AND NULL is false, true OR NULL is true
                "(n = 1 AND s = 'a') IS NULL",
                "(n = 1 OR s = 'a') IS NULL",
                "(n = 1 AND s = 'a') IS NOT NULL",
                "(n = 1 OR s = 'a') IS NOT NULL",
                "(n > 100 AND s LIKE 'v%') IS NULL",
                "(n > 100 OR s LIKE 'v%') IS NULL",
                "(NOT (n = 1 OR s = 'b')) IS NULL",
                "NOT ((n = 1 AND s = 'a') IS NULL)",
                "((n = 1) IS NULL) IS NOT NULL",
                "(n = 1) IS NULL AND (s = 'a') IS NOT NULL",
                "(n = 1) IS NULL OR (s LIKE 'a%') IS NULL",
                "(n = n) IS NULL",
                "(s = p) IS NULL",
                "(s = p) IS NOT NULL",
                "(n = 1) IS NOT DISTINCT FROM NULL",
                "NOT (s LIKE 'a%') IS NOT DISTINCT FROM NULL",
                "(n = 1) IS DISTINCT FROM NULL");
        for (String predicate : pushedDown) {
            assertThat(query("SELECT id FROM null_tests WHERE " + predicate))
                    .describedAs(predicate)
                    .matches("SELECT id FROM " + local + " WHERE " + predicate);
            try {
                assertThat(query("SELECT id FROM null_tests WHERE " + predicate)).isFullyPushedDown();
            }
            catch (AssertionError e) {
                throw new AssertionError("Not fully pushed down: " + predicate, e);
            }
        }

        // an expression that is not evaluated remotely keeps the whole predicate in Trino
        for (String predicate : List.of(
                "(length(s) = 1) IS NULL",
                "(n = 1 OR length(s) = 1) IS NULL",
                "(n = 1 AND length(s) = 1) IS NOT NULL",
                "(s LIKE p) IS NULL",
                "(s LIKE 'a%' OR s LIKE p) IS NULL",
                "(s LIKE '_😀%') IS NULL",
                "(NOT (lower(s) = 'a')) IS NULL",
                "(n + 1 = 2) IS NULL",
                "(n = 1) IS NULL AND (length(s) = 1) IS NULL")) {
            assertThat(query("SELECT id FROM null_tests WHERE " + predicate)).describedAs(predicate).matches("SELECT id FROM " + local + " WHERE " + predicate);
            assertThat(query("SELECT id FROM null_tests WHERE " + predicate)).describedAs(predicate).isNotFullyPushedDown(FilterNode.class);
        }
        // other forms give Trino's answer whether they are pushed down or not
        for (String predicate : List.of(
                "b IS NULL",
                "b IS NOT NULL",
                "(NOT b) IS NULL",
                "(b AND n = 1) IS NULL",
                "(b OR n = 1) IS NULL",
                "(b = true) IS NULL",
                "f IS NULL",
                "(f = f) IS NULL",
                "(n IN (1, 2)) IS NULL",
                "(n NOT IN (1, 2)) IS NULL",
                "(n IN (1, NULL)) IS NULL",
                "(n BETWEEN 1 AND 5) IS NULL",
                "(s IN ('a', 'b')) IS NOT NULL",
                "((n = 1) IS NULL) = ((s = 'a') IS NULL)",
                "(CASE WHEN n = 1 THEN true END) IS NULL",
                "coalesce(n = 1, s = 'a') IS NULL",
                "(n = NULL) IS NULL",
                "(s LIKE NULL) IS NULL",
                "(n = f) IS NULL",
                "((n = 1) IS NULL) IS NULL",
                "(n = 1) IS NULL AND n IS NOT NULL")) {
            assertThat(query("SELECT id FROM null_tests WHERE " + predicate)).describedAs(predicate).matches("SELECT id FROM " + local + " WHERE " + predicate);
        }
        assertThat(query("SELECT count(*) FROM null_tests WHERE (n > 2) IS NULL")).matches("VALUES BIGINT '2'").isFullyPushedDown();
        assertUpdate("DROP TABLE null_tests");
    }

    private void assertLike(String predicate, String local)
    {
        QueryAssertions.QueryAssert result = assertThat(query("SELECT id FROM like_patterns WHERE " + predicate))
                .describedAs(predicate)
                .matches("SELECT id FROM " + local + " WHERE " + predicate);
        if (!isLikeLeftToTrino(predicate)) {
            result.isFullyPushedDown();
        }
    }

    /**
     * Whether the remote database does not match the pattern of the predicate as Trino does.
     */
    protected boolean isLikeLeftToTrino(String predicate)
    {
        return false;
    }

    @Test
    void testOtherPredicates()
    {
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE amount = 0.01");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE amount > 0 AND amount <= 10.00");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE amount = 9999999999999999.99");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE big = 99999999999999999999999999999999.9999");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE big < 0");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE qty = 2147483647");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE small < 0 OR tiny = 127");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE price > 1.5");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE flag", "SELECT id FROM ${schema}.orders WHERE flag = true");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE NOT flag", "SELECT id FROM ${schema}.orders WHERE flag = false");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE flag IS NULL");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE day = DATE '2024-01-01'", "SELECT id FROM ${schema}.orders WHERE day = '2024-01-01'");
        assertPushedDownSameAsRemote("SELECT id FROM orders WHERE day >= DATE '2024-03-10'", "SELECT id FROM ${schema}.orders WHERE day >= '2024-03-10'");
        assertPushedDownSameAsRemote(
                "SELECT id FROM orders WHERE created = TIMESTAMP '2024-01-01 10:00:00.123456'",
                "SELECT id FROM ${schema}.orders WHERE created = '2024-01-01 10:00:00.123456'");
        assertPushedDownSameAsRemote(
                "SELECT id FROM orders WHERE created > TIMESTAMP '2023-12-31 23:59:59.999998' AND created < TIMESTAMP '2024-01-02 00:00:00.000001'",
                "SELECT id FROM ${schema}.orders WHERE created > '2023-12-31 23:59:59.999998' AND created < '2024-01-02 00:00:00.000001'");
        // LARGEINT is read as decimal(38, 0). The table holds values outside that range, which can only be filtered remotely,
        // so the usual comparison with a run that has pushdown disabled is skipped.
        assertThat(query("SELECT id FROM orders WHERE huge = DECIMAL '99999999999999999999999999999999999999'")).skipResultsCorrectnessCheckForPushdown().isFullyPushedDown();
        assertSameAsRemote(
                "SELECT id FROM orders WHERE huge = DECIMAL '99999999999999999999999999999999999999'",
                "SELECT id FROM ${schema}.orders WHERE huge = 99999999999999999999999999999999999999",
                false);
        assertThat(query("SELECT id FROM orders WHERE huge = 7")).skipResultsCorrectnessCheckForPushdown().isFullyPushedDown();
        assertSameAsRemote("SELECT id FROM orders WHERE huge = 7");
        // not asserted as pushed down: that check re-runs the query without pushdown, which reads the out-of-range rows
        assertSameAsRemote("SELECT id FROM orders WHERE huge < 0 OR huge IS NULL");
    }

    @Test
    void testAggregations()
    {
        assertPushedDownSameAsRemote("SELECT count(*) FROM orders");
        assertPushedDownSameAsRemote("SELECT count(status), count(note), count(amount) FROM orders");
        assertPushedDownSameAsRemote("SELECT count(DISTINCT status), count(DISTINCT code) FROM orders");
        assertPushedDownSameAsRemote("SELECT min(status), max(status), min(code), max(code) FROM orders");
        assertPushedDownSameAsRemote("SELECT min(amount), max(amount), min(big), max(big), min(day), max(created) FROM orders");
        assertPushedDownSameAsRemote("SELECT status, min(note), max(note) FROM orders GROUP BY status");
        assertPushedDownSameAsRemote("SELECT status, code, count(*) FROM orders GROUP BY status, code");
        assertPushedDownSameAsRemote("SELECT flag, count(*) FROM orders GROUP BY flag");
        assertPushedDownSameAsRemote("SELECT day, count(*), sum(amount) FROM orders GROUP BY day");
        assertPushedDownSameAsRemote("SELECT DISTINCT status FROM orders");
        assertPushedDownSameAsRemote("SELECT status, sum(amount) FROM orders WHERE status IN ('paid', 'Paid', 'PAID') GROUP BY status");
        assertPushedDownSameAsRemote("SELECT status, count(*) FROM orders WHERE amount > 1 GROUP BY status HAVING count(*) > 1");
        assertPushedDownSameAsRemote("SELECT sum(price), avg(price) FROM orders WHERE price < 100");
        // StarRocks returns the largest finite number for the maximum of negative infinities, so Trino computes these
        assertThat(query("SELECT min(price), max(price) FROM orders WHERE price < 100")).isNotFullyPushedDown(AggregationNode.class);
        assertPushedDownSameAsRemote("SELECT stddev_pop(price), var_pop(price) FROM orders WHERE price < 100");
        assertPushedDownSameAsRemote("SELECT stddev_samp(price), var_samp(price) FROM orders WHERE price < 100");
        assertThat(query("SELECT stddev_samp(price), var_samp(price) FROM orders WHERE id = 1")).isFullyPushedDown();
        // the alternative names of the sample functions
        assertPushedDownSameAsRemote("SELECT stddev(price), variance(price) FROM orders WHERE price < 100", "SELECT stddev_samp(price), var_samp(price) FROM ${schema}.orders WHERE price < 100");
        assertThat(query("SELECT stddev(price), variance(price) FROM orders WHERE id = 1")).isFullyPushedDown();
        assertPushedDownSameAsRemote("SELECT status, sum(big) FROM orders WHERE id <> 3 GROUP BY status");
        assertPushedDownSameAsRemote("SELECT sum(id), avg(id) FROM orders");
        assertPushedDownSameAsRemote("SELECT sum(DISTINCT id), sum(DISTINCT amount) FROM orders");
        // integer columns narrower than bigint are widened by Trino before they are summed or averaged
        assertPushedDownSameAsRemote("SELECT sum(qty), sum(small), sum(tiny) FROM orders");
        assertPushedDownSameAsRemote("SELECT status, sum(qty), min(qty), max(qty), count(qty) FROM orders GROUP BY status");
        assertPushedDownSameAsRemote("SELECT avg(qty), avg(small), avg(tiny) FROM orders");
        // an empty input gives NULL sums and a zero count
        assertPushedDownSameAsRemote("SELECT count(*), sum(amount), sum(id), min(status) FROM orders WHERE status = 'no such status'");
    }

    @Test
    void testSumOverflowFailsInsteadOfWrapping()
    {
        onRemote("CREATE TABLE ${schema}.overflow (id INT, b BIGINT, d DECIMAL(38, 0), h LARGEINT) DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        onRemote(
                """
                INSERT INTO ${schema}.overflow VALUES
                (1, 9223372036854775807, 99999999999999999999999999999999999999, 99999999999999999999999999999999999999),
                (2, 9223372036854775807, 99999999999999999999999999999999999999, 99999999999999999999999999999999999999)
                """);
        // the remote database itself wraps around silently
        assertThat(queryRemote("SELECT sum(b) FROM ${schema}.overflow").getFirst().getFirst()).isEqualTo(-2L);

        assertThat(query("SELECT sum(b) FROM overflow")).failure().hasMessageContaining("outside of valid range");
        // StarRocks sums in a wider type and the result is range-checked
        String decimalOverflow = "out of range for decimal(38,0)";
        assertThat(query("SELECT sum(d) FROM overflow")).failure().hasMessageContaining(decimalOverflow);
        assertThat(query("SELECT sum(h) FROM overflow")).failure().hasMessageContaining(decimalOverflow);
        // sums that fit are exact
        assertThat(query("SELECT sum(b), sum(d), sum(h) FROM overflow WHERE id = 1"))
                .matches("VALUES (BIGINT '9223372036854775807', CAST('99999999999999999999999999999999999999' AS decimal(38, 0)), CAST('99999999999999999999999999999999999999' AS decimal(38, 0)))");
        assertThat(query("SELECT sum(b) FROM overflow WHERE id = 1")).isFullyPushedDown();
        assertThat(query("SELECT sum(d), sum(h) FROM overflow WHERE id = 1")).isFullyPushedDown();
    }

    @Test
    void testLargeIntOutOfRangeFails()
    {
        // 2^127 - 1 has 39 digits and does not fit decimal(38, 0)
        assertThat(query("SELECT huge FROM orders WHERE id = 3")).failure().hasMessageContaining("out of range for decimal(38,0)");
        assertThat(query("SELECT huge FROM orders WHERE id = 6")).matches("VALUES CAST('99999999999999999999999999999999999999' AS decimal(38, 0))");
    }

    @Test
    void testAvgDecimalIsNotPushedDown()
    {
        assertThat(query("SELECT avg(amount) FROM orders")).isNotFullyPushedDown(AggregationNode.class);
    }

    @Test
    void testTopN()
    {
        // Trino sorts NULLs last by default, StarRocks first: the pushed-down query must state the NULL ordering
        assertThat(query("SELECT id, status FROM orders ORDER BY status, id LIMIT 5")).ordered().isFullyPushedDown();
        assertSameAsRemote("SELECT id, status FROM orders ORDER BY status, id LIMIT 5", "SELECT id, status FROM ${schema}.orders ORDER BY status ASC NULLS LAST, id ASC LIMIT 5", true);
        assertSameAsRemote("SELECT id, status FROM orders ORDER BY status DESC, id LIMIT 5", "SELECT id, status FROM ${schema}.orders ORDER BY status DESC NULLS LAST, id ASC LIMIT 5", true);
        assertSameAsRemote("SELECT id, status FROM orders ORDER BY status NULLS FIRST, id LIMIT 5", "SELECT id, status FROM ${schema}.orders ORDER BY status ASC NULLS FIRST, id ASC LIMIT 5", true);
        assertSameAsRemote("SELECT id, status FROM orders ORDER BY status DESC NULLS FIRST, id LIMIT 5", "SELECT id, status FROM ${schema}.orders ORDER BY status DESC NULLS FIRST, id ASC LIMIT 5", true);
        assertThat(query("SELECT id, status FROM orders ORDER BY status DESC NULLS FIRST, id LIMIT 5")).ordered().isFullyPushedDown();
        assertThat(query("SELECT id, code FROM orders ORDER BY code DESC, id DESC LIMIT 30")).ordered().isFullyPushedDown();
        assertThat(query("SELECT id, created FROM orders ORDER BY created DESC, id LIMIT 3")).ordered().isFullyPushedDown();
        assertThat(query("SELECT id, amount FROM orders WHERE status = 'paid' ORDER BY amount DESC LIMIT 2")).ordered().isFullyPushedDown();
        // the whole table, so every pair of values is compared: the remote order must be Trino's order
        assertThat(query("SELECT status FROM orders ORDER BY status LIMIT 100")).ordered().isFullyPushedDown();
        assertThat(query("SELECT status, count(*) FROM orders GROUP BY status ORDER BY status DESC LIMIT 100")).ordered().isFullyPushedDown();
    }

    @Test
    void testJoinOnStringKeys()
    {
        String join = "SELECT o.id, s.label FROM orders o JOIN statuses s ON o.status = s.status";
        assertThat(query(join)).isFullyPushedDown();
        assertSameAsRemote(join, "SELECT o.id, s.label FROM ${schema}.orders o JOIN ${schema}.statuses s ON o.status = s.status", false);

        String leftJoin = "SELECT o.id, s.label FROM orders o LEFT JOIN statuses s ON o.status = s.status";
        assertThat(query(leftJoin)).isFullyPushedDown();
        assertSameAsRemote(leftJoin, "SELECT o.id, s.label FROM ${schema}.orders o LEFT JOIN ${schema}.statuses s ON o.status = s.status", false);

        String rightJoin = "SELECT o.id, s.label FROM orders o RIGHT JOIN statuses s ON o.status = s.status";
        assertThat(query(rightJoin)).isFullyPushedDown();
        assertSameAsRemote(rightJoin, "SELECT o.id, s.label FROM ${schema}.orders o RIGHT JOIN ${schema}.statuses s ON o.status = s.status", false);

        assertThat(query("SELECT s.label, count(*), sum(o.amount) FROM orders o JOIN statuses s ON o.status = s.status GROUP BY s.label")).isFullyPushedDown();
        assertThat(query("SELECT o.id, s.label FROM orders o JOIN statuses s ON o.status = s.status WHERE s.rank_no < 4 AND o.amount > 1")).isFullyPushedDown();
        assertThat(query("SELECT o.id, s.rank_no FROM orders o JOIN statuses s ON o.qty = s.rank_no")).isFullyPushedDown();
        // keys of the same declared length need no cast
        assertThat(query("SELECT a.id, b.id FROM orders a JOIN orders b ON a.status = b.status AND a.id < b.id")).isFullyPushedDown();
    }

    /**
     * Trino has stddev and variance for bigint and double. Over an integer column they are pushed down with the
     * value converted to a double remotely, which is what Trino's bigint version does with every value.
     */
    @Test
    void testStatisticsOverIntegers()
    {
        onRemote(
                """
                CREATE TABLE ${schema}.int_stats (id INT, g INT, t TINYINT, s SMALLINT, i INT, b BIGINT)
                DISTRIBUTED BY HASH (id) BUCKETS 2 PROPERTIES ('replication_num' = '1')
                """);
        onRemote(
                """
                INSERT INTO ${schema}.int_stats VALUES
                (1, 1, 1, 1, 1, 1),
                (2, 1, 2, 2, 2, 2),
                (3, 1, 4, 4, 4, 4),
                (4, 1, -7, -7, -7, -7),
                (5, 2, 127, 32767, 2147483647, 9223372036854775807),
                (6, 2, -128, -32768, -2147483648, -9223372036854775808),
                (7, 2, 0, 0, 0, 9007199254740993),
                (8, 3, 5, 5, 5, 5),
                (9, 4, NULL, NULL, NULL, NULL),
                (10, 5, 3, 300, 100000, 9007199254740993),
                (11, 5, 3, 300, 100000, 9007199254740992),
                (12, 5, 4, 301, 100001, 1234567890123456789)
                """);
        for (String column : List.of("t", "s", "i", "b")) {
            for (String function : List.of("stddev_pop", "var_pop", "stddev_samp", "var_samp", "stddev", "variance")) {
                // isFullyPushedDown also compares with what Trino computes without pushdown
                assertThat(query("SELECT %s(%s) FROM int_stats WHERE g = 1".formatted(function, column))).isFullyPushedDown();
                assertThat(query("SELECT g, %s(%s) FROM int_stats GROUP BY g".formatted(function, column))).isFullyPushedDown();
                assertThat(query("SELECT %s(%s) FROM int_stats".formatted(function, column))).isFullyPushedDown();
            }
        }
        // a single value and no value: NULL for the sample functions, 0 and NULL for the population functions
        assertThat(query("SELECT stddev_samp(i), var_samp(b), stddev_pop(i), var_pop(b) FROM int_stats WHERE g = 3")).isFullyPushedDown();
        assertThat(query("SELECT stddev_samp(i), var_samp(b), stddev_pop(i), var_pop(b) FROM int_stats WHERE g = 4")).isFullyPushedDown();
        assertThat(query("SELECT stddev_samp(i) FROM int_stats WHERE g = 3")).matches("VALUES CAST(NULL AS double)");
        assertThat(query("SELECT stddev_pop(i) FROM int_stats WHERE g = 3")).matches("VALUES 0e0");
        onRemote("DROP TABLE ${schema}.int_stats");
    }

    /**
     * With {@code convert_avg_to_sum_count} an average over a decimal is pushed down as a sum and a count, and Trino
     * divides them. The result has to be what Trino's own avg gives, to the last digit.
     */
    @Test
    void testDecimalAverageAsSumAndCount()
    {
        onRemote(
                """
                CREATE TABLE ${schema}.avg_decimal (
                    id INT,
                    g INT,
                    whole DECIMAL(5, 0),
                    money DECIMAL(18, 2),
                    wide DECIMAL(38, 10),
                    huge DECIMAL(38, 0),
                    n BIGINT)
                DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ('replication_num' = '1')
                """);
        onRemote(
                """
                INSERT INTO ${schema}.avg_decimal VALUES
                (1, 1, 1, 0.01, 1.0000000001, 1, 1),
                (2, 1, 2, 0.02, 1.0000000002, 2, 2),
                (3, 2, -1, -0.01, -1.0000000001, -1, 3),
                (4, 2, -2, -0.02, -1.0000000002, -2, 4),
                (5, 3, 1, 0.01, 0.0000000001, 1, 5),
                (6, 3, 1, 0.01, 0.0000000001, 1, 6),
                (7, 3, 2, 0.03, 0.0000000003, 3, 7),
                (8, 4, -1, -0.01, -0.0000000001, -1, 8),
                (9, 4, -1, -0.01, -0.0000000001, -1, 9),
                (10, 4, -2, -0.03, -0.0000000003, -3, 10),
                (11, 5, 99999, 9999999999999999.99, 999999999999999999999999999.9999999999, 9999999999999999999999999999999999999, 11),
                (12, 5, 99999, 9999999999999999.99, 999999999999999999999999999.9999999999, 9999999999999999999999999999999999999, 12),
                (13, 5, 99998, 9999999999999999.98, 999999999999999999999999999.9999999998, 9999999999999999999999999999999999998, 13),
                (14, 6, NULL, NULL, NULL, NULL, 14),
                (15, 6, NULL, NULL, NULL, NULL, 15),
                (16, 7, 7, NULL, 0.5000000000, NULL, 16),
                (17, 7, NULL, 7.77, NULL, 7, 17),
                (18, 8, 99999, 0.00, 0.0000000000, 99999999999999999999999999999999999999, 18),
                (19, 8, 99999, 0.00, 0.0000000000, 99999999999999999999999999999999999999, 19)
                """);
        Session convert = Session.builder(getSession())
                .setCatalogSessionProperty("olap", "convert_avg_to_sum_count", "true")
                .build();
        Session noAggregationPushdown = Session.builder(getSession())
                .setCatalogSessionProperty("olap", "aggregation_pushdown_enabled", "false")
                .build();

        // off by default: Trino computes the average
        assertThat(query("SELECT avg(money) FROM avg_decimal")).isNotFullyPushedDown(AggregationNode.class);

        for (String sql : List.of(
                // exact halves in both directions, groups without values, values at the limits of their type
                "SELECT g, avg(whole), avg(money), avg(wide) FROM avg_decimal WHERE g < 8 GROUP BY g",
                "SELECT avg(whole), avg(money), avg(wide) FROM avg_decimal WHERE g < 8",
                "SELECT g, avg(huge) FROM avg_decimal WHERE g < 5 GROUP BY g",
                "SELECT avg(money) FROM avg_decimal WHERE id < 0",
                "SELECT g, avg(money) FROM avg_decimal WHERE g = 6 GROUP BY g",
                // next to other aggregates, and more than once
                "SELECT g, count(*), avg(money), sum(n), avg(whole), min(id), avg(money) FROM avg_decimal WHERE g < 8 GROUP BY g",
                "SELECT g, avg(money) FROM avg_decimal WHERE g < 8 GROUP BY g HAVING avg(money) > 0",
                "SELECT whole, avg(money) FROM avg_decimal WHERE g < 8 GROUP BY whole",
                "SELECT round(avg(money), 1), avg(money) * 2 FROM avg_decimal WHERE g IN (1, 2, 3)",
                // Trino turns the DISTINCT into a grouping first, and the average over it is converted as well
                "SELECT avg(DISTINCT money), avg(DISTINCT whole) FROM avg_decimal WHERE g < 8",
                "SELECT g, avg(DISTINCT money) FROM avg_decimal WHERE g < 8 GROUP BY g",
                "SELECT avg(money) FILTER (WHERE g = 3), avg(money) FROM avg_decimal WHERE g < 8")) {
            MaterializedResult converted = computeActual(convert, sql);
            MaterializedResult computedByTrino = computeActual(noAggregationPushdown, sql);
            assertThat(converted.getTypes()).describedAs(sql).isEqualTo(computedByTrino.getTypes());
            assertEqualsIgnoreOrder(converted.getMaterializedRows(), computedByTrino.getMaterializedRows(), sql);
        }
        // the aggregation runs remotely and only the division is left to Trino
        assertThat(query(convert, "SELECT g, avg(whole), avg(money), avg(wide) FROM avg_decimal WHERE g < 8 GROUP BY g")).isNotFullyPushedDown(ProjectNode.class);
        assertThat(query(convert, "SELECT count(*), avg(money), sum(n) FROM avg_decimal")).isNotFullyPushedDown(ProjectNode.class);

        // a sum that does not fit 38 digits fails; Trino's own avg would still give the average
        assertThat(query(convert, "SELECT avg(huge) FROM avg_decimal WHERE g = 8")).failure().hasMessageContaining("out of range for decimal(38,0)");
        assertThat(query("SELECT avg(huge) FROM avg_decimal WHERE g = 8")).matches("VALUES CAST('99999999999999999999999999999999999999' AS decimal(38, 0))");

        // an average with a filter is not converted: Trino computes it
        assertThat((String) computeScalar(convert, "EXPLAIN SELECT avg(money) FILTER (WHERE g = 3) FROM avg_decimal")).contains("Aggregate[");
        // other averages are unaffected
        assertThat(query(convert, "SELECT avg(n) FROM avg_decimal")).isFullyPushedDown();
        onRemote("DROP TABLE ${schema}.avg_decimal");
    }

    @Test
    void testLimit()
    {
        assertThat(query("SELECT id FROM orders LIMIT 100")).isFullyPushedDown();
        assertThat(query("SELECT status FROM orders WHERE status = 'paid' LIMIT 100")).isFullyPushedDown();
    }

    private void assertPushedDownSameAsRemote(String sql)
    {
        assertPushedDownSameAsRemote(sql, toRemote(sql));
    }

    private void assertPushedDownSameAsRemote(String trinoSql, String remoteSql)
    {
        assertThat(query(trinoSql)).describedAs(trinoSql).isFullyPushedDown();
        assertSameAsRemote(trinoSql, remoteSql, false);
    }

    private void assertSameAsRemote(String sql)
    {
        assertSameAsRemote(sql, toRemote(sql), false);
    }

    private static String toRemote(String sql)
    {
        return sql.replace(" FROM orders", " FROM ${schema}.orders");
    }
}
