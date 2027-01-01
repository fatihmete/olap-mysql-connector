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

import io.trino.sql.planner.plan.FilterNode;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * NOT and IS NULL over predicates on every column type but the ones {@link TestOlapMySqlPushdown} covers. A remote
 * database that reads one of them differently returns wrong rows without an error, so every predicate is compared
 * with what Trino answers for the same rows, and all differences are reported at once.
 */
class TestOlapMySqlNegatedPredicates
        extends BaseOlapMySqlTest
{
    /**
     * NaN and the infinities can only be written with Stream Load to StarRocks. Doris takes them in SQL.
     */
    @Override
    protected Map<String, String> connectorProperties()
    {
        return isDoris() ? Map.of() : streamLoadProperties();
    }

    @Test
    void testDatesTimestampsDecimalsAndBooleans()
    {
        String rows =
                """
                (BIGINT '1', DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00.000000', CAST(1.00 AS decimal(10, 2)), CAST(1 AS decimal(38, 4)), true, REAL '1'),
                (2, DATE '2024-01-02', TIMESTAMP '2024-01-01 00:00:00.000001', 1.01, 99999999999999999999999999999999.9999, false, 2),
                (3, NULL, NULL, NULL, NULL, NULL, NULL),
                (4, DATE '1970-01-01', TIMESTAMP '2023-12-31 23:59:59.999999', -1.00, -1.0001, NULL, -1),
                (5, DATE '9999-12-31', TIMESTAMP '9999-12-31 23:59:59.999999', 0.00, 0, true, 0),
                (6, DATE '0001-01-01', TIMESTAMP '0001-01-01 00:00:00.000000', 99999999.99, NULL, false, NULL),
                (7, NULL, TIMESTAMP '2024-02-29 12:00:00.500000', -99999999.99, 0.0001, true, REAL '0.1'),
                (8, DATE '2024-02-29', NULL, NULL, -99999999999999999999999999999999.9999, false, REAL '1.5')""";
        String local = "(VALUES " + rows + ") AS t (id, d, ts, m, big, b, r)";
        assertUpdate("CREATE TABLE negated (id bigint, d date, ts timestamp(6), m decimal(10, 2), big decimal(38, 4), b boolean, r real) WITH (distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO negated VALUES " + rows, 8);

        List<String> predicates = new ArrayList<>();
        Map<String, List<String>> constants = Map.of(
                "d", List.of("DATE '2024-01-01'", "DATE '9999-12-31'", "DATE '0001-01-01'"),
                "ts", List.of("TIMESTAMP '2024-01-01 00:00:00.000001'", "TIMESTAMP '9999-12-31 23:59:59.999999'", "TIMESTAMP '2024-01-01 00:00:00'"),
                "m", List.of("1.00", "0", "-99999999.99"),
                "big", List.of("99999999999999999999999999999999.9999", "DECIMAL '0.0001'", "1"),
                "b", List.of("true", "false"),
                "r", List.of("REAL '1'", "REAL '0.1'"));
        constants.forEach((column, values) -> {
            for (String value : values) {
                for (String operator : List.of("=", "<>", "<", "<=", ">", ">=")) {
                    String predicate = "%s %s %s".formatted(column, operator, value);
                    // every form for one value, and the ones that select rows for the others
                    predicates.addAll(value.equals(values.getFirst()) ? negations(predicate) : List.of("NOT (" + predicate + ")", "NOT (" + predicate + " OR id = 1)"));
                }
            }
            predicates.addAll(negations("%s IN (%s)".formatted(column, String.join(", ", values))));
            predicates.addAll(negations("%s BETWEEN %s AND %s".formatted(column, values.get(1), values.getFirst())));
            predicates.addAll(negations("%s IS NULL".formatted(column)));
            predicates.addAll(negations("%s = %s".formatted(column, column)));
            predicates.addAll(negations("%s IS DISTINCT FROM %s".formatted(column, values.getFirst())));
        });
        predicates.addAll(List.of(
                "NOT b",
                "NOT (b AND id = 1)",
                "NOT (b OR id > 4)",
                "(b AND m > 0) IS NULL",
                "(b OR m > 0) IS NULL",
                "NOT ((NOT b) OR m > 0)",
                "NOT (b AND d > DATE '2024-01-01')",
                "NOT (m > big)",
                "NOT (m = big)",
                "NOT (CAST(ts AS date) = d)",
                "NOT (CAST(d AS timestamp(6)) <= ts)",
                "NOT (CAST(ts AS date) = DATE '2024-01-01')",
                "NOT (year(d) = 2024)",
                "NOT (m + 1 > 1)"));
        checkAll("negated", local, predicates);
        checkPushedDown("negated", List.of(
                "NOT (d = DATE '2024-01-01')",
                "NOT (ts = TIMESTAMP '2024-01-01 00:00:00.000001' OR id = 1)",
                "NOT (m = 1.00 AND id < 7)",
                "NOT (b AND id = 1)",
                "(b OR m > 0) IS NULL"));
        assertUpdate("DROP TABLE negated");
    }

    @Test
    void testNonFiniteValues()
    {
        String rows =
                """
                (BIGINT '1', nan(), CAST(nan() AS real), 1e0, true),
                (2, infinity(), REAL 'Infinity', nan(), false),
                (3, -infinity(), REAL '-Infinity', infinity(), NULL),
                (4, 1e0, REAL '1', 1e0, true),
                (5, 2e0, REAL '2', NULL, false),
                (6, NULL, NULL, nan(), NULL),
                (7, nan(), CAST(nan() AS real), nan(), NULL),
                (8, infinity(), REAL 'Infinity', infinity(), true),
                (9, 1.7976931348623157e308, REAL '3e38', -infinity(), false),
                (10, -0e0, REAL '-0', 0e0, true)""";
        String local = "(VALUES " + rows + ") AS t (id, x, r, y, b)";
        assertUpdate("CREATE TABLE non_finite (id bigint, x double, r real, y double, b boolean) WITH (distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO non_finite VALUES " + rows, 10);
        // the values arrived as they are, or the comparison below would prove nothing
        assertThat(query("SELECT count_if(is_nan(x)), count_if(is_infinite(x)), count_if(is_nan(r)), count_if(is_nan(y)) FROM non_finite"))
                .matches("VALUES (BIGINT '2', BIGINT '3', BIGINT '2', BIGINT '3')");

        List<String> predicates = new ArrayList<>();
        for (String column : List.of("x", "r")) {
            for (String value : List.of("1", "0", "-1e0", "1.7976931348623157e308")) {
                for (String operator : List.of("=", "<>", "<", "<=", ">", ">=")) {
                    predicates.addAll(negations("%s %s %s".formatted(column, operator, value)));
                }
            }
            predicates.addAll(negations(column + " IN (1, 2)"));
            predicates.addAll(negations(column + " BETWEEN 0 AND 1"));
            predicates.addAll(negations(column + " IS NULL"));
            predicates.addAll(negations(column + " IS DISTINCT FROM 1"));
        }
        for (String operator : List.of("=", "<>", "<", "<=", ">", ">=", "IS DISTINCT FROM")) {
            predicates.addAll(negations("x %s y".formatted(operator)));
            predicates.addAll(negations("x %s x".formatted(operator)));
        }
        predicates.addAll(List.of(
                "NOT (x > 1 AND y > 1)",
                "NOT (x > 1 OR y > 1)",
                "NOT (x <= 1 OR y = 1)",
                "NOT (NOT (x > 1) AND y < 1)",
                "(x > 1 AND y > 1) IS NULL",
                "(x > 1 OR y > 1) IS NOT NULL",
                "(NOT (x < 1)) IS NULL",
                "NOT ((x > 1) IS NULL) AND NOT (x > 1)",
                "NOT (x > 1 AND b)",
                "NOT (x > 1) AND NOT (x <= 1)",
                "x > 1 OR x <= 1",
                "x > 1 OR b",
                "x >= 1 OR y >= 1",
                "x = 1 OR y <> 1",
                "x < 1 OR id = 7",
                "NOT (x > 1 OR b)",
                "(x > 1 OR b) IS NULL",
                "NOT (x < y AND b)",
                "x > infinity() OR b",
                "x <> infinity() OR b",
                "x = nan() OR b",
                "x <> nan() OR b"));
        if (isDoris()) {
            // StarRocks has no infinity in SQL, and the connector refuses to send a filter with one
            predicates.addAll(List.of(
                    "x > infinity()",
                    "x >= infinity()",
                    "x > -infinity()",
                    "x <= infinity()"));
        }
        checkAll("non_finite", local, predicates);
        checkPushedDown("non_finite", List.of(
                "x < y",
                "NOT (x = y)",
                "NOT (x <> y OR id = 1)",
                "NOT ((x < y) IS NULL)",
                "(x < y OR id = 1) IS NULL"));
        // StarRocks reads NOT (x < y) as x >= y, which is false for NaN
        for (String predicate : List.of("NOT (x < y)", "NOT (x >= y OR id = 1)", "NOT (x <= y AND id < 7)")) {
            if (isDoris()) {
                assertThat(query("SELECT id FROM non_finite WHERE " + predicate)).describedAs(predicate).isFullyPushedDown();
            }
            else {
                assertThat(query("SELECT id FROM non_finite WHERE " + predicate)).describedAs(predicate).isNotFullyPushedDown(FilterNode.class);
            }
        }
        assertUpdate("DROP TABLE non_finite");
    }

    private static List<String> negations(String predicate)
    {
        return List.of(
                "NOT (" + predicate + ")",
                "(" + predicate + ") IS NULL",
                "(" + predicate + ") IS NOT NULL",
                "(NOT (" + predicate + ")) IS NULL",
                // a disjunction over two columns is no range of one column: it takes the path of the expressions
                "NOT (" + predicate + " OR id = 1)",
                "NOT (" + predicate + " AND id < 7)",
                "(" + predicate + " OR id = 1) IS NULL",
                "(" + predicate + " AND id < 7) IS NULL");
    }

    private void checkAll(String table, String local, List<String> predicates)
    {
        List<String> differences = predicates.parallelStream()
                .map(predicate -> {
                    try {
                        assertThat(query("SELECT id FROM " + table + " WHERE " + predicate)).matches("SELECT id FROM " + local + " WHERE " + predicate);
                    }
                    catch (AssertionError | RuntimeException e) {
                        return predicate + ": " + e.getMessage();
                    }
                    return "";
                })
                .filter(difference -> !difference.isEmpty())
                .toList();
        assertThat(differences).describedAs("%s of %s predicates differ from Trino", differences.size(), predicates.size()).isEmpty();
    }

    private void checkPushedDown(String table, List<String> predicates)
    {
        for (String predicate : predicates) {
            assertThat(query("SELECT id FROM " + table + " WHERE " + predicate)).describedAs(predicate).isFullyPushedDown();
        }
    }
}
