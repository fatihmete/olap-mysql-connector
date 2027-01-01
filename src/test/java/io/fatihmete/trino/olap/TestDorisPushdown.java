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
import io.trino.sql.planner.plan.TopNNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

final class TestDorisPushdown
        extends TestOlapMySqlPushdown
{
    @Override
    protected OlapDialectType dialect()
    {
        return OlapDialectType.DORIS;
    }

    @Override
    protected boolean isLikeLeftToTrino(String predicate)
    {
        // a literal backslash followed by the wildcard _
        return predicate.contains("\\_") && !predicate.contains("ESCAPE");
    }

    /**
     * Doris 4.1 returns wrong counts for GROUP BY with a LIMIT on large tables with push_topn_to_agg;
     * BenchmarkOlapMySqlPushdown, which compares both connectors on 5 million rows, fails with it. Without
     * enable_decimal256 wide sums wrap around.
     */
    @Test
    void testSessionVariables()
    {
        assertThat(query("SELECT * FROM TABLE(system.query(query => 'SELECT CAST(@@push_topn_to_agg AS INT) AS a, CAST(@@enable_decimal256 AS INT) AS b'))")).matches("VALUES (0, 1)");
    }

    /**
     * A connection that the driver opens again on its own has lost the session variables, so it must not do that.
     */
    @Test
    void testDriverDoesNotReconnect()
    {
        Map<String, String> properties = Map.of("olap.dialect", "doris", "connection-url", server.getJdbcUrl(), "connection-user", "no_such_user");
        getQueryRunner().createCatalog("no_reconnect", "olap_mysql", properties);
        assertThat(query("SHOW SCHEMAS FROM no_reconnect")).failure().hasMessageContaining("Access denied");
        getQueryRunner().createCatalog("reconnect", "olap_mysql", ImmutableMap.<String, String>builder().putAll(properties).put("mysql.auto-reconnect", "true").buildOrThrow());
        assertThat(query("SHOW SCHEMAS FROM reconnect")).failure().hasMessageContaining("Attempted reconnect 3 times");
    }

    /**
     * Doris compares NaN as the largest number. Filters are sent in a form that does not select it, so that nothing
     * is left for Trino to check and an aggregation over the filter is pushed down as well.
     */
    @Test
    void testDoubleFilters()
    {
        onRemote("CREATE TABLE ${schema}.doubles (id INT, x DOUBLE, y DOUBLE, s VARCHAR(5)) DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        onRemote(
                """
                INSERT INTO ${schema}.doubles VALUES
                (1, CAST('NaN' AS DOUBLE), 1, 'a'), (2, CAST('Infinity' AS DOUBLE), CAST('NaN' AS DOUBLE), 'b'), (3, CAST('-Infinity' AS DOUBLE), 0, NULL),
                (4, 1, 1, 'a'), (5, NULL, 2, 'b'), (6, 5, NULL, 'c'), (7, CAST('NaN' AS DOUBLE), CAST('NaN' AS DOUBLE), NULL), (8, CAST('NaN' AS DOUBLE), NULL, 'a')
                """);
        // Doris itself selects the NaN rows
        assertThat(queryRemote("SELECT id FROM ${schema}.doubles WHERE x > 1")).hasSize(5);
        // isFullyPushedDown also compares with what Trino computes without pushdown
        for (String predicate : List.of(
                "x > 1",
                "x >= 1",
                "x < 5",
                "x <= 5",
                "x = 1",
                "x <> 1",
                "x IN (1, 5)",
                "x BETWEEN 0 AND 5",
                "x IS NOT NULL",
                "x IS NULL OR x > 1",
                "x >= infinity()",
                "x > -infinity()",
                "x > 1 OR s = 'a'",
                "1 < x OR s = 'a'",
                "x <= 1 OR y <= 1",
                "x < y",
                "x <= y",
                "x > y",
                "x >= y",
                "x = y",
                "x <> y",
                "NOT (x > y)",
                "NOT (x < y)",
                "NOT (x = y)",
                "(x >= y) IS NULL",
                "(x <> y) IS NULL",
                "NOT (x > 1 OR s = 'a')")) {
            assertThat(query("SELECT id FROM doubles WHERE " + predicate)).describedAs(predicate).isFullyPushedDown();
            assertThat(query("SELECT s, count(*), sum(id) FROM doubles WHERE " + predicate + " GROUP BY s")).describedAs(predicate).isFullyPushedDown();
        }
        assertThat(query("SELECT id FROM doubles WHERE x > 1")).matches("VALUES 2, 6");
        // Trino moves NaN with the NULLs, Doris does not
        assertThat(query("SELECT x, id FROM doubles ORDER BY x NULLS FIRST, id LIMIT 4")).ordered().isNotFullyPushedDown(TopNNode.class);
        assertThat(query("SELECT x, id FROM doubles ORDER BY x DESC, id LIMIT 4")).ordered().isFullyPushedDown().matches("VALUES (nan(), 1), (nan(), 7), (nan(), 8), (infinity(), 2)");
        onRemote("DROP TABLE ${schema}.doubles");
    }
}
