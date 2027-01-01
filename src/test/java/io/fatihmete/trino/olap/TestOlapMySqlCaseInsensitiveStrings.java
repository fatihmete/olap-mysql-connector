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

import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.TopNNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * With {@code olap.case-sensitive-strings=false} string columns get the conservative treatment of the MySQL connector.
 */
class TestOlapMySqlCaseInsensitiveStrings
        extends BaseOlapMySqlTest
{
    @Override
    protected Map<String, String> connectorProperties()
    {
        return Map.of("olap.case-sensitive-strings", "false");
    }

    @Override
    protected void setUpTables()
    {
        onRemote("CREATE TABLE ${schema}.t (id BIGINT, status VARCHAR(20), amount DECIMAL(18, 2)) DUPLICATE KEY (id) DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        onRemote("INSERT INTO ${schema}.t VALUES (1, 'paid', 1.00), (2, 'Paid', 2.00), (3, 'paid ', 3.00), (4, null, 4.00)");
    }

    @Test
    void testStringPushdownIsDisabled()
    {
        assertThat(query("SELECT status, count(*), sum(amount) FROM t GROUP BY status")).isNotFullyPushedDown(AggregationNode.class);
        assertThat(query("SELECT id FROM t WHERE status = 'paid'")).isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT id FROM t WHERE status > 'a'")).isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT id FROM t WHERE status LIKE '%ai%'")).isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT id FROM t ORDER BY status LIMIT 2")).ordered().isNotFullyPushedDown(TopNNode.class);
        assertThat(query("SELECT a.id FROM t a JOIN t b ON a.status = b.status")).joinIsNotFullyPushedDown();
        // results are still correct
        assertThat(query("SELECT id FROM t WHERE status = 'paid'")).matches("VALUES BIGINT '1'");
        // NOT over a string predicate stays in Trino as well, and every answer is Trino's own
        String local = "(VALUES (BIGINT '1', 'paid'), (2, 'Paid'), (3, 'paid '), (4, NULL)) AS t (id, status)";
        String strings = IntStream.range(0, 300).mapToObj(i -> "'v" + i + "'").collect(joining(", "));
        for (String predicate : List.of(
                "NOT (status = 'paid')",
                "NOT (status = 'PAID')",
                "status <> 'paid'",
                "status NOT LIKE 'paid'",
                "NOT (status LIKE 'p%')",
                "NOT (status LIKE 'P%')",
                "status NOT LIKE '%D'",
                "NOT (status LIKE 'paid%' OR id = 2)",
                "NOT (status = 'paid' AND id = 1)",
                "NOT (status > 'a')",
                "status NOT IN ('paid', 'PAID ')",
                "status NOT IN (" + strings + ", 'Paid')",
                "NOT (status IN (" + strings + ", 'PAID'))",
                "NOT (status IN (" + strings + ") OR status LIKE 'paid_')")) {
            assertThat(query("SELECT id FROM t WHERE " + predicate))
                    .describedAs(predicate.length() > 80 ? predicate.substring(0, 80) : predicate)
                    .matches("SELECT id FROM " + local + " WHERE " + predicate)
                    .isNotFullyPushedDown(FilterNode.class);
        }
        // A test for NULL of a string predicate gives Trino's answer. Trino itself turns (status = 'paid') IS NULL into
        // status IS NULL, which is exact whatever the case; the others stay in Trino
        for (String predicate : List.of("(status = 'paid') IS NULL", "(status = 'PAID') IS NOT NULL", "(status LIKE 'P%') IS NULL", "(status > 'a' OR id = 4) IS NULL", "(NOT (status = 'paid')) IS NOT NULL")) {
            assertThat(query("SELECT id FROM t WHERE " + predicate)).describedAs(predicate).matches("SELECT id FROM " + local + " WHERE " + predicate);
        }
        for (String predicate : List.of("(status LIKE 'P%') IS NULL", "(status > 'a' OR id = 4) IS NULL", "(status = 'paid' AND id = 1) IS NULL")) {
            assertThat(query("SELECT id FROM t WHERE " + predicate)).describedAs(predicate).isNotFullyPushedDown(FilterNode.class);
        }
        assertThat(query("SELECT id FROM t WHERE (id > 1) IS NOT NULL")).matches("VALUES BIGINT '1', 2, 3, 4");
        // everything that does not depend on strings is still pushed down
        assertThat(query("SELECT count(*), sum(amount) FROM t WHERE id > 1")).isFullyPushedDown();
    }
}
