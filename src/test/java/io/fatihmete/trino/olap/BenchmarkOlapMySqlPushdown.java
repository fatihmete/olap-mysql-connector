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

import io.trino.Session;
import io.trino.testing.MaterializedResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.fatihmete.trino.olap.OlapMySqlQueryRunner.CATALOG;
import static io.fatihmete.trino.olap.OlapMySqlQueryRunner.STOCK_CATALOG;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.util.Locale.ENGLISH;

/**
 * Before/after comparison on 5 million rows: the unmodified Trino MySQL connector against this connector,
 * both reading the same remote table.
 * <p>
 * Not part of the regular test run. Run it with:
 * <pre>
 * ./mvnw test -Dtest=BenchmarkOlapMySqlPushdown -Dolap.benchmark=true -Dair.check.skip-all=true
 * ./mvnw test -Dtest=BenchmarkOlapMySqlPushdown -Dolap.benchmark=true -Dolap.benchmark.dialect=doris -Dair.check.skip-all=true
 * </pre>
 */
@EnabledIfSystemProperty(named = "olap.benchmark", matches = "true")
final class BenchmarkOlapMySqlPushdown
        extends BaseOlapMySqlTest
{
    private static final int ROWS = 5_000_000;
    private static final int RUNS = 5;

    @Override
    protected OlapDialectType dialect()
    {
        return OlapDialectType.valueOf(System.getProperty("olap.benchmark.dialect", "starrocks").toUpperCase(ENGLISH));
    }

    @Override
    protected boolean withStockCatalog()
    {
        return true;
    }

    @Override
    protected void setUpTables()
    {
        onRemote(
                """
                CREATE TABLE ${schema}.orders (
                    id BIGINT NOT NULL,
                    status VARCHAR(20),
                    region_id INT,
                    customer VARCHAR(40),
                    amount DECIMAL(18, 2),
                    created DATETIME
                )
                DUPLICATE KEY (id) DISTRIBUTED BY HASH (id) BUCKETS 4
                PROPERTIES ('replication_num' = '1')
                """);
        onRemote(
                """
                INSERT INTO ${schema}.orders
                SELECT
                    generate_series,
                    CASE generate_series % 5 WHEN 0 THEN 'paid' WHEN 1 THEN 'pending' WHEN 2 THEN 'shipped' WHEN 3 THEN 'refunded' ELSE 'cancelled' END,
                    generate_series % 100,
                    concat('customer-', CAST(generate_series % 50000 AS STRING)),
                    CAST((generate_series % 100000) / 100.0 AS DECIMAL(18, 2)),
                    date_add('2024-01-01 00:00:00', INTERVAL generate_series SECOND)
                FROM ${series}
                """
                        .replace("${series}", isDoris()
                                ? "(SELECT number + 1 AS generate_series FROM numbers('number' = '${rows}')) series"
                                : "TABLE(generate_series(1, ${rows}))")
                        .replace("${rows}", Integer.toString(ROWS)));
    }

    @Test
    void benchmark()
    {
        Map<String, String> queries = new LinkedHashMap<>();
        queries.put("one row by key", "SELECT * FROM orders WHERE id = 2500000");
        queries.put("group by number", "SELECT region_id, count(*), sum(amount) FROM orders GROUP BY region_id");
        queries.put("group by text", "SELECT status, count(*), sum(amount) FROM orders GROUP BY status");
        queries.put("filtered group by text", "SELECT status, count(*), sum(amount) FROM orders WHERE status = 'paid' GROUP BY status");
        queries.put("sum of a product", "SELECT status, sum(region_id * amount) FROM orders GROUP BY status");
        queries.put("filter on an expression", "SELECT count(*) FROM orders WHERE id % 10 = 3 AND amount * (1 - DECIMAL '0.18') > 500");
        queries.put("100 newest rows", "SELECT * FROM orders ORDER BY created DESC LIMIT 100");
        queries.put("100 first customers by name", "SELECT customer, count(*) FROM orders GROUP BY customer ORDER BY customer LIMIT 100");

        StringBuilder report = new StringBuilder("\n\n| Query | MySQL connector (ms) | olap_mysql (ms) | Speedup |\n|---|---:|---:|---:|\n");
        for (Map.Entry<String, String> query : queries.entrySet()) {
            MaterializedResult stockResult = computeActual(session(STOCK_CATALOG), query.getValue());
            MaterializedResult olapResult = computeActual(session(CATALOG), query.getValue());
            assertEqualsIgnoreOrder(olapResult.getMaterializedRows(), stockResult.getMaterializedRows(), query.getKey());

            long stock = medianMillis(session(STOCK_CATALOG), query.getValue());
            long olap = medianMillis(session(CATALOG), query.getValue());
            report.append("| %s | %d | %d | %.1fx |\n".formatted(query.getKey(), stock, olap, (double) stock / Math.max(olap, 1)));
        }
        System.out.println(report);
    }

    private long medianMillis(Session session, String sql)
    {
        List<Long> timings = new ArrayList<>();
        for (int run = 0; run < RUNS; run++) {
            long start = System.nanoTime();
            computeActual(session, sql);
            timings.add((System.nanoTime() - start) / 1_000_000);
        }
        return timings.stream().sorted().toList().get(RUNS / 2);
    }

    private Session session(String catalog)
    {
        return testSessionBuilder()
                .setCatalog(catalog)
                .setSchema(schema)
                .build();
    }
}
