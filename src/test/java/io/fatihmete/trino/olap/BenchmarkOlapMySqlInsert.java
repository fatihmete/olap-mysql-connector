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
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.util.Map;

import static io.fatihmete.trino.olap.OlapMySqlQueryRunner.CATALOG;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Compares the two insert modes of the connector on the same data: batched {@code INSERT ... VALUES} statements
 * over the MySQL protocol and Stream Load. Not a test: run it explicitly with
 * <pre>
 * ./mvnw test -Dtest=BenchmarkOlapMySqlInsert -Dolap.benchmark=true -Dair.check.skip-all=true
 * </pre>
 */
@EnabledIfSystemProperty(named = "olap.benchmark", matches = "true")
final class BenchmarkOlapMySqlInsert
        extends BaseOlapMySqlTest
{
    private static final String JDBC_CATALOG = "olap_jdbc";
    private static final String SOURCE = "tpch.sf1.lineitem";
    private static final String COLUMNS = "orderkey, partkey, suppkey, linenumber, CAST(quantity AS decimal(12, 2)) AS quantity, CAST(extendedprice AS decimal(12, 2)) AS extendedprice, returnflag, shipdate, shipmode, comment";

    @Override
    protected OlapDialectType dialect()
    {
        return OlapDialectType.valueOf(System.getProperty("olap.benchmark.dialect", "starrocks").toUpperCase(ENGLISH));
    }

    @Override
    protected Map<String, String> connectorProperties()
    {
        return streamLoadProperties();
    }

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = super.createQueryRunner();
        queryRunner.createCatalog(JDBC_CATALOG, "olap_mysql", Map.of(
                "olap.dialect", dialect().name(),
                "connection-url", server.getJdbcUrl(),
                "connection-user", server.getUsername()));
        return queryRunner;
    }

    @Test
    void benchmark()
    {
        StringBuilder report = new StringBuilder("\n\n| Rows | JDBC insert (s) | Stream Load (s) | Speedup |\n|---:|---:|---:|---:|\n");
        for (int rows : new int[] {100_000, 1_000_000, 6_001_215}) {
            double jdbc = rows > 1_000_000 ? Double.NaN : load(JDBC_CATALOG, "jdbc_" + rows, rows);
            double streamLoad = load(CATALOG, "stream_" + rows, rows);
            report.append(Double.isNaN(jdbc)
                    ? "| %,d | not run | %.1f | |\n".formatted(rows, streamLoad)
                    : "| %,d | %.1f | %.1f | %.1fx |\n".formatted(rows, jdbc, streamLoad, jdbc / streamLoad));
        }
        System.out.println(report);
    }

    private double load(String catalog, String table, int rows)
    {
        Session session = testSessionBuilder().setCatalog(catalog).setSchema(schema).build();
        String select = "SELECT %s FROM %s WHERE orderkey <= (SELECT max(orderkey) FROM (SELECT orderkey FROM %s ORDER BY orderkey LIMIT %s))".formatted(COLUMNS, SOURCE, SOURCE, rows);
        // the table is created empty first, so that only the insert is measured
        computeActual(session, "CREATE TABLE %s WITH (distributed_by = ARRAY['orderkey']) AS %s WITH NO DATA".formatted(table, select));
        long start = System.nanoTime();
        long inserted = (long) computeActual(session, "INSERT INTO %s %s".formatted(table, select)).getOnlyValue();
        double seconds = (System.nanoTime() - start) / 1e9;
        assertThat(computeActual(session, "SELECT count(*) FROM " + table).getOnlyValue()).isEqualTo(inserted);
        computeActual(session, "DROP TABLE " + table);
        return seconds;
    }
}
