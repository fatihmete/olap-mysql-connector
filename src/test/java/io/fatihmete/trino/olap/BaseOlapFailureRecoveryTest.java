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
import com.google.inject.Module;
import io.trino.operator.RetryPolicy;
import io.trino.plugin.jdbc.BaseJdbcFailureRecoveryTest;
import io.trino.testing.QueryRunner;
import io.trino.tpch.TpchTable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.testing.QueryAssertions.copyTpchTables;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Trino's failure recovery tests for JDBC connectors, against the remote database: queries run with a retry policy
 * while task failures, request failures and timeouts are injected, and have to finish with the right result.
 * <p>
 * Writes with retries go through a temporary table, so the catalog is created with
 * {@code insert.non-transactional-insert.enabled=false}; Trino refuses them otherwise.
 */
public abstract class BaseOlapFailureRecoveryTest
        extends BaseJdbcFailureRecoveryTest
{
    protected TestingOlapServer server;
    protected String schema;

    protected BaseOlapFailureRecoveryTest(RetryPolicy retryPolicy)
    {
        super(retryPolicy);
    }

    protected OlapDialectType dialect()
    {
        return OlapDialectType.STARROCKS;
    }

    /**
     * Catalog properties in addition to the ones retries require.
     */
    protected Map<String, String> connectorProperties()
    {
        return ImmutableMap.of();
    }

    @Override
    protected QueryRunner createQueryRunner(
            List<TpchTable<?>> requiredTpchTables,
            Map<String, String> configProperties,
            Map<String, String> coordinatorProperties,
            Module failureInjectionModule)
            throws Exception
    {
        server = TestingOlapServer.acquireShared(dialect());
        schema = "test_" + randomNameSuffix();
        server.execute("CREATE DATABASE " + schema);
        QueryRunner queryRunner = OlapMySqlQueryRunner.builder(server, schema)
                .addConnectorProperties(ImmutableMap.<String, String>builder()
                        .put("insert.non-transactional-insert.enabled", "false")
                        .putAll(connectorProperties())
                        .buildOrThrow())
                .setExtraProperties(configProperties)
                .setCoordinatorProperties(coordinatorProperties)
                .withExchange("filesystem")
                .setAdditionalModule(failureInjectionModule)
                .build();
        copyTpchTables(queryRunner, "tpch", TINY_SCHEMA_NAME, requiredTpchTables);
        return queryRunner;
    }

    /**
     * A statement that is sent to the remote database as one UPDATE has no tasks to retry and works as always.
     */
    @Test
    @Override
    protected void testUpdate()
    {
        String table = createPrimaryKeyOrders();
        long rows = (long) computeScalar("SELECT count(*) FROM orders WHERE custkey = 1");
        assertThat(rows).isPositive();
        assertUpdate("UPDATE " + table + " SET shippriority = 101 WHERE custkey = 1", rows);
        assertThat(query("SELECT count(*) FROM " + table + " WHERE shippriority = 101")).matches("VALUES BIGINT '" + rows + "'");
        assertUpdate("DROP TABLE " + table);
    }

    @Test
    @Override
    protected void testDeleteWithSubquery()
    {
        assertRowByRowChangeIsRefused("DELETE FROM <table> WHERE custkey IN (SELECT custkey FROM customer WHERE nationkey = 1)");
    }

    @Test
    @Override
    protected void testUpdateWithSubquery()
    {
        assertRowByRowChangeIsRefused("UPDATE <table> SET shippriority = 101 WHERE custkey = (SELECT min(custkey) FROM customer)");
    }

    @Test
    @Override
    protected void testMerge()
    {
        assertRowByRowChangeIsRefused(
                """
                MERGE INTO <table> t
                USING (SELECT orderkey, 'X' clerk FROM <table>) s
                ON t.orderkey = s.orderkey
                WHEN MATCHED AND s.orderkey > 1000
                    THEN UPDATE SET clerk = t.clerk || s.clerk
                WHEN MATCHED AND s.orderkey <= 1000
                    THEN DELETE
                """);
    }

    /**
     * MERGE and the changes Trino executes row by row have no transactional implementation, so a retried task
     * could apply its changes twice. Trino refuses them when retries are enabled, and the table stays as it is.
     */
    private void assertRowByRowChangeIsRefused(String sql)
    {
        String table = createPrimaryKeyOrders();
        assertThat(query(sql.replace("<table>", table)))
                .failure().hasMessageContaining("Query and task retries are incompatible with non-transactional merge");
        assertThat(query("SELECT count(*), sum(shippriority), count(DISTINCT clerk) FROM " + table))
                .matches("SELECT count(*), sum(shippriority), count(DISTINCT clerk) FROM orders");
        assertUpdate("DROP TABLE " + table);
    }

    private String createPrimaryKeyOrders()
    {
        String table = "orders_pk_" + randomNameSuffix();
        assertUpdate(
                "CREATE TABLE " + table + " (orderkey bigint NOT NULL, custkey bigint, clerk varchar(15), shippriority integer) " +
                        "WITH (key_type = '" + (dialect() == OlapDialectType.DORIS ? "UNIQUE" : "PRIMARY") + "', keys = ARRAY['orderkey'], distributed_by = ARRAY['orderkey'])");
        assertUpdate("INSERT INTO " + table + " SELECT orderkey, custkey, clerk, shippriority FROM orders", 15000);
        return table;
    }

    @AfterAll
    public void dropSchema()
    {
        if (server == null) {
            return;
        }
        try {
            if (schema != null) {
                server.execute("DROP DATABASE IF EXISTS " + schema + " FORCE");
            }
        }
        finally {
            TestingOlapServer.releaseShared(dialect());
            server = null;
        }
    }
}
