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

import com.google.errorprone.annotations.CanIgnoreReturnValue;
import io.airlift.log.Logger;
import io.trino.Session;
import io.trino.plugin.jdbc.JdbcPlugin;
import io.trino.plugin.mysql.MySqlClientModule;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;

import java.util.HashMap;
import java.util.Map;

import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.testing.TestingSession.testSessionBuilder;

public final class OlapMySqlQueryRunner
{
    public static final String CATALOG = "olap";
    /**
     * The unmodified Trino MySQL connector pointed at the same server, for before/after comparisons.
     */
    public static final String STOCK_CATALOG = "stock_mysql";

    private OlapMySqlQueryRunner() {}

    public static Builder builder(TestingOlapServer server, String schema)
    {
        return builder(schema, connectorProperties(server));
    }

    /**
     * A query runner for a server that is only known by its addresses, such as one that another process started.
     */
    public static Builder builder(String schema, Map<String, String> connectorProperties)
    {
        return new Builder(schema)
                .addConnectorProperties(connectorProperties);
    }

    public static Map<String, String> connectorProperties(TestingOlapServer server)
    {
        return Map.of(
                "olap.dialect", server.getDialect().name(),
                "connection-url", server.getJdbcUrl(),
                "connection-user", server.getUsername());
    }

    public static Session session(String schema)
    {
        return testSessionBuilder()
                .setCatalog(CATALOG)
                .setSchema(schema)
                .build();
    }

    public static final class Builder
            extends DistributedQueryRunner.Builder<Builder>
    {
        private final Map<String, String> connectorProperties = new HashMap<>();
        private boolean stockCatalog;

        private Builder(String schema)
        {
            super(session(schema));
        }

        @CanIgnoreReturnValue
        public Builder addConnectorProperties(Map<String, String> connectorProperties)
        {
            this.connectorProperties.putAll(connectorProperties);
            return this;
        }

        @CanIgnoreReturnValue
        public Builder withStockCatalog()
        {
            this.stockCatalog = true;
            return this;
        }

        @Override
        public DistributedQueryRunner build()
                throws Exception
        {
            DistributedQueryRunner queryRunner = super.build();
            try {
                queryRunner.installPlugin(new TpchPlugin());
                queryRunner.createCatalog("tpch", "tpch");

                queryRunner.installPlugin(new OlapMySqlPlugin());
                queryRunner.createCatalog(CATALOG, "olap_mysql", connectorProperties);

                if (stockCatalog) {
                    queryRunner.installPlugin(new JdbcPlugin("stock_mysql", MySqlClientModule::new));
                    queryRunner.createCatalog(STOCK_CATALOG, "stock_mysql", Map.of(
                            "connection-url", connectorProperties.get("connection-url"),
                            "connection-user", connectorProperties.get("connection-user"),
                            // the MySQL connector reads statistics from tables the remote database does not have
                            "statistics.enabled", "false"));
                }
                return queryRunner;
            }
            catch (Throwable e) {
                closeAllSuppress(e, queryRunner);
                throw e;
            }
        }
    }

    static void main()
            throws Exception
    {
        TestingOlapServer server = new TestingOlapServer(OlapDialectType.STARROCKS);
        server.execute("CREATE DATABASE IF NOT EXISTS test");
        QueryRunner queryRunner = builder(server, "test")
                .addCoordinatorProperty("http-server.http.port", "8080")
                .build();

        Logger log = Logger.get(OlapMySqlQueryRunner.class);
        log.info("======== SERVER STARTED ========");
        log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
    }
}
