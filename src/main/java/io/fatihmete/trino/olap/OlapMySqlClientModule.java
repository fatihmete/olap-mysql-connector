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

import com.google.inject.Binder;
import com.google.inject.Provides;
import com.google.inject.Scopes;
import com.google.inject.Singleton;
import io.airlift.configuration.AbstractConfigurationAwareModule;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.DecimalModule;
import io.trino.plugin.jdbc.ForBaseJdbc;
import io.trino.plugin.jdbc.JdbcClient;
import io.trino.plugin.jdbc.JdbcJoinPushdownConfig;
import io.trino.plugin.jdbc.JdbcJoinPushdownSupportModule;
import io.trino.plugin.jdbc.JdbcMetadataConfig;
import io.trino.plugin.jdbc.JdbcMetadataFactory;
import io.trino.plugin.jdbc.JdbcPageSinkProvider;
import io.trino.plugin.jdbc.JdbcStatisticsConfig;
import io.trino.plugin.jdbc.JdbcWriteConfig;
import io.trino.plugin.jdbc.TimestampTimeZoneDomain;
import io.trino.plugin.jdbc.credential.CredentialProvider;
import io.trino.plugin.jdbc.ptf.Query;
import io.trino.plugin.mysql.MySqlClientModule;
import io.trino.plugin.mysql.MySqlConfig;
import io.trino.plugin.mysql.MySqlJdbcConfig;
import io.trino.spi.connector.ConnectorPageSinkProvider;
import io.trino.spi.function.table.ConnectorTableFunction;

import java.sql.SQLException;

import static com.google.inject.multibindings.Multibinder.newSetBinder;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.trino.plugin.jdbc.DecimalModule.MappingToNumber.ON_BY_DEFAULT;
import static io.trino.plugin.jdbc.JdbcModule.bindSessionPropertiesProvider;
import static io.trino.plugin.jdbc.JdbcModule.bindTablePropertiesProvider;
import static io.trino.plugin.jdbc.JoinPushdownStrategy.EAGER;

public class OlapMySqlClientModule
        extends AbstractConfigurationAwareModule
{
    // One INSERT statement is one load transaction (one tablet version) remotely, so batches must be large
    public static final int DEFAULT_WRITE_BATCH_SIZE = 10_000;

    @Override
    protected void setup(Binder binder)
    {
        OlapMySqlConfig olapConfig = buildConfigObject(OlapMySqlConfig.class);
        OlapDialect dialect = createDialect(olapConfig);
        binder.bind(OlapDialect.class).toInstance(dialect);
        configBinder(binder).bindConfig(OlapStreamLoadConfig.class);
        if (!dialect.sessionVariables().isEmpty()) {
            // a connection that the driver opened again on its own would not have the session variables
            configBinder(binder).bindConfigDefaults(MySqlConfig.class, config -> config.setAutoReconnect(false));
        }
        binder.bind(JdbcClient.class).annotatedWith(ForBaseJdbc.class).to(OlapMySqlClient.class).in(Scopes.SINGLETON);
        configBinder(binder).bindConfigDefaults(JdbcMetadataConfig.class, config -> config.setBulkListColumns(true));
        // The remote database is an analytical engine: prefer running work there over pulling rows into Trino
        configBinder(binder).bindConfigDefaults(JdbcJoinPushdownConfig.class, config -> config.setJoinPushdownStrategy(EAGER));
        configBinder(binder).bindConfigDefaults(JdbcWriteConfig.class, config -> config
                .setNonTransactionalInsert(true)
                // the only MERGE implementation; without it every UPDATE or DELETE that is not a single remote statement fails
                .setNonTransactionalMerge(true)
                .setWriteBatchSize(DEFAULT_WRITE_BATCH_SIZE));
        newOptionalBinder(binder, TimestampTimeZoneDomain.class).setBinding().toInstance(TimestampTimeZoneDomain.UTC_ONLY);
        configBinder(binder).bindConfig(MySqlJdbcConfig.class);
        configBinder(binder).bindConfig(MySqlConfig.class);
        configBinder(binder).bindConfig(JdbcStatisticsConfig.class);
        bindSessionPropertiesProvider(binder, OlapSessionProperties.class);
        newOptionalBinder(binder, JdbcMetadataFactory.class).setBinding().to(OlapJdbcMetadataFactory.class).in(Scopes.SINGLETON);
        binder.bind(StreamLoadHttpClient.class).in(Scopes.SINGLETON);
        binder.bind(StreamLoadCommitter.class).in(Scopes.SINGLETON);
        binder.bind(JdbcPageSinkProvider.class).in(Scopes.SINGLETON);
        newOptionalBinder(binder, ConnectorPageSinkProvider.class).setBinding().to(OlapPageSinkProvider.class).in(Scopes.SINGLETON);
        bindTablePropertiesProvider(binder, OlapTableProperties.class);
        install(DecimalModule.withNumberMapping(ON_BY_DEFAULT));
        install(new JdbcJoinPushdownSupportModule());
        newSetBinder(binder, ConnectorTableFunction.class).addBinding().toProvider(Query.class).in(Scopes.SINGLETON);
    }

    private static OlapDialect createDialect(OlapMySqlConfig config)
    {
        return switch (config.getDialect()) {
            case STARROCKS -> new StarRocksDialect();
            case DORIS -> new DorisDialect();
        };
    }

    @Provides
    @Singleton
    @ForBaseJdbc
    public static ConnectionFactory createConnectionFactory(BaseJdbcConfig config, CredentialProvider credentialProvider, MySqlConfig mySqlConfig, OpenTelemetry openTelemetry, OlapDialect dialect)
            throws SQLException
    {
        ConnectionFactory connectionFactory = MySqlClientModule.createConnectionFactory(config, credentialProvider, mySqlConfig, openTelemetry);
        if (dialect.sessionVariables().isEmpty()) {
            return connectionFactory;
        }
        return new SessionVariablesConnectionFactory(connectionFactory, dialect.sessionVariables());
    }
}
