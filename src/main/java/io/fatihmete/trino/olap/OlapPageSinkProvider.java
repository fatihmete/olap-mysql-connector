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

import com.google.inject.Inject;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.JdbcOutputTableHandle;
import io.trino.plugin.jdbc.JdbcPageSinkProvider;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMergeSink;
import io.trino.spi.connector.ConnectorMergeTableHandle;
import io.trino.spi.connector.ConnectorOutputTableHandle;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorPageSinkId;
import io.trino.spi.connector.ConnectorPageSinkProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.MemoryContext;

import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Writes with Stream Load when it is the configured insert mode and with JDBC otherwise. MERGE always uses JDBC.
 */
public class OlapPageSinkProvider
        implements ConnectorPageSinkProvider
{
    private final JdbcPageSinkProvider jdbcPageSinkProvider;
    private final ConnectionFactory connectionFactory;
    private final OlapDialect dialect;
    private final StreamLoadHttpClient httpClient;
    private final StreamLoadCommitter streamLoadCommitter;
    private final boolean streamLoad;
    private final long batchBytes;

    @Inject
    public OlapPageSinkProvider(JdbcPageSinkProvider jdbcPageSinkProvider, ConnectionFactory connectionFactory, OlapDialect dialect, StreamLoadHttpClient httpClient, StreamLoadCommitter streamLoadCommitter, OlapStreamLoadConfig config)
    {
        this.jdbcPageSinkProvider = requireNonNull(jdbcPageSinkProvider, "jdbcPageSinkProvider is null");
        this.connectionFactory = requireNonNull(connectionFactory, "connectionFactory is null");
        this.dialect = requireNonNull(dialect, "dialect is null");
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.streamLoadCommitter = requireNonNull(streamLoadCommitter, "streamLoadCommitter is null");
        this.streamLoad = config.getInsertMode() == OlapInsertMode.STREAM_LOAD;
        this.batchBytes = config.getBatchSize().toBytes();
    }

    @Override
    public ConnectorPageSink createPageSink(
            ConnectorTransactionHandle transactionHandle,
            ConnectorSession session,
            ConnectorOutputTableHandle tableHandle,
            Optional<ConnectorTableCredentials> tableCredentials,
            ConnectorPageSinkId pageSinkId)
    {
        if (streamLoad) {
            return new StreamLoadPageSink(session, (JdbcOutputTableHandle) tableHandle, pageSinkId, dialect, httpClient, streamLoadCommitter, batchBytes);
        }
        return new ErrorDetailPageSink(jdbcPageSinkProvider.createPageSink(transactionHandle, session, tableHandle, tableCredentials, pageSinkId), session, connectionFactory, dialect);
    }

    @Override
    public ConnectorPageSink createPageSink(
            ConnectorTransactionHandle transactionHandle,
            ConnectorSession session,
            ConnectorInsertTableHandle tableHandle,
            Optional<ConnectorTableCredentials> tableCredentials,
            ConnectorPageSinkId pageSinkId)
    {
        if (streamLoad) {
            return new StreamLoadPageSink(session, (JdbcOutputTableHandle) tableHandle, pageSinkId, dialect, httpClient, streamLoadCommitter, batchBytes);
        }
        return new ErrorDetailPageSink(jdbcPageSinkProvider.createPageSink(transactionHandle, session, tableHandle, tableCredentials, pageSinkId), session, connectionFactory, dialect);
    }

    @Override
    public ConnectorMergeSink createMergeSink(
            ConnectorTransactionHandle transactionHandle,
            ConnectorSession session,
            ConnectorMergeTableHandle mergeHandle,
            Optional<ConnectorTableCredentials> tableCredentials,
            ConnectorPageSinkId pageSinkId,
            MemoryContext memoryContext)
    {
        return jdbcPageSinkProvider.createMergeSink(transactionHandle, session, mergeHandle, tableCredentials, pageSinkId, memoryContext);
    }
}
