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

import io.airlift.slice.Slice;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorSession;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static java.util.Objects.requireNonNull;

/**
 * Adds the reason the remote database keeps in a log of its own to the error of a failed JDBC insert.
 * <p>
 * The database only reports that rows were rejected and where to look up why. Looking it up is best effort:
 * when it fails or finds nothing, the error is passed on as it is.
 */
public class ErrorDetailPageSink
        implements ConnectorPageSink
{
    private final ConnectorPageSink delegate;
    private final ConnectorSession session;
    private final ConnectionFactory connectionFactory;
    private final OlapDialect dialect;

    public ErrorDetailPageSink(ConnectorPageSink delegate, ConnectorSession session, ConnectionFactory connectionFactory, OlapDialect dialect)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.session = requireNonNull(session, "session is null");
        this.connectionFactory = requireNonNull(connectionFactory, "connectionFactory is null");
        this.dialect = requireNonNull(dialect, "dialect is null");
    }

    @Override
    public long getCompletedBytes()
    {
        return delegate.getCompletedBytes();
    }

    @Override
    public long getMemoryUsage()
    {
        return delegate.getMemoryUsage();
    }

    @Override
    public long getValidationCpuNanos()
    {
        return delegate.getValidationCpuNanos();
    }

    @Override
    public CompletableFuture<?> appendPage(Page page)
    {
        try {
            return delegate.appendPage(page);
        }
        catch (TrinoException e) {
            throw withDetail(e);
        }
    }

    @Override
    public void closeIdleWriters()
    {
        delegate.closeIdleWriters();
    }

    @Override
    public CompletableFuture<Collection<Slice>> finish()
    {
        try {
            return delegate.finish();
        }
        catch (TrinoException e) {
            throw withDetail(e);
        }
    }

    @Override
    public void abort()
    {
        delegate.abort();
    }

    private TrinoException withDetail(TrinoException failure)
    {
        if (failure.getMessage() == null) {
            return failure;
        }
        Optional<String> detail;
        try (Connection connection = connectionFactory.openConnection(session)) {
            detail = dialect.insertErrorDetail(connection, failure.getMessage());
        }
        catch (SQLException | RuntimeException e) {
            return failure;
        }
        if (detail.isEmpty()) {
            return failure;
        }
        TrinoException detailed = new TrinoException(failure::getErrorCode, failure.getMessage() + "\n" + detail.get(), failure.getCause());
        detailed.setStackTrace(failure.getStackTrace());
        return detailed;
    }
}
