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
import io.airlift.log.Logger;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.plugin.jdbc.JdbcErrorCode.JDBC_ERROR;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Commits the load transactions of Stream Load.
 * <p>
 * StarRocks lets a commit be repeated. Doris does not: it refuses to commit a transaction again, in the same words as
 * for a transaction that was aborted, and it answers a commit before queries see the rows. Where the dialect says so
 * ({@link OlapDialect#tracksStreamLoadStates}), the state of the transactions is therefore looked up.
 */
public class StreamLoadCommitter
{
    private static final Logger log = Logger.get(StreamLoadCommitter.class);
    private static final long MIN_POLL_DELAY_MILLIS = 10;
    private static final long MAX_POLL_DELAY_MILLIS = 500;

    private final OlapDialect dialect;
    private final StreamLoadHttpClient httpClient;
    private final ConnectionFactory connectionFactory;

    @Inject
    public StreamLoadCommitter(OlapDialect dialect, StreamLoadHttpClient httpClient, ConnectionFactory connectionFactory)
    {
        this.dialect = requireNonNull(dialect, "dialect is null");
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.connectionFactory = requireNonNull(connectionFactory, "connectionFactory is null");
    }

    /**
     * Fails when one of the transactions was aborted, for example because it was prepared too long ago. To be called
     * before the first commit of a statement, while the statement can still fail without leaving rows.
     */
    public void checkNotAborted(ConnectorSession session, String databaseName, Collection<String> labels)
    {
        if (!dialect.tracksStreamLoadStates() || labels.isEmpty()) {
            return;
        }
        Map<String, StreamLoadState> states;
        try (Connection connection = connectionFactory.openConnection(session)) {
            states = dialect.streamLoadStates(connection, databaseName, labels);
        }
        catch (SQLException e) {
            throw new TrinoException(JDBC_ERROR, "Failed to look up the load transactions of the query: " + e.getMessage(), e);
        }
        for (String label : labels) {
            if (states.get(label) == StreamLoadState.ABORTED) {
                throw new TrinoException(JDBC_ERROR, "Stream Load failed: the remote database aborted load %s before the query finished; no rows were written. A load expires when it is prepared for too long before the query commits it".formatted(label));
            }
        }
    }

    public void commit(ConnectorSession session, String databaseName, String label)
    {
        if (!dialect.tracksStreamLoadStates()) {
            // a commit can be repeated: committing a transaction again is not an error
            httpClient.retry(() -> dialect.commitStreamLoad(httpClient, session.getIdentity(), databaseName, label));
            return;
        }
        for (int attempt = 0; ; attempt++) {
            try {
                dialect.commitStreamLoad(httpClient, session.getIdentity(), databaseName, label);
                return;
            }
            catch (TrinoException e) {
                boolean unanswered = e instanceof StreamLoadTransportException;
                if (unanswered) {
                    // the request can still be on its way
                    StreamLoadHttpClient.waitBeforeRetry(attempt);
                }
                // Also after a refusal: a request that was given up can have been carried out since
                Optional<StreamLoadState> state = state(session, databaseName, label);
                if (state.equals(Optional.of(StreamLoadState.COMMITTED)) || state.equals(Optional.of(StreamLoadState.VISIBLE))) {
                    return;
                }
                if (!unanswered || attempt >= httpClient.maxRetries() || state.equals(Optional.of(StreamLoadState.ABORTED))) {
                    throw e;
                }
            }
        }
    }

    /**
     * Waits until queries see the rows of committed transactions.
     *
     * @param required whether to fail when that takes too long. Otherwise the rows, which are committed for good, are left to appear later
     */
    public void awaitVisible(ConnectorSession session, String databaseName, Collection<String> labels, boolean required)
    {
        if (!dialect.tracksStreamLoadStates() || labels.isEmpty()) {
            return;
        }
        String reason = "they were not visible after %s seconds".formatted(httpClient.timeoutSeconds());
        long start = System.nanoTime();
        long delayMillis = MIN_POLL_DELAY_MILLIS;
        try (Connection connection = connectionFactory.openConnection(session)) {
            while (SECONDS.convert(System.nanoTime() - start, NANOSECONDS) < httpClient.timeoutSeconds()) {
                Map<String, StreamLoadState> states = dialect.streamLoadStates(connection, databaseName, labels);
                // the remote database only forgets a transaction some time after it has become visible
                if (labels.stream().allMatch(label -> states.getOrDefault(label, StreamLoadState.VISIBLE) == StreamLoadState.VISIBLE)) {
                    return;
                }
                Thread.sleep(delayMillis);
                delayMillis = Math.min(delayMillis * 2, MAX_POLL_DELAY_MILLIS);
            }
        }
        catch (SQLException e) {
            reason = "looking them up failed: " + e.getMessage();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TrinoException(JDBC_ERROR, "Interrupted while waiting for committed loads to become visible", e);
        }
        if (required) {
            throw new TrinoException(JDBC_ERROR, "Stream Load failed: cannot copy the committed loads from the temporary table, because " + reason);
        }
        log.warn("The loads of query %s are committed, but %s", session.getQueryId(), reason);
    }

    private Optional<StreamLoadState> state(ConnectorSession session, String databaseName, String label)
    {
        try (Connection connection = connectionFactory.openConnection(session)) {
            return Optional.ofNullable(dialect.streamLoadStates(connection, databaseName, List.of(label)).get(label));
        }
        catch (SQLException | RuntimeException e) {
            return Optional.empty();
        }
    }
}
