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

import com.google.common.collect.ImmutableList;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.jdbc.JdbcOutputTableHandle;
import io.trino.spi.Page;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorPageSinkId;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.security.ConnectorIdentity;

import java.net.URI;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;

/**
 * Writes rows with Stream Load. Every batch is loaded in a transaction of its own that is prepared but not committed;
 * the identifiers of those transactions are the fragments of this sink, and the coordinator commits all of them
 * when the query finishes, see {@link OlapMySqlClient#finishInsertTable}.
 * <p>
 * With fault-tolerant execution the rows go to a temporary table together with the identifier of this sink, and the
 * coordinator copies the rows of the successful sinks to the target table. The load transactions are then committed
 * right away, and the fragment of this sink is its identifier.
 */
public class StreamLoadPageSink
        implements ConnectorPageSink
{
    private static final String LABEL_PREFIX = "trino_";

    private final OlapDialect dialect;
    private final StreamLoadHttpClient httpClient;
    private final StreamLoadCommitter committer;
    private final ConnectorSession session;
    private final ConnectorIdentity identity;
    private final String queryId;
    private final String databaseName;
    private final String tableName;
    private final StreamLoadRowEncoder encoder;
    private final Map<String, String> headers;
    private final long batchBytes;
    private final long pageSinkId;
    private final boolean commitImmediately;

    // every transaction that may exist remotely and is not committed
    private final List<Long> transactions = new ArrayList<>();
    // the transactions among them that are prepared: the only ones that may ever be committed
    private final List<Long> prepared = new ArrayList<>();
    // the labels of the transactions this sink has committed itself
    private final List<String> committed = new ArrayList<>();
    private final StringBuilder row = new StringBuilder();
    private DynamicSliceOutput buffer;
    private boolean closed;

    public StreamLoadPageSink(ConnectorSession session, JdbcOutputTableHandle handle, ConnectorPageSinkId pageSinkId, OlapDialect dialect, StreamLoadHttpClient httpClient, StreamLoadCommitter committer, long batchBytes)
    {
        this.dialect = requireNonNull(dialect, "dialect is null");
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.committer = requireNonNull(committer, "committer is null");
        this.session = requireNonNull(session, "session is null");
        this.identity = session.getIdentity();
        this.queryId = session.getQueryId();
        this.pageSinkId = pageSinkId.getId();
        this.commitImmediately = handle.getPageSinkIdColumnName().isPresent();
        this.databaseName = OlapMySqlClient.databaseName(handle.getRemoteTableName());
        // a transactional insert and CREATE TABLE AS write into a temporary table first
        this.tableName = handle.getTemporaryTableName().orElse(handle.getRemoteTableName().getTableName());
        handle.getColumnNames().forEach(dialect::checkStreamLoadColumnName);
        this.encoder = new StreamLoadRowEncoder(handle.getColumnNames(), handle.getColumnTypes(), dialect.streamLoadJsonAsText(), handle.getPageSinkIdColumnName(), pageSinkId.getId());
        this.headers = encoder.headers();
        this.batchBytes = batchBytes;
    }

    /**
     * The common start of the labels of all load transactions of a query.
     */
    public static String labelPrefix(String queryId)
    {
        return LABEL_PREFIX + queryId + "_";
    }

    public static String label(String queryId, long transaction)
    {
        return labelPrefix(queryId) + Long.toHexString(transaction);
    }

    @Override
    public CompletableFuture<?> appendPage(Page page)
    {
        for (int position = 0; position < page.getPositionCount(); position++) {
            row.setLength(0);
            encoder.appendRow(row, page, position);
            if (buffer == null) {
                buffer = new DynamicSliceOutput(1024);
                buffer.appendByte('[');
            }
            else {
                buffer.appendByte(',');
            }
            buffer.appendBytes(row.toString().getBytes(UTF_8));
            if (buffer.size() >= batchBytes) {
                flush();
            }
        }
        return NOT_BLOCKED;
    }

    private void flush()
    {
        if (buffer == null) {
            return;
        }
        buffer.appendByte(']');
        byte[] body = buffer.slice().getBytes();
        buffer = null;

        long transaction = load(body);
        if (commitImmediately) {
            committer.commit(session, databaseName, label(queryId, transaction));
            committed.add(label(queryId, transaction));
            transactions.remove(transaction);
            prepared.remove(transaction);
        }
    }

    /**
     * Loads a batch in a transaction of its own and returns that transaction, prepared.
     * <p>
     * When a request gets no answer, the batch is loaded again in a new transaction and, where possible, on another
     * backend. That cannot duplicate rows: the transaction of the failed attempt is never committed, whatever state
     * it reached.
     */
    private long load(byte[] body)
    {
        Set<URI> failedBackends = new HashSet<>();
        for (int attempt = 0; ; attempt++) {
            long transaction = ThreadLocalRandom.current().nextLong(Long.MAX_VALUE);
            // recorded first, so that a transaction left behind by a failed load is aborted as well
            transactions.add(transaction);
            try {
                dialect.streamLoad(httpClient, identity, databaseName, tableName, label(queryId, transaction), headers, body, failedBackends);
                prepared.add(transaction);
                return transaction;
            }
            catch (StreamLoadTransportException e) {
                if (attempt >= httpClient.maxRetries()) {
                    throw e;
                }
                failedBackends.add(e.endpoint());
                if (abortQuietly(transaction)) {
                    transactions.remove(transaction);
                }
                StreamLoadHttpClient.waitBeforeRetry(attempt);
            }
        }
    }

    private boolean abortQuietly(long transaction)
    {
        try {
            dialect.abortStreamLoad(httpClient, identity, databaseName, label(queryId, transaction));
            return true;
        }
        catch (RuntimeException e) {
            // the coordinator aborts what is left when it rolls the query back, and the transaction times out otherwise
            return false;
        }
    }

    @Override
    public CompletableFuture<Collection<Slice>> finish()
    {
        flush();
        // the coordinator reads the rows of the temporary table as soon as all sinks have finished
        committer.awaitVisible(session, databaseName, committed, true);
        closed = true;
        ImmutableList.Builder<Slice> fragments = ImmutableList.builder();
        // a transaction that was given up after a failed request may still exist: one more attempt to abort it
        transactions.removeIf(transaction -> !prepared.contains(transaction) && abortQuietly(transaction));
        for (long transaction : commitImmediately ? ImmutableList.of(pageSinkId) : prepared) {
            Slice fragment = Slices.allocate(Long.BYTES);
            fragment.setLong(0, transaction);
            fragments.add(fragment);
        }
        return completedFuture(fragments.build());
    }

    @Override
    public void abort()
    {
        if (closed) {
            return;
        }
        closed = true;
        buffer = null;
        transactions.forEach(this::abortQuietly);
    }
}
