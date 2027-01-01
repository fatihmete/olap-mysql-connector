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
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.credential.StaticCredentialProvider;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.fatihmete.trino.olap.StreamLoadState.ABORTED;
import static io.fatihmete.trino.olap.StreamLoadState.COMMITTED;
import static io.fatihmete.trino.olap.StreamLoadState.OPEN;
import static io.fatihmete.trino.olap.StreamLoadState.VISIBLE;
import static io.trino.plugin.jdbc.JdbcErrorCode.JDBC_ERROR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What becomes of a commit whose answer is lost or late, without a database.
 */
final class TestStreamLoadCommitter
{
    private static final ConnectorSession SESSION = TestingConnectorSession.SESSION;
    private static final RuntimeException LOST = new StreamLoadTransportException("no answer", URI.create("http://localhost:1"), null);
    private static final RuntimeException REFUSED = new TrinoException(JDBC_ERROR, "running transaction not found");

    @Test
    void testAnsweredCommitIsNotLookedUp()
    {
        FakeDialect dialect = new FakeDialect();
        committer(dialect, 1).commit(SESSION, "db", "a");
        assertThat(dialect.commits).containsExactly("a");
        assertThat(dialect.lookups).isZero();
    }

    @Test
    void testLostAnswerOfCommittedTransaction()
    {
        for (StreamLoadState state : List.of(COMMITTED, VISIBLE)) {
            FakeDialect dialect = new FakeDialect().failCommits(LOST).states(Map.of("a", state));
            // also when there is no retry left
            committer(dialect, 0).commit(SESSION, "db", "a");
            assertThat(dialect.commits).containsExactly("a");
        }
    }

    @Test
    void testLostRequestIsRepeated()
    {
        FakeDialect dialect = new FakeDialect().failCommits(LOST).states(Map.of("a", OPEN));
        committer(dialect, 1).commit(SESSION, "db", "a");
        assertThat(dialect.commits).containsExactly("a", "a");

        FakeDialect gone = new FakeDialect().failCommits(LOST, LOST).states(Map.of("a", OPEN), Map.of("a", OPEN));
        assertThatThrownBy(() -> committer(gone, 1).commit(SESSION, "db", "a")).isSameAs(LOST);
        assertThat(gone.commits).hasSize(2);
    }

    /**
     * The first request is carried out after its state was looked up, so the second one is refused.
     */
    @Test
    void testFirstRequestIsCarriedOutLate()
    {
        FakeDialect dialect = new FakeDialect().failCommits(LOST, REFUSED).states(Map.of("a", OPEN), Map.of("a", COMMITTED));
        committer(dialect, 1).commit(SESSION, "db", "a");
        assertThat(dialect.commits).hasSize(2);
    }

    @Test
    void testRefusedCommitFails()
    {
        for (Map<String, StreamLoadState> states : List.of(Map.of("a", ABORTED), Map.of("a", OPEN), Map.<String, StreamLoadState>of())) {
            FakeDialect dialect = new FakeDialect().failCommits(REFUSED).states(states);
            assertThatThrownBy(() -> committer(dialect, 3).commit(SESSION, "db", "a")).isSameAs(REFUSED);
            assertThat(dialect.commits).hasSize(1);
        }
        FakeDialect aborted = new FakeDialect().failCommits(LOST).states(Map.of("a", ABORTED));
        assertThatThrownBy(() -> committer(aborted, 3).commit(SESSION, "db", "a")).isSameAs(LOST);
        assertThat(aborted.commits).hasSize(1);
    }

    @Test
    void testAbortedTransactionIsFoundBeforeTheFirstCommit()
    {
        FakeDialect dialect = new FakeDialect().states(Map.of("a", OPEN, "b", ABORTED));
        assertThatThrownBy(() -> committer(dialect, 1).checkNotAborted(SESSION, "db", List.of("a", "b")))
                .hasMessageContaining("aborted load b before the query finished; no rows were written");
        committer(new FakeDialect().states(Map.of("a", OPEN)), 1).checkNotAborted(SESSION, "db", List.of("a"));
    }

    @Test
    void testAwaitVisible()
    {
        FakeDialect dialect = new FakeDialect().states(Map.of("a", COMMITTED, "b", VISIBLE), Map.of("a", COMMITTED, "b", VISIBLE), Map.of("a", VISIBLE));
        committer(dialect, 1).awaitVisible(SESSION, "db", List.of("a", "b"), true);
        assertThat(dialect.lookups).isEqualTo(3);

        // one second, the shortest timeout
        FakeDialect stuck = new FakeDialect().states(Map.of("a", COMMITTED));
        committer(stuck, 1).awaitVisible(SESSION, "db", List.of("a"), false);
        assertThatThrownBy(() -> committer(stuck, 1).awaitVisible(SESSION, "db", List.of("a"), true))
                .hasMessageContaining("cannot copy the committed loads from the temporary table, because they were not visible after 1 seconds");
    }

    private static StreamLoadCommitter committer(FakeDialect dialect, int maxRetries)
    {
        OlapStreamLoadConfig config = new OlapStreamLoadConfig()
                .setInsertMode(OlapInsertMode.STREAM_LOAD)
                .setFrontendUrls("http://localhost:1")
                .setTimeout(io.airlift.units.Duration.valueOf("1s"))
                .setMaxRetries(maxRetries);
        ConnectionFactory connections = _ -> (Connection) Proxy.newProxyInstance(
                TestStreamLoadCommitter.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (_, _, _) -> null);
        return new StreamLoadCommitter(dialect, new StreamLoadHttpClient(config, new StaticCredentialProvider(Optional.of("root"), Optional.empty())), connections);
    }

    private static class FakeDialect
            extends DorisDialect
    {
        private final Deque<RuntimeException> failures = new ArrayDeque<>();
        private final Deque<Map<String, StreamLoadState>> states = new ArrayDeque<>();
        private final List<String> commits = new ArrayList<>();
        private int lookups;

        FakeDialect failCommits(RuntimeException... failures)
        {
            this.failures.addAll(List.of(failures));
            return this;
        }

        /**
         * The answers to the look-ups; the last one stays.
         */
        @SafeVarargs
        final FakeDialect states(Map<String, StreamLoadState>... states)
        {
            this.states.addAll(List.of(states));
            return this;
        }

        @Override
        public void commitStreamLoad(StreamLoadHttpClient httpClient, ConnectorIdentity identity, String databaseName, String label)
        {
            commits.add(label);
            RuntimeException failure = failures.poll();
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        public Map<String, StreamLoadState> streamLoadStates(Connection connection, String databaseName, Collection<String> labels)
                throws SQLException
        {
            lookups++;
            return ImmutableMap.copyOf(states.size() > 1 ? states.poll() : states.peek());
        }
    }
}
