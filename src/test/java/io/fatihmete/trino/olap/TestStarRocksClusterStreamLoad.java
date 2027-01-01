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
import com.google.common.collect.ImmutableSet;
import io.airlift.units.Duration;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.QueryFailedException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * Stream Load against a cluster with one frontend and three backends. Only the frontend address is
 * configured, so every load transaction runs on the backend the frontend picks. On StarRocks a transaction has to be
 * loaded, prepared and, when it is not prepared yet, rolled back on that same backend.
 */
@EnabledOnOs(value = OS.LINUX, disabledReason = "The test reaches the containers at their addresses in the container network")
class TestStarRocksClusterStreamLoad
        extends BaseOlapMySqlTest
{
    private static final int BACKENDS = 3;
    private static final ConnectorIdentity IDENTITY = ConnectorIdentity.ofUser("test");

    @Override
    protected TestingOlapServer acquireServer()
    {
        return TestingOlapServer.cluster(dialect(), BACKENDS);
    }

    @Override
    protected void releaseServer()
    {
        server.close();
    }

    @Override
    protected Map<String, String> connectorProperties()
    {
        return ImmutableMap.of(
                "olap.insert-mode", "STREAM_LOAD",
                "olap.stream-load.fe-urls", server.getFrontendHttpUrl(),
                "olap.stream-load.batch-size", "16kB");
    }

    @Test
    void testInsertIsSpreadOverBackends()
    {
        assertThat(server.getBackendHttpUrls()).hasSize(BACKENDS);
        assertUpdate("CREATE TABLE cluster_orders (orderkey bigint, custkey bigint, totalprice decimal(12, 2), comment varchar(79)) WITH (key_type = '" + uniqueKeyType() + "', keys = ARRAY['orderkey'], distributed_by = ARRAY['orderkey'], buckets = 6, replication_num = 3)");
        String queryId = update("INSERT INTO cluster_orders SELECT orderkey, custkey, CAST(totalprice AS decimal(12, 2)), comment FROM tpch.tiny.orders", 15000);

        assertThat(query("SELECT count(*), count(DISTINCT orderkey), sum(totalprice), CAST(max(comment) AS varchar) FROM cluster_orders"))
                .matches("SELECT count(*), count(DISTINCT orderkey), sum(CAST(totalprice AS decimal(12, 2))), CAST(max(comment) AS varchar) FROM tpch.tiny.orders");
        // every backend holds a replica of every bucket
        if (isDoris()) {
            // columns: TabletId, ReplicaId, BackendId, ...
            List<List<Object>> replicas = queryRemote("SHOW TABLETS FROM ${schema}.cluster_orders");
            assertThat(replicas).hasSize(6 * BACKENDS);
            assertThat(replicas.stream().map(row -> row.get(0)).collect(toImmutableSet())).hasSize(6);
            assertThat(replicas.stream().map(row -> row.get(2)).collect(toImmutableSet())).hasSize(BACKENDS);
        }
        else {
            assertThat(queryRemote("SELECT count(DISTINCT BE_ID), count(DISTINCT TABLET_ID) FROM information_schema.be_tablets t JOIN information_schema.tables_config c ON t.TABLE_ID = c.TABLE_ID WHERE c.TABLE_SCHEMA = '${schema}' AND c.TABLE_NAME = 'cluster_orders'"))
                    .containsExactly(List.of((long) BACKENDS, 6L));
        }

        // a committed transaction is visible once it is published to the backends
        assertEventually(new Duration(30, SECONDS), () -> assertThat(runningTransactions(queryId)).isEmpty());
        List<List<Object>> transactions = finishedTransactions(queryId);
        assertThat(transactions).hasSizeGreaterThan(BACKENDS);
        assertThat(transactions).allSatisfy(row -> assertThat(row.get(3)).isEqualTo("VISIBLE"));
        // the transactions were begun on more than one backend
        assertThat(transactions.stream().map(row -> row.get(2)).collect(toImmutableSet())).hasSizeGreaterThan(1);
        assertThat(runningTransactions(queryId)).isEmpty();

        assertUpdate("CREATE TABLE cluster_orders_copy WITH (distributed_by = ARRAY['orderkey'], buckets = 3) AS SELECT * FROM cluster_orders", 15000);
        assertThat(query("SELECT count(*), sum(totalprice) FROM cluster_orders_copy")).matches("SELECT count(*), sum(totalprice) FROM cluster_orders");
        assertUpdate("DROP TABLE cluster_orders_copy");
        assertUpdate("DROP TABLE cluster_orders");
    }

    @Test
    void testFailedInsertWritesNothing()
    {
        assertUpdate("CREATE TABLE cluster_atomic (id bigint, v varchar(2), padding varchar(117)) WITH (distributed_by = ARRAY['id'], buckets = 6)");
        // five two-byte characters fit varchar(2) for Trino and are too long for the remote VARCHAR(8)
        Throwable failure = catchThrowable(() -> getQueryRunner().execute("INSERT INTO cluster_atomic SELECT custkey, IF(custkey = 1500, 'ııııı', 'ok'), comment FROM tpch.tiny.customer"));
        assertThat(failure).isInstanceOf(QueryFailedException.class).hasMessageContaining("Stream Load failed to load into");
        String queryId = ((QueryFailedException) failure).getQueryId().getId();

        assertThat(query("SELECT count(*) FROM cluster_atomic")).matches("VALUES BIGINT '0'");
        assertEventually(new Duration(1, MINUTES), () -> {
            assertThat(runningTransactions(queryId)).isEmpty();
            assertThat(finishedTransactions(queryId))
                    .hasSizeGreaterThan(1)
                    .allSatisfy(row -> assertThat(row.get(3)).isEqualTo("ABORTED"));
        });
        assertThat(query("SELECT count(*) FROM cluster_atomic")).matches("VALUES BIGINT '0'");
        assertUpdate("INSERT INTO cluster_atomic VALUES (1, 'ok', 'after')", 1);
        assertUpdate("DROP TABLE cluster_atomic");
    }

    /**
     * A transaction that is not prepared is only known to the backend that began it. The abort has to reach that
     * backend, whether the backends are found through the frontend or listed in the configuration.
     */
    @Test
    void testAbortOfTransactionThatIsNotPrepared()
    {
        assumeFalse(isDoris(), "A load is a single request on Doris, which leaves the transaction prepared");
        assertUpdate("CREATE TABLE cluster_abort (id bigint) WITH (distributed_by = ARRAY['id'], buckets = 3)");
        StarRocksDialect starRocks = new StarRocksDialect();
        StreamLoadHttpClient throughFrontend = httpClient(false);
        StreamLoadHttpClient withBackendAddresses = httpClient(true);
        int transaction = 0;
        for (StreamLoadHttpClient client : List.of(throughFrontend, withBackendAddresses)) {
            for (String backend : server.getBackendHttpUrls()) {
                String label = "trino_abort_test_" + schema + "_" + transaction++;
                StreamLoadHttpClient.Response begin = throughFrontend.backend(
                        IDENTITY,
                        Optional.of(URI.create(backend)),
                        "POST",
                        "/api/transaction/begin",
                        ImmutableMap.of("label", label, "db", schema, "table", "cluster_abort"),
                        Optional.empty());
                assertThat(begin.text("Status")).isEqualTo("OK");
                assertThat(labels("running")).contains(label);

                starRocks.abortStreamLoad(client, IDENTITY, schema, label);
                assertThat(labels("running")).doesNotContain(label);
            }
        }
        assertUpdate("DROP TABLE cluster_abort");
    }

    /**
     * A prepared transaction can be committed and aborted whichever backend loaded it and whichever node is asked,
     * with the backends found through the frontend and with the backends listed in the configuration.
     */
    @Test
    void testCommitAndAbortOfPreparedTransactions()
    {
        assertUpdate("CREATE TABLE cluster_prepared (id bigint) WITH (distributed_by = ARRAY['id'], buckets = 3)");
        OlapDialect olapDialect = isDoris() ? new DorisDialect() : new StarRocksDialect();
        StreamLoadRowEncoder encoder = new StreamLoadRowEncoder(List.of("id"), List.of(BIGINT), olapDialect.streamLoadJsonAsText(), Optional.empty(), 0);
        List<StreamLoadHttpClient> clients = List.of(httpClient(false), httpClient(true));
        long expectedRows = 0;
        for (int transaction = 0; transaction < 12; transaction++) {
            String label = "trino_prepared_test_" + schema + "_" + transaction;
            StreamLoadHttpClient loader = clients.get(transaction % 2);
            StreamLoadHttpClient finisher = clients.get((transaction / 2) % 2);
            boolean commit = transaction % 3 != 0;

            olapDialect.streamLoad(loader, IDENTITY, schema, "cluster_prepared", label, encoder.headers(), "[{\"c0\":%s}]".formatted(transaction).getBytes(UTF_8), ImmutableSet.of());
            assertThat(query("SELECT count(*) FROM cluster_prepared")).matches("VALUES BIGINT '" + expectedRows + "'");
            if (commit) {
                olapDialect.commitStreamLoad(finisher, IDENTITY, schema, label);
                expectedRows++;
            }
            else {
                olapDialect.abortStreamLoad(finisher, IDENTITY, schema, label);
            }
            long rows = expectedRows;
            // a committed transaction becomes visible when it is published to the backends
            assertEventually(new Duration(30, SECONDS), () -> assertThat(query("SELECT count(*) FROM cluster_prepared")).matches("VALUES BIGINT '" + rows + "'"));
        }
        assertThat(query("SELECT id FROM cluster_prepared")).matches("VALUES BIGINT '1', 2, 4, 5, 7, 8, 10, 11");
        try (var connection = server.createConnection()) {
            assertThat(olapDialect.openStreamLoadLabels(connection, schema, "trino_prepared_test_" + schema + "_")).isEmpty();
        }
        catch (java.sql.SQLException e) {
            throw new RuntimeException(e);
        }
        assertUpdate("DROP TABLE cluster_prepared");
    }

    private StreamLoadHttpClient httpClient(boolean withBackendAddresses)
    {
        OlapStreamLoadConfig config = new OlapStreamLoadConfig()
                .setInsertMode(OlapInsertMode.STREAM_LOAD)
                .setFrontendUrls(server.getFrontendHttpUrl());
        if (withBackendAddresses) {
            config.setBackendUrls(String.join(",", server.getBackendHttpUrls()));
        }
        return new StreamLoadHttpClient(config, new io.trino.plugin.jdbc.credential.CredentialProvider()
        {
            @Override
            public Optional<String> getConnectionUser(Optional<ConnectorIdentity> jdbcIdentity)
            {
                return Optional.of(server.getUsername());
            }

            @Override
            public Optional<String> getConnectionPassword(Optional<ConnectorIdentity> jdbcIdentity)
            {
                return Optional.empty();
            }
        });
    }

    private String update(String sql, long expectedCount)
    {
        var result = getDistributedQueryRunner().executeWithPlan(getSession(), sql);
        assertThat(result.result().getUpdateCount()).hasValue(expectedCount);
        return result.queryId().getId();
    }

    private List<List<Object>> finishedTransactions(String queryId)
    {
        return transactions("finished", queryId);
    }

    private List<List<Object>> runningTransactions(String queryId)
    {
        return transactions("running", queryId);
    }

    private List<List<Object>> transactions(String state, String queryId)
    {
        String labelPrefix = "trino_" + queryId + "_";
        if (isDoris()) {
            // Doris lists the transactions of every state together
            Set<String> runningStates = Set.of("PREPARE", "PRECOMMITTED", "COMMITTED");
            return queryRemote("SHOW TRANSACTION FROM ${schema} WHERE LABEL LIKE '" + labelPrefix + "%'").stream()
                    .filter(row -> runningStates.contains(String.valueOf(row.get(3))) == state.equals("running"))
                    .toList();
        }
        return queryRemote("SHOW PROC '/transactions/${schema}/" + state + "'").stream()
                .filter(row -> String.valueOf(row.get(1)).startsWith(labelPrefix))
                .toList();
    }

    private Set<String> labels(String state)
    {
        return queryRemote("SHOW PROC '/transactions/${schema}/" + state + "'").stream()
                .map(row -> String.valueOf(row.get(1)))
                .collect(toImmutableSet());
    }
}
