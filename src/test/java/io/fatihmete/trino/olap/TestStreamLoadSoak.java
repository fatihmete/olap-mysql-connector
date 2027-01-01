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
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Many Stream Load statements at the same time into one table of a cluster with three backends, for minutes. Some of
 * them fail on purpose. Every statement that succeeded has to be there completely and once, and nothing of the others.
 * The statements run as an ordinary user, who only has privileges on the database.
 * Takes long, so it only runs when asked to:
 * <pre>
 * ./mvnw test -Dtest=TestStreamLoadSoak -Dolap.soak=true -Dolap.soak.seconds=600 -Dair.check.skip-all=true
 * </pre>
 */
@EnabledIfSystemProperty(named = "olap.soak", matches = "true")
class TestStreamLoadSoak
        extends BaseOlapMySqlTest
{
    private static final int WRITERS = 8;
    private static final String USER = "sl_soak_user";
    private static final String PASSWORD = "soak-secret";
    private static final String USER_CATALOG = "ordinary_user";

    @Override
    protected TestingOlapServer acquireServer()
    {
        return TestingOlapServer.cluster(dialect(), 3);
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
                "olap.stream-load.batch-size", "1MB");
    }

    @Test
    void testConcurrentLoads()
            throws Exception
    {
        // 44 is a number of bytes here, and of characters for Trino
        onRemote("CREATE TABLE ${schema}.soak (load_id BIGINT, orderkey BIGINT, linenumber INT, price DECIMAL(12, 2), note VARCHAR(44)) DUPLICATE KEY (load_id) DISTRIBUTED BY HASH (orderkey) BUCKETS 6 PROPERTIES ('replication_num' = '1')");
        onRemote("CREATE USER " + USER + " IDENTIFIED BY '" + PASSWORD + "'");
        onRemote("GRANT ALL ON ALL TABLES IN DATABASE ${schema} TO USER " + USER);
        onRemote("GRANT ALL ON DATABASE ${schema} TO USER " + USER);
        getQueryRunner().createCatalog(USER_CATALOG, "olap_mysql", ImmutableMap.<String, String>builder()
                .putAll(connectorProperties())
                .put("olap.dialect", dialect().name())
                .put("connection-url", server.getJdbcUrl())
                .put("connection-user", USER)
                .put("connection-password", PASSWORD)
                .buildOrThrow());
        String target = USER_CATALOG + "." + schema + ".soak";
        long deadline = System.nanoTime() + NANOSECONDS.convert(Long.getLong("olap.soak.seconds", 150), SECONDS);
        AtomicLong ids = new AtomicLong();
        AtomicLong failedInTrino = new AtomicLong();
        AtomicLong failedInStarRocks = new AtomicLong();
        Set<Long> succeeded = ConcurrentHashMap.newKeySet();
        Queue<String> surprises = new ConcurrentLinkedQueue<>();
        ExecutorService executor = Executors.newFixedThreadPool(WRITERS);
        try {
            List<Future<?>> writers = new ArrayList<>();
            for (int writer = 0; writer < WRITERS; writer++) {
                writers.add(executor.submit(() -> {
                    while (System.nanoTime() < deadline) {
                        long id = ids.incrementAndGet();
                        // one of five is refused by StarRocks for its last row, one of five fails in Trino
                        String price = id % 5 == 1 ? "IF(orderkey = 60000, 1 / (orderkey - 60000), extendedprice)" : "extendedprice";
                        String note = id % 5 == 2 ? "IF(orderkey = 60000, CAST(rpad('', 44, 'ü') AS varchar(44)), comment)" : "comment";
                        boolean fails = id % 5 == 1 || id % 5 == 2;
                        try {
                            getQueryRunner().execute("INSERT INTO %s SELECT %s, orderkey, linenumber, CAST(%s AS decimal(12, 2)), %s FROM tpch.tiny.lineitem".formatted(target, id, price, note));
                            succeeded.add(id);
                            if (fails) {
                                surprises.add("load %s should have failed".formatted(id));
                            }
                        }
                        catch (RuntimeException e) {
                            if (id % 5 == 1 && e.getMessage().contains("Division by zero")) {
                                failedInTrino.incrementAndGet();
                            }
                            else if (id % 5 == 2 && e.getMessage().contains("Stream Load failed to load into")) {
                                failedInStarRocks.incrementAndGet();
                            }
                            else {
                                surprises.add("load %s failed: %s".formatted(id, e.getMessage()));
                            }
                        }
                    }
                }));
            }
            for (Future<?> writer : writers) {
                writer.get();
            }
        }
        finally {
            executor.shutdownNow();
        }
        Logger.get(TestStreamLoadSoak.class).info("SOAK %s loads succeeded, %s failed in Trino and %s in StarRocks on purpose, %s surprises".formatted(succeeded.size(), failedInTrino.get(), failedInStarRocks.get(), surprises.size()));
        assertThat(surprises).isEmpty();
        assertThat(succeeded).isNotEmpty();
        assertThat(failedInTrino.get()).isPositive();
        assertThat(failedInStarRocks.get()).isPositive();

        // a committed transaction becomes visible a moment later
        assertEventually(new Duration(3, MINUTES), () -> assertThat(queryRemote("SHOW PROC '/transactions/${schema}/running'")).isEmpty());
        // no load of a failed statement, and each of the others with all of its rows
        assertThat(computeActual("SELECT load_id FROM soak GROUP BY load_id").getOnlyColumnAsSet()).isEqualTo(succeeded);
        assertThat(query("SELECT DISTINCT c, d, s, x FROM (SELECT load_id, count(*) c, count(DISTINCT orderkey * 10 + linenumber) d, sum(price) s, checksum(CAST(note AS varchar)) x FROM soak GROUP BY load_id)"))
                .matches("SELECT count(*), count(*), sum(CAST(extendedprice AS decimal(12, 2))), checksum(CAST(comment AS varchar)) FROM tpch.tiny.lineitem");
        assertUpdate("DROP TABLE soak");
    }
}
