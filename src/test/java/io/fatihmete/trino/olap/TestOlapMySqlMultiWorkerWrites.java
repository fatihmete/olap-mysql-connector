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
import io.trino.Session;
import io.trino.execution.QueryInfo;
import io.trino.spi.QueryId;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Writes from several Trino nodes at once. The query runner of the tests has a coordinator and two workers;
 * here the writers are spread over all of them, and every test checks that more than one node did write.
 */
class TestOlapMySqlMultiWorkerWrites
        extends BaseOlapMySqlTest
{
    private static final String STREAM_LOAD_CATALOG = "olap_stream_load";
    private static final String LINEITEM_CHECK = "SELECT count(*), count(DISTINCT orderkey), sum(quantity), sum(extendedprice), min(shipdate), CAST(max(comment) AS varchar) FROM ";

    @BeforeAll
    void createStreamLoadCatalog()
    {
        getQueryRunner().createCatalog(STREAM_LOAD_CATALOG, "olap_mysql", ImmutableMap.<String, String>builder()
                .put("olap.dialect", dialect().name())
                .put("connection-url", server.getJdbcUrl())
                .put("connection-user", server.getUsername())
                .putAll(streamLoadProperties())
                // several load transactions for every writer
                .put("olap.stream-load.batch-size", "256kB")
                .buildOrThrow());
    }

    @Test
    void testJdbcInsert()
    {
        assertUpdate("CREATE TABLE mw_jdbc AS SELECT * FROM tpch.tiny.lineitem WITH NO DATA", 0);
        assertWrittenByManyNodes(getSession(), "INSERT INTO mw_jdbc SELECT * FROM tpch.tiny.lineitem", 60175);
        assertThat(query(LINEITEM_CHECK + "mw_jdbc")).matches(LINEITEM_CHECK + "tpch.tiny.lineitem");
        assertUpdate("DROP TABLE mw_jdbc");
    }

    @Test
    void testStreamLoadInsertAndCreateTableAs()
    {
        assertUpdate("CREATE TABLE mw_stream AS SELECT * FROM tpch.tiny.lineitem WITH NO DATA", 0);
        assertWrittenByManyNodes(streamLoad(), "INSERT INTO mw_stream SELECT * FROM tpch.tiny.lineitem", 60175);
        assertThat(query(LINEITEM_CHECK + "mw_stream")).matches(LINEITEM_CHECK + "tpch.tiny.lineitem");

        assertWrittenByManyNodes(streamLoad(), "CREATE TABLE mw_stream_ctas AS SELECT * FROM tpch.tiny.lineitem", 60175);
        assertThat(query(LINEITEM_CHECK + "mw_stream_ctas")).matches(LINEITEM_CHECK + "tpch.tiny.lineitem");
        assertUpdate("DROP TABLE mw_stream");
        assertUpdate("DROP TABLE mw_stream_ctas");
    }

    /**
     * Through a temporary table, where every writer commits its own loads and the coordinator copies the rows.
     */
    @Test
    void testStreamLoadTransactionalInsert()
    {
        assertUpdate("CREATE TABLE mw_transactional AS SELECT * FROM tpch.tiny.lineitem WITH NO DATA", 0);
        Session session = Session.builder(streamLoad())
                .setCatalogSessionProperty(STREAM_LOAD_CATALOG, "non_transactional_insert", "false")
                .build();
        assertWrittenByManyNodes(session, "INSERT INTO mw_transactional SELECT * FROM tpch.tiny.lineitem", 60175);
        assertThat(query(LINEITEM_CHECK + "mw_transactional")).matches(LINEITEM_CHECK + "tpch.tiny.lineitem");
        assertUpdate("DROP TABLE mw_transactional");
    }

    /**
     * One row out of 60175 is rejected on one writer. Nothing may stay of what the other writers loaded.
     */
    @Test
    void testFailedStreamLoadInsertLeavesNothing()
    {
        assertUpdate("CREATE TABLE mw_failed (orderkey bigint, linenumber integer, comment varchar(44), flag varchar(4))");
        assertUpdate(streamLoad(), "INSERT INTO mw_failed SELECT orderkey, linenumber, comment, 'a' FROM tpch.tiny.lineitem", 60175);
        assertThat(query(
                streamLoad(),
                "INSERT INTO mw_failed SELECT orderkey, linenumber, comment, IF(orderkey = 7 AND linenumber = 1, 'üüüüüüüüü', 'b') FROM tpch.tiny.lineitem"))
                .failure().hasMessageContaining("Stream Load failed to load into");
        assertThat(query("SELECT CAST(flag AS varchar), count(*) FROM mw_failed GROUP BY flag")).matches("VALUES (VARCHAR 'a', BIGINT '60175')");
        assertUpdate("DROP TABLE mw_failed");
    }

    /**
     * Several statements at once, each of them written by several nodes, into the same table.
     */
    @Test
    void testConcurrentStreamLoadInserts()
            throws Exception
    {
        assertUpdate("CREATE TABLE mw_concurrent (statement integer, orderkey bigint, linenumber integer, quantity double)");
        ExecutorService executor = newFixedThreadPool(4);
        try {
            List<Future<?>> inserts = List.of(0, 1, 2, 3).stream()
                    .<Future<?>>map(statement -> executor.submit(() -> assertUpdate(
                            streamLoad(),
                            "INSERT INTO mw_concurrent SELECT %s, orderkey, linenumber, quantity FROM tpch.tiny.lineitem".formatted(statement),
                            60175)))
                    .toList();
            for (Future<?> insert : inserts) {
                insert.get();
            }
        }
        finally {
            executor.shutdownNow();
        }
        assertThat(query("SELECT statement, count(*), sum(quantity) FROM mw_concurrent GROUP BY statement"))
                .matches("SELECT s, BIGINT '60175', (SELECT sum(quantity) FROM tpch.tiny.lineitem) FROM (VALUES 0, 1, 2, 3) t(s)");
        assertUpdate("DROP TABLE mw_concurrent");
    }

    private Session streamLoad()
    {
        return Session.builder(writersOnAllNodes())
                .setCatalog(STREAM_LOAD_CATALOG)
                .build();
    }

    @Override
    protected Session getSession()
    {
        return writersOnAllNodes();
    }

    private Session writersOnAllNodes()
    {
        // without these Trino starts with one writer and adds more only as the data grows
        return Session.builder(super.getSession())
                .setSystemProperty("scale_writers", "false")
                .setSystemProperty("redistribute_writes", "true")
                .setSystemProperty("task_min_writer_count", "2")
                .setSystemProperty("task_max_writer_count", "2")
                .build();
    }

    private void assertWrittenByManyNodes(Session session, String sql, long rows)
    {
        DistributedQueryRunner queryRunner = getDistributedQueryRunner();
        MaterializedResultWithPlan result = queryRunner.executeWithPlan(session, sql);
        assertThat(result.result().getUpdateCount()).hasValue(rows);
        assertThat(writerNodes(result.queryId())).describedAs("nodes that wrote for: " + sql).hasSizeGreaterThan(1);
    }

    private Set<String> writerNodes(QueryId queryId)
    {
        QueryInfo queryInfo = getDistributedQueryRunner().getCoordinator().getQueryManager().getFullQueryInfo(queryId);
        return queryInfo.getStages().orElseThrow().getStages().stream()
                .filter(stage -> stage.plan() != null && searchFrom(stage.plan().getRoot()).where(TableWriterNode.class::isInstance).matches())
                .flatMap(stage -> stage.tasks().stream())
                .filter(task -> task.stats().processedInputPositions() > 0)
                .map(task -> task.taskStatus().nodeId())
                .collect(toImmutableSet());
    }
}
