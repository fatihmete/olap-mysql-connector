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
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestDorisStreamLoad
        extends TestOlapMySqlStreamLoad
{
    @Override
    protected OlapDialectType dialect()
    {
        return OlapDialectType.DORIS;
    }

    /**
     * The test server has no separate storage, where only an exact label is accepted. This checks that Doris answers
     * the look-up by exact label as the connector expects, also for a label it does not know.
     */
    @Test
    void testLoadStatesByExactLabel()
            throws SQLException
    {
        assertUpdate("CREATE TABLE sl_labels (id bigint) WITH (distributed_by = ARRAY['id'])");
        String queryId = getDistributedQueryRunner().executeWithPlan(getSession(), "INSERT INTO sl_labels VALUES 1, 2, 3").queryId().getId();
        Set<String> labels = loadTransactions(StreamLoadPageSink.labelPrefix(queryId)).keySet();
        assertThat(labels).isNotEmpty();

        DorisDialect dialect = new DorisDialect();
        String unknown = StreamLoadPageSink.labelPrefix(queryId) + "unknown";
        try (Connection connection = server.createConnection()) {
            assertThat(dialect.streamLoadStates(connection, schema, ImmutableList.<String>builder().add(unknown).addAll(labels).build()))
                    .containsOnlyKeys(labels)
                    .allSatisfy((_, state) -> assertThat(state).isEqualTo(StreamLoadState.VISIBLE));
            // a missing database is not mistaken for a transaction that Doris has forgotten
            assertThatThrownBy(() -> dialect.streamLoadStates(connection, schema + "_missing", List.of(unknown)))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("Unknown database");
        }
        assertUpdate("DROP TABLE sl_labels");
    }
}
