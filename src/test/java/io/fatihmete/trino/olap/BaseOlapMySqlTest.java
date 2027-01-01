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

import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.AfterAll;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.fatihmete.trino.olap.ResultNormalizer.normalizeRows;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;

public abstract class BaseOlapMySqlTest
        extends AbstractTestQueryFramework
{
    protected TestingOlapServer server;
    protected String schema;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        server = acquireServer();
        schema = "test_" + randomNameSuffix();
        server.execute("CREATE DATABASE " + schema);
        setUpTables();
        OlapMySqlQueryRunner.Builder builder = OlapMySqlQueryRunner.builder(server, schema)
                .addConnectorProperties(connectorProperties());
        if (withStockCatalog()) {
            builder.withStockCatalog();
        }
        return builder.build();
    }

    /**
     * The remote database the test class runs against. Test classes target StarRocks; a subclass per test class runs the same tests against Doris.
     */
    protected OlapDialectType dialect()
    {
        return OlapDialectType.STARROCKS;
    }

    protected boolean isDoris()
    {
        return dialect() == OlapDialectType.DORIS;
    }

    /**
     * The table model whose key identifies a row and can be updated in place.
     */
    protected String uniqueKeyType()
    {
        return isDoris() ? "UNIQUE" : "PRIMARY";
    }

    protected Map<String, String> connectorProperties()
    {
        return Map.of();
    }

    /**
     * The server to test against: by default the one shared by all test classes of the dialect.
     */
    protected TestingOlapServer acquireServer()
    {
        return TestingOlapServer.acquireShared(dialect());
    }

    protected void releaseServer()
    {
        TestingOlapServer.releaseShared(dialect());
    }

    protected Map<String, String> streamLoadProperties()
    {
        return Map.of(
                "olap.insert-mode", "STREAM_LOAD",
                "olap.stream-load.fe-urls", server.getFrontendHttpUrl(),
                "olap.stream-load.be-urls", server.getBackendHttpUrl());
    }

    protected boolean withStockCatalog()
    {
        return false;
    }

    protected void setUpTables() {}

    @AfterAll
    public void dropSchema()
    {
        if (server == null) {
            return;
        }
        try {
            if (schema != null) {
                server.execute("DROP DATABASE IF EXISTS " + schema + " FORCE");
            }
        }
        finally {
            releaseServer();
            server = null;
        }
    }

    /**
     * Runs a statement directly in the remote database, with {@code ${schema}} replaced by the test schema.
     */
    protected void onRemote(String sql)
    {
        server.execute(remoteSql(sql));
    }

    protected List<List<Object>> queryRemote(String sql)
    {
        return server.query(remoteSql(sql));
    }

    /**
     * The load transactions of the test schema whose labels start with the given prefix: their states by label.
     */
    protected Map<String, String> loadTransactions(String labelPrefix)
    {
        List<String> statements = isDoris()
                ? List.of("SHOW TRANSACTION FROM ${schema} WHERE LABEL LIKE '" + labelPrefix + "%'")
                : List.of("SHOW PROC '/transactions/${schema}/running'", "SHOW PROC '/transactions/${schema}/finished'");
        Map<String, String> transactions = new HashMap<>();
        for (String statement : statements) {
            queryRemote(statement).stream()
                    .filter(row -> String.valueOf(row.get(1)).startsWith(labelPrefix))
                    .forEach(row -> transactions.put(String.valueOf(row.get(1)), String.valueOf(row.get(3))));
        }
        return transactions;
    }

    /**
     * The labels among them that are neither visible nor aborted.
     */
    protected List<String> openLoadTransactions(String labelPrefix)
    {
        return loadTransactions(labelPrefix).entrySet().stream()
                .filter(entry -> !entry.getValue().equals("VISIBLE") && !entry.getValue().equals("ABORTED"))
                .map(Map.Entry::getKey)
                .toList();
    }

    /**
     * Remote statements in the tests are written for StarRocks; the few constructs Doris spells differently are translated here.
     */
    private String remoteSql(String sql)
    {
        sql = sql.replace("${schema}", schema);
        if (isDoris()) {
            sql = sql
                    // DATETIME without a precision has none in Doris and microseconds in StarRocks
                    .replaceAll("\\bDATETIME\\b(?!\\()", "DATETIME(6)")
                    .replace("parse_json(", "json_parse(")
                    .replace("STRUCT<a INT, b STRING>", "STRUCT<a:INT, b:STRING>")
                    .replace("row(1, 'x')", "named_struct('a', 1, 'b', 'x')")
                    .replace("map{", "{");
        }
        return sql;
    }

    /**
     * Asserts that a query through the connector returns what the given query returns when run directly in the remote database.
     */
    protected void assertSameAsRemote(String trinoSql, String remoteSql, boolean ordered)
    {
        MaterializedResult trinoResult = computeActual(trinoSql);
        List<List<Object>> trinoRows = trinoResult.getMaterializedRows().stream()
                .map(MaterializedRow::getFields)
                .collect(toImmutableList());
        assertThat(normalizeRows(trinoRows, ordered))
                .describedAs("Trino: %s\nRemote: %s", trinoSql, remoteSql)
                .isEqualTo(normalizeRows(queryRemote(remoteSql), ordered));
    }

    protected String showCreateRemoteTable(String table)
    {
        return (String) queryRemote("SHOW CREATE TABLE ${schema}." + table).getFirst().get(1);
    }
}
