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
import io.fatihmete.trino.olap.OlapTableProperties.KeyType;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.security.ConnectorIdentity;

import java.net.URI;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.fatihmete.trino.olap.OlapTableProperties.BUCKETS_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.DISTRIBUTED_BY_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.KEYS_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.KEY_TYPE_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.PARTITIONED_BY_PROPERTY;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.stream.Collectors.joining;

public class DorisDialect
        extends BaseOlapDialect
{
    // VARCHAR length is counted in bytes and a UTF-8 character takes up to 4 bytes
    private static final int MAX_VARCHAR_BYTES = 65_533;
    private static final int MAX_BYTES_PER_CHARACTER = 4;
    private static final int MAX_DATETIME_PRECISION = 6;

    private static final Set<String> SYSTEM_SCHEMAS = ImmutableSet.of("information_schema", "mysql", "__internal_schema");

    // Clauses of SHOW CREATE TABLE, each of which starts a line
    private static final Pattern KEY_CLAUSE = Pattern.compile("(?m)^(DUPLICATE|UNIQUE|AGGREGATE) KEY\\((.*)\\)\\s*$");
    private static final Pattern PARTITION_CLAUSE = Pattern.compile("(?m)^(?:AUTO )?PARTITION BY (?:RANGE|LIST)\\s*\\((.*)\\)\\s*$");
    private static final Pattern DISTRIBUTION_CLAUSE = Pattern.compile("(?m)^DISTRIBUTED BY HASH\\((.*)\\) BUCKETS (\\d+|AUTO)\\s*$");

    @Override
    public Set<String> systemSchemas()
    {
        return SYSTEM_SCHEMAS;
    }

    @Override
    public Map<String, String> sessionVariables()
    {
        return ImmutableMap.of(
                // With this optimization on, Doris 4.1 returns wrong aggregates for GROUP BY queries with a LIMIT
                // (some groups are returned before all of their rows are counted); the connector generates such queries
                "push_topn_to_agg", "false",
                // Without it a sum that needs more than 38 digits wraps around silently, also when its argument is
                // cast to a wider decimal
                "enable_decimal256", "true");
    }

    @Override
    public String varcharDataType(OptionalInt characterLength)
    {
        if (characterLength.isEmpty()) {
            return "string";
        }
        long bytes = (long) characterLength.orElseThrow() * MAX_BYTES_PER_CHARACTER;
        // a longer value needs STRING, which cannot be a key column
        return bytes <= MAX_VARCHAR_BYTES ? "varchar(" + bytes + ")" : "string";
    }

    @Override
    public String varbinaryDataType()
    {
        throw new TrinoException(NOT_SUPPORTED, "Unsupported column type: varbinary. Doris tables cannot have VARBINARY columns");
    }

    @Override
    public String timestampDataType(int precision)
    {
        int remotePrecision = Math.min(precision, MAX_DATETIME_PRECISION);
        return remotePrecision == 0 ? "datetime" : "datetime(" + remotePrecision + ")";
    }

    @Override
    public Optional<String> wideDecimalSumArgument(String argument, int scale)
    {
        // relies on the session variable enable_decimal256
        return Optional.of("CAST(" + argument + " AS DECIMAL(76, " + scale + "))");
    }

    @Override
    public int maxDecimalPrecisionWithSafeSum()
    {
        // sum over DECIMAL32/DECIMAL64 is computed as DECIMAL128
        return 18;
    }

    @Override
    public String sampleStatistic(String functionName, String argument)
    {
        // over a single value the functions return 0
        return "CASE WHEN count(" + argument + ") > 1 THEN " + functionName + "(" + argument + ") END";
    }

    @Override
    public boolean supportsDeleteWithExpressions(KeyType keyType)
    {
        return keyType == KeyType.UNIQUE;
    }

    @Override
    protected void validateKeyType(KeyType keyType)
    {
        if (keyType == KeyType.PRIMARY) {
            throw invalid("Doris has no PRIMARY KEY tables; use '%s' = '%s', which is merge-on-write by default", KEY_TYPE_PROPERTY, KeyType.UNIQUE);
        }
    }

    @Override
    protected boolean requiresDistribution(KeyType keyType)
    {
        // other tables are distributed randomly when no distribution is given
        return keyType == KeyType.UNIQUE;
    }

    @Override
    protected String partitionClause(List<String> partitionedBy, List<String> columnNames, Function<String, String> identifierQuote)
    {
        if (partitionedBy.stream().allMatch(element -> columnNames.contains(element.toLowerCase(ENGLISH)))) {
            return "AUTO PARTITION BY LIST (" + partitionedBy.stream()
                    .map(element -> identifierQuote.apply(element.toLowerCase(ENGLISH)))
                    .collect(joining(", ")) + ") ()";
        }
        if (partitionedBy.size() == 1) {
            // anything that is not a column name is a partition expression and is passed through as written
            return "AUTO PARTITION BY RANGE (" + partitionedBy.getFirst() + ") ()";
        }
        throw invalid("Property '%s' must be either a list of columns or a single expression such as date_trunc(created, 'day')", PARTITIONED_BY_PROPERTY);
    }

    @Override
    public String setTableCommentSql(String quotedTableName, String comment)
    {
        return format("ALTER TABLE %s MODIFY COMMENT %s", quotedTableName, stringLiteral(comment));
    }

    @Override
    public Map<String, Object> getTableProperties(Connection connection, String schemaName, String tableName)
            throws SQLException
    {
        // Doris has no table that describes the table model; SHOW CREATE TABLE is the only source
        String sql = format("SHOW CREATE TABLE `%s`.`%s`", schemaName.replace("`", "``"), tableName.replace("`", "``"));
        String ddl;
        try (Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery(sql)) {
            if (!resultSet.next() || resultSet.getMetaData().getColumnCount() != 2) {
                // a view has more columns
                return ImmutableMap.of();
            }
            ddl = resultSet.getString(2);
        }
        return parseTableProperties(ddl);
    }

    static Map<String, Object> parseTableProperties(String ddl)
    {
        if (ddl == null) {
            return ImmutableMap.of();
        }
        Matcher key = KEY_CLAUSE.matcher(ddl);
        if (!key.find()) {
            // not a native table
            return ImmutableMap.of();
        }
        ImmutableMap.Builder<String, Object> properties = ImmutableMap.builder();
        properties.put(KEY_TYPE_PROPERTY, KeyType.valueOf(key.group(1)));
        properties.put(KEYS_PROPERTY, identifiers(key.group(2)));
        Matcher partition = PARTITION_CLAUSE.matcher(ddl);
        if (partition.find()) {
            List<String> partitionedBy = identifiers(partition.group(1));
            if (!partitionedBy.isEmpty()) {
                properties.put(PARTITIONED_BY_PROPERTY, partitionedBy);
            }
        }
        Matcher distribution = DISTRIBUTION_CLAUSE.matcher(ddl);
        if (distribution.find()) {
            properties.put(DISTRIBUTED_BY_PROPERTY, identifiers(distribution.group(1)));
            if (!distribution.group(2).equals("AUTO")) {
                properties.put(BUCKETS_PROPERTY, Integer.parseInt(distribution.group(2)));
            }
        }
        return properties.buildOrThrow();
    }

    @Override
    public boolean supportsNonFiniteNumbersInSql()
    {
        return true;
    }

    @Override
    public boolean comparesNanLikeTrino()
    {
        return false;
    }

    @Override
    public boolean ordersNanLikeTrino(SortOrder sortOrder)
    {
        // always the largest number
        return !sortOrder.isNullsFirst();
    }

    /**
     * A wildcard {@code _} right after an escaped backslash does not match as it should in Doris 4.1: 'a\\bc' LIKE 'a\\\\_c'
     * is false. Such a pattern is left to Trino.
     */
    @Override
    public Optional<String> likePattern(String pattern, Optional<Integer> escape)
    {
        return super.likePattern(pattern, escape).filter(remote -> !hasWildcardAfterBackslash(remote));
    }

    private static boolean hasWildcardAfterBackslash(String remotePattern)
    {
        for (int i = 0; i < remotePattern.length(); i++) {
            if (remotePattern.charAt(i) == '\\') {
                // the escaped character
                i++;
                if (remotePattern.startsWith("\\_", i)) {
                    return true;
                }
            }
        }
        return false;
    }

    @Override
    public int resultSetDecimalPrecisionExcess()
    {
        return 0;
    }

    @Override
    public boolean widensDecimalsBeyondTrino()
    {
        // with enable_decimal256
        return true;
    }

    @Override
    public boolean streamLoadJsonAsText()
    {
        // in strict mode a JSON column only takes a string, which is parsed as JSON text
        return true;
    }

    @Override
    public void checkStreamLoadColumnName(String columnName)
    {
        // Doris does not find such a column and stores NULL in it without an error
        if (columnName.contains(".")) {
            throw new TrinoException(NOT_SUPPORTED, "Stream Load cannot write column '%s' on Doris, because its name contains a dot; set olap.insert-mode to JDBC for this table".formatted(columnName));
        }
    }

    @Override
    public void streamLoad(StreamLoadHttpClient httpClient, ConnectorIdentity identity, String databaseName, String tableName, String label, Map<String, String> headers, byte[] body, Set<URI> avoidBackends)
    {
        Map<String, String> loadHeaders = ImmutableMap.<String, String>builder()
                .putAll(headers)
                .put("label", label)
                .put("two_phase_commit", "true")
                .put("timeout", Long.toString(httpClient.timeoutSeconds()))
                .buildOrThrow();
        String path = "/api/%s/%s/_stream_load".formatted(StreamLoadHttpClient.encodePathSegment(databaseName), StreamLoadHttpClient.encodePathSegment(tableName));
        StreamLoadHttpClient.Response response = httpClient.backend(identity, Optional.empty(), "PUT", path, loadHeaders, Optional.of(body), true, avoidBackends);
        checkStreamLoadResponse(httpClient, identity, response, "Status", "Success", "load into %s.%s".formatted(databaseName, tableName));
    }

    @Override
    public void commitStreamLoad(StreamLoadHttpClient httpClient, ConnectorIdentity identity, String databaseName, String label)
    {
        finishStreamLoad(httpClient, identity, databaseName, label, "commit");
    }

    @Override
    public void abortStreamLoad(StreamLoadHttpClient httpClient, ConnectorIdentity identity, String databaseName, String label)
    {
        finishStreamLoad(httpClient, identity, databaseName, label, "abort");
    }

    /**
     * Any backend takes the request, whichever one loaded the data. Unlike the identifier of a transaction, its label
     * is known to the coordinator.
     */
    private static void finishStreamLoad(StreamLoadHttpClient httpClient, ConnectorIdentity identity, String databaseName, String label, String operation)
    {
        String path = "/api/%s/_stream_load_2pc".formatted(StreamLoadHttpClient.encodePathSegment(databaseName));
        StreamLoadHttpClient.Response response = httpClient.backend(identity, Optional.empty(), "PUT", path, ImmutableMap.of("label", label, "txn_operation", operation), Optional.empty());
        checkStreamLoadResponse(httpClient, identity, response, "status", "Success", operation + " load " + label);
    }

    @Override
    public List<String> openStreamLoadLabels(Connection connection, String databaseName, String labelPrefix)
            throws SQLException
    {
        // A Doris with separate storage refuses LIKE here ("Not supported in cloud mode"). The transactions a failed
        // query left behind then stay invisible until they expire.
        // In a LIKE pattern an underscore of the prefix matches any character, so the result is filtered again
        Map<String, StreamLoadState> states = new HashMap<>();
        readStreamLoadStates(connection, databaseName, "LIKE " + stringLiteral(labelPrefix + "%"), states);
        return states.entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(labelPrefix) && entry.getValue() == StreamLoadState.OPEN)
                .map(Map.Entry::getKey)
                .collect(toImmutableList());
    }

    @Override
    public boolean tracksStreamLoadStates()
    {
        // A second commit is refused as "running transaction not found", which is also said of an aborted transaction,
        // and a commit is answered some milliseconds before the rows are visible
        return true;
    }

    @Override
    public Map<String, StreamLoadState> streamLoadStates(Connection connection, String databaseName, Collection<String> labels)
            throws SQLException
    {
        // One lookup per label: only an exact label is accepted with separate storage as well
        Map<String, StreamLoadState> states = new HashMap<>();
        for (String label : labels) {
            try {
                readStreamLoadStates(connection, databaseName, "= " + stringLiteral(label), states);
            }
            catch (SQLException e) {
                // Doris forgets a transaction some time after it has ended
                if (!String.valueOf(e.getMessage()).contains("does not exist")) {
                    throw e;
                }
            }
        }
        return states;
    }

    private static void readStreamLoadStates(Connection connection, String databaseName, String condition, Map<String, StreamLoadState> states)
            throws SQLException
    {
        String sql = format("SHOW TRANSACTION FROM `%s` WHERE LABEL %s", databaseName.replace("`", "``"), condition);
        try (Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery(sql)) {
            while (resultSet.next()) {
                String label = resultSet.getString("Label");
                if (label == null) {
                    continue;
                }
                switch (String.valueOf(resultSet.getString("TransactionStatus"))) {
                    case "PREPARE", "PRECOMMITTED" -> states.put(label, StreamLoadState.OPEN);
                    case "COMMITTED" -> states.put(label, StreamLoadState.COMMITTED);
                    case "VISIBLE" -> states.put(label, StreamLoadState.VISIBLE);
                    case "ABORTED" -> states.put(label, StreamLoadState.ABORTED);
                    default -> {}
                }
            }
        }
    }
}
