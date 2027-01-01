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
import com.google.common.collect.ImmutableMap;
import io.fatihmete.trino.olap.OlapTableProperties.KeyType;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.security.ConnectorIdentity;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.fatihmete.trino.olap.OlapTableProperties.AGGREGATIONS_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.BUCKETS_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.DISTRIBUTED_BY_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.KEYS_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.KEY_TYPE_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.PROPERTIES_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.REPLICATION_NUM_PROPERTY;
import static io.trino.plugin.jdbc.JdbcErrorCode.JDBC_ERROR;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_TABLE_PROPERTY;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.stream.Collectors.joining;

/**
 * What StarRocks and Apache Doris, which share an ancestor, still have in common. A new dialect extends this class.
 */
public abstract class BaseOlapDialect
        implements OlapDialect
{
    private static final Pattern AGGREGATE_FUNCTION = Pattern.compile("[A-Za-z][A-Za-z0-9_]*");
    protected static final Pattern QUOTED_IDENTIFIER = Pattern.compile("`([^`]+)`");
    private static final String INTERNAL_COLUMN_AGGREGATE_FUNCTION = "REPLACE";
    private static final Duration SCHEMA_CHANGE_TIMEOUT = Duration.ofMinutes(10);

    @Override
    public boolean isLargeInt(JdbcTypeHandle typeHandle)
    {
        // LARGEINT is reported as BIGINT UNSIGNED, a type the remote database itself does not have
        return typeHandle.jdbcTypeName()
                .map(name -> name.equalsIgnoreCase("bigint unsigned") || name.equalsIgnoreCase("largeint"))
                .orElse(false);
    }

    @Override
    public boolean isBoolean(JdbcTypeHandle typeHandle)
    {
        // BOOLEAN is reported as TINYINT without a column size, while TINYINT has size 3
        return typeHandle.jdbcType() == Types.BOOLEAN ||
                (typeHandle.jdbcType() == Types.TINYINT && typeHandle.columnSize().orElse(0) == 0);
    }

    @Override
    public String doubleDataType()
    {
        return "double";
    }

    @Override
    public String wideIntegerSumArgument(String argument)
    {
        return "CAST(" + argument + " AS LARGEINT)";
    }

    @Override
    public String integerAverageFormat()
    {
        return "avg(CAST(%s AS DOUBLE))";
    }

    @Override
    public String createTableSql(
            String quotedTableName,
            List<ColumnMetadata> columns,
            ColumnDefinitions columnDefinitions,
            Optional<String> comment,
            Map<String, Object> tableProperties,
            Function<String, String> identifierQuote)
    {
        List<String> columnNames = columns.stream().map(ColumnMetadata::getName).collect(toImmutableList());
        KeyType keyType = OlapTableProperties.getKeyType(tableProperties);
        List<String> keys = normalize(OlapTableProperties.getKeys(tableProperties));
        List<String> distributedBy = normalize(OlapTableProperties.getDistributedBy(tableProperties));
        Optional<Integer> buckets = OlapTableProperties.getBuckets(tableProperties);
        List<String> partitionedBy = OlapTableProperties.getPartitionedBy(tableProperties);
        Optional<Integer> replicationNum = OlapTableProperties.getReplicationNum(tableProperties);
        Map<String, String> aggregations = normalizeKeys(OlapTableProperties.getAggregations(tableProperties));
        Map<String, String> extraProperties = OlapTableProperties.getExtraProperties(tableProperties);

        validateKeyType(keyType);
        if (keyType != KeyType.DUPLICATE && keys.isEmpty()) {
            throw invalid("Property '%s' is required when '%s' is %s", KEYS_PROPERTY, KEY_TYPE_PROPERTY, keyType);
        }
        if (keys.size() > columnNames.size()) {
            throw invalid("Property '%s' lists more columns than the table has", KEYS_PROPERTY);
        }
        for (int i = 0; i < keys.size(); i++) {
            String key = keys.get(i);
            if (!columnNames.contains(key)) {
                throw invalid("Column '%s' specified in property '%s' doesn't exist in table", key, KEYS_PROPERTY);
            }
            if (!columnNames.get(i).equals(key)) {
                throw invalid(
                        "Key columns must be the leading columns of the table, in the same order: expected '%s' at position %s of property '%s' but found '%s'",
                        columnNames.get(i),
                        i + 1,
                        KEYS_PROPERTY,
                        key);
            }
        }
        if (requiresDistribution(keyType) && distributedBy.isEmpty()) {
            throw invalid("Property '%s' is required when '%s' is %s", DISTRIBUTED_BY_PROPERTY, KEY_TYPE_PROPERTY, keyType);
        }
        for (String column : distributedBy) {
            if (!columnNames.contains(column)) {
                throw invalid("Column '%s' specified in property '%s' doesn't exist in table", column, DISTRIBUTED_BY_PROPERTY);
            }
            if (keyType != KeyType.DUPLICATE && !keys.contains(column)) {
                throw invalid("Column '%s' specified in property '%s' must be a key column when '%s' is %s", column, DISTRIBUTED_BY_PROPERTY, KEY_TYPE_PROPERTY, keyType);
            }
        }
        if (buckets.isPresent() && distributedBy.isEmpty()) {
            throw invalid("Property '%s' requires property '%s'", BUCKETS_PROPERTY, DISTRIBUTED_BY_PROPERTY);
        }
        if (keyType != KeyType.AGGREGATE && !aggregations.isEmpty()) {
            throw invalid("Property '%s' is only supported when '%s' is %s", AGGREGATIONS_PROPERTY, KEY_TYPE_PROPERTY, KeyType.AGGREGATE);
        }
        for (Map.Entry<String, String> aggregation : aggregations.entrySet()) {
            if (!columnNames.contains(aggregation.getKey())) {
                throw invalid("Column '%s' specified in property '%s' doesn't exist in table", aggregation.getKey(), AGGREGATIONS_PROPERTY);
            }
            if (keys.contains(aggregation.getKey())) {
                throw invalid("Column '%s' specified in property '%s' is a key column", aggregation.getKey(), AGGREGATIONS_PROPERTY);
            }
            if (!AGGREGATE_FUNCTION.matcher(aggregation.getValue()).matches()) {
                throw invalid("Invalid aggregate function '%s' for column '%s' in property '%s'", aggregation.getValue(), aggregation.getKey(), AGGREGATIONS_PROPERTY);
            }
        }
        if (replicationNum.isPresent() && extraProperties.containsKey(REPLICATION_NUM_PROPERTY)) {
            throw invalid("Replication number is specified both in '%s' and in '%s'", REPLICATION_NUM_PROPERTY, PROPERTIES_PROPERTY);
        }

        List<String> definitions = new ArrayList<>();
        for (int i = 0; i < columnDefinitions.count(); i++) {
            Optional<String> aggregateFunction = Optional.empty();
            if (keyType == KeyType.AGGREGATE) {
                if (i >= columnNames.size()) {
                    aggregateFunction = Optional.of(INTERNAL_COLUMN_AGGREGATE_FUNCTION);
                }
                else if (!keys.contains(columnNames.get(i))) {
                    String function = aggregations.get(columnNames.get(i));
                    if (function == null) {
                        throw invalid("Property '%s' must specify an aggregate function for non-key column '%s'", AGGREGATIONS_PROPERTY, columnNames.get(i));
                    }
                    aggregateFunction = Optional.of(function.toUpperCase(ENGLISH));
                }
            }
            // a CREATE TABLE AS SELECT cannot declare key columns NOT NULL itself
            boolean forceNotNull = keyColumnsMustBeNotNull(keyType) && i < columnNames.size() && keys.contains(columnNames.get(i));
            definitions.add(columnDefinitions.get(i, aggregateFunction, forceNotNull));
        }

        StringBuilder sql = new StringBuilder()
                .append("CREATE TABLE ").append(quotedTableName)
                .append(" (").append(String.join(", ", definitions)).append(")");
        if (!keys.isEmpty()) {
            sql.append(" ").append(keyType.name()).append(" KEY (").append(quoteAll(keys, identifierQuote)).append(")");
        }
        comment.ifPresent(value -> sql.append(" COMMENT ").append(stringLiteral(value)));
        if (!partitionedBy.isEmpty()) {
            sql.append(" ").append(partitionClause(partitionedBy, columnNames, identifierQuote));
        }
        if (!distributedBy.isEmpty()) {
            sql.append(" DISTRIBUTED BY HASH (").append(quoteAll(distributedBy, identifierQuote)).append(")");
            buckets.ifPresent(value -> sql.append(" BUCKETS ").append(value));
        }
        Map<String, String> properties = new LinkedHashMap<>();
        replicationNum.ifPresent(value -> properties.put(REPLICATION_NUM_PROPERTY, value.toString()));
        properties.putAll(extraProperties);
        if (!properties.isEmpty()) {
            sql.append(" PROPERTIES (").append(properties.entrySet().stream()
                    .map(entry -> stringLiteral(entry.getKey()) + " = " + stringLiteral(entry.getValue()))
                    .collect(joining(", "))).append(")");
        }
        return sql.toString();
    }

    /**
     * Fails when the remote database does not have the table model.
     */
    protected void validateKeyType(KeyType keyType) {}

    /**
     * Whether a table of the model cannot be created without an explicit hash distribution.
     */
    protected abstract boolean requiresDistribution(KeyType keyType);

    protected boolean keyColumnsMustBeNotNull(KeyType keyType)
    {
        return false;
    }

    /**
     * @param partitionedBy the non-empty value of the {@code partitioned_by} table property
     * @param columnNames lower-case names of the table columns
     */
    protected abstract String partitionClause(List<String> partitionedBy, List<String> columnNames, Function<String, String> identifierQuote);

    @Override
    public String renameTableSql(String quotedTableName, String quotedNewTableName)
    {
        // RENAME TO is not accepted
        return format("ALTER TABLE %s RENAME %s", quotedTableName, quotedNewTableName);
    }

    @Override
    public String addColumnSql(String quotedTableName, String columnDefinition, Optional<String> position)
    {
        return format("ALTER TABLE %s ADD COLUMN %s%s", quotedTableName, columnDefinition, position.map(value -> " " + value).orElse(""));
    }

    @Override
    public void awaitSchemaChange(Connection connection, String schemaName, String tableName)
            throws SQLException
    {
        // ALTER TABLE only submits a schema change job; it is usually finished immediately, but not always
        String sql = format("SHOW ALTER TABLE COLUMN FROM `%s` WHERE TableName = %s", schemaName.replace("`", "``"), stringLiteral(tableName));
        long deadline = System.nanoTime() + SCHEMA_CHANGE_TIMEOUT.toNanos();
        while (true) {
            String state = null;
            String message = null;
            try (Statement statement = connection.createStatement();
                    ResultSet resultSet = statement.executeQuery(sql)) {
                // the latest job is the one with the highest number: the time of a job only has whole seconds
                long latestJob = -1;
                while (resultSet.next()) {
                    long job = resultSet.getLong("JobId");
                    if (job > latestJob) {
                        latestJob = job;
                        state = String.valueOf(resultSet.getString("State"));
                        message = resultSet.getString("Msg");
                    }
                }
            }
            if (state == null) {
                return;
            }
            if (state.equalsIgnoreCase("FINISHED")) {
                return;
            }
            if (state.equalsIgnoreCase("CANCELLED")) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, format("Schema change of table %s.%s was cancelled: %s", schemaName, tableName, message));
            }
            if (System.nanoTime() > deadline) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, format("Schema change of table %s.%s is still %s after %s", schemaName, tableName, state, SCHEMA_CHANGE_TIMEOUT));
            }
            try {
                Thread.sleep(200);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Interrupted while waiting for a schema change", e);
            }
        }
    }

    @Override
    public String stringLiteral(String value)
    {
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'";
    }

    /**
     * LIKE matches as Trino's does: case-sensitive, {@code _} for one character whatever its length in
     * bytes, {@code %} and {@code _} also for line breaks, and nothing else is special. The one difference is
     * that the backslash always escapes, so a literal backslash, percent sign or underscore is written with a
     * backslash before it. Nothing else is ever escaped: a backslash before another character is dropped, and
     * one at the end matches nothing.
     */
    @Override
    public Optional<String> likePattern(String pattern, Optional<Integer> escape)
    {
        StringBuilder remote = new StringBuilder();
        int position = 0;
        while (position < pattern.length()) {
            int codePoint = pattern.codePointAt(position);
            position += Character.charCount(codePoint);
            if (escape.isPresent() && codePoint == escape.get()) {
                if (position >= pattern.length()) {
                    // Trino fails the query: the escape character must be followed by %, _ or itself
                    return Optional.empty();
                }
                int escaped = pattern.codePointAt(position);
                position += Character.charCount(escaped);
                if (escaped != '%' && escaped != '_' && escaped != escape.get()) {
                    return Optional.empty();
                }
                appendLiteral(remote, escaped);
            }
            else if (codePoint == '%' || codePoint == '_') {
                remote.appendCodePoint(codePoint);
            }
            else {
                appendLiteral(remote, codePoint);
            }
        }
        return Optional.of(remote.toString());
    }

    private static void appendLiteral(StringBuilder pattern, int codePoint)
    {
        if (codePoint == '%' || codePoint == '_' || codePoint == '\\') {
            pattern.append('\\');
        }
        pattern.appendCodePoint(codePoint);
    }

    /**
     * Fails unless the response of a Stream Load request reports the expected status.
     */
    protected static void checkStreamLoadResponse(StreamLoadHttpClient httpClient, ConnectorIdentity identity, StreamLoadHttpClient.Response response, String statusKey, String expectedStatus, String action)
    {
        if (response.text(statusKey).equalsIgnoreCase(expectedStatus)) {
            return;
        }
        String message = response.text("Message").isEmpty() ? response.text("msg") : response.text("Message");
        StringBuilder error = new StringBuilder("Stream Load failed to ").append(action).append(": ")
                .append(response.text(statusKey)).append(message.isEmpty() ? "" : ": " + message);
        httpClient.fetchErrorLog(identity, response.body().get("ErrorURL")).ifPresent(log -> error.append("\n").append(log));
        throw new TrinoException(JDBC_ERROR, error.toString());
    }

    protected static List<String> identifiers(String value)
    {
        if (value == null) {
            return ImmutableList.of();
        }
        ImmutableList.Builder<String> identifiers = ImmutableList.builder();
        Matcher matcher = QUOTED_IDENTIFIER.matcher(value);
        while (matcher.find()) {
            String identifier = matcher.group(1).toLowerCase(ENGLISH);
            // columns generated for partition expressions are not table columns
            if (!identifier.startsWith("__generated_")) {
                identifiers.add(identifier);
            }
        }
        return identifiers.build();
    }

    protected static List<String> normalize(List<String> columns)
    {
        return columns.stream().map(column -> column.toLowerCase(ENGLISH)).collect(toImmutableList());
    }

    protected static Map<String, String> normalizeKeys(Map<String, String> map)
    {
        ImmutableMap.Builder<String, String> normalized = ImmutableMap.builder();
        map.forEach((key, value) -> normalized.put(key.toLowerCase(ENGLISH), value));
        return normalized.buildOrThrow();
    }

    protected static String quoteAll(List<String> columns, Function<String, String> identifierQuote)
    {
        return columns.stream().map(identifierQuote).collect(joining(", "));
    }

    protected static TrinoException invalid(String message, Object... arguments)
    {
        return new TrinoException(INVALID_TABLE_PROPERTY, format(message, arguments));
    }
}
