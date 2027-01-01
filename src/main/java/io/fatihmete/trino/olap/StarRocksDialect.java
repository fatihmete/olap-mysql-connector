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
import com.google.common.collect.ImmutableSet;
import io.fatihmete.trino.olap.OlapTableProperties.KeyType;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.security.ConnectorIdentity;

import java.net.URI;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static io.fatihmete.trino.olap.OlapTableProperties.BUCKETS_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.DISTRIBUTED_BY_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.KEYS_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.KEY_TYPE_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.PARTITIONED_BY_PROPERTY;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.stream.Collectors.joining;

public class StarRocksDialect
        extends BaseOlapDialect
{
    private static final Pattern TRACKING_SQL = Pattern.compile("tracking sql = select tracking_log from information_schema\\.load_tracking_logs where job_id=(\\d{1,18})\\b");
    private static final int TRACKING_QUERY_TIMEOUT_SECONDS = 10;
    private static final int MAX_TRACKING_LOG_LENGTH = 1000;
    // VARCHAR length is counted in bytes and a UTF-8 character takes up to 4 bytes
    private static final int MAX_VARCHAR_BYTES = 1_048_576;
    private static final int MAX_BYTES_PER_CHARACTER = 4;

    private static final Set<String> SYSTEM_SCHEMAS = ImmutableSet.of("information_schema", "sys", "_statistics_");

    @Override
    public Set<String> systemSchemas()
    {
        return SYSTEM_SCHEMAS;
    }

    @Override
    public Map<String, String> sessionVariables()
    {
        return ImmutableMap.of();
    }

    @Override
    public String varcharDataType(OptionalInt characterLength)
    {
        if (characterLength.isEmpty()) {
            return "string";
        }
        long bytes = (long) characterLength.orElseThrow() * MAX_BYTES_PER_CHARACTER;
        return "varchar(" + Math.min(bytes, MAX_VARCHAR_BYTES) + ")";
    }

    @Override
    public String varbinaryDataType()
    {
        return "varbinary";
    }

    @Override
    public String timestampDataType(int precision)
    {
        // DATETIME takes no precision and always stores microseconds
        return "datetime";
    }

    @Override
    public Optional<String> wideDecimalSumArgument(String argument, int scale)
    {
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
        return functionName + "(" + argument + ")";
    }

    @Override
    public boolean supportsDeleteWithExpressions(KeyType keyType)
    {
        return keyType == KeyType.PRIMARY;
    }

    @Override
    protected boolean requiresDistribution(KeyType keyType)
    {
        // PRIMARY KEY tables are distributed by their key and DUPLICATE KEY tables randomly when no distribution is given
        return keyType == KeyType.UNIQUE || keyType == KeyType.AGGREGATE;
    }

    @Override
    protected boolean keyColumnsMustBeNotNull(KeyType keyType)
    {
        return keyType == KeyType.PRIMARY;
    }

    @Override
    protected String partitionClause(List<String> partitionedBy, List<String> columnNames, Function<String, String> identifierQuote)
    {
        return "PARTITION BY " + partitionedBy.stream()
                // anything that is not a column name is a partition expression and is passed through as written
                .map(element -> columnNames.contains(element.toLowerCase(ENGLISH)) ? identifierQuote.apply(element.toLowerCase(ENGLISH)) : element)
                .collect(joining(", "));
    }

    @Override
    public String setTableCommentSql(String quotedTableName, String comment)
    {
        return format("ALTER TABLE %s COMMENT = %s", quotedTableName, stringLiteral(comment));
    }

    @Override
    public Map<String, Object> getTableProperties(Connection connection, String schemaName, String tableName)
            throws SQLException
    {
        String sql = "SELECT TABLE_MODEL, PRIMARY_KEY, SORT_KEY, PARTITION_KEY, DISTRIBUTE_KEY, DISTRIBUTE_TYPE, DISTRIBUTE_BUCKET " +
                "FROM information_schema.tables_config WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, schemaName);
            statement.setString(2, tableName);
            try (ResultSet resultSet = statement.executeQuery()) {
                if (!resultSet.next()) {
                    return ImmutableMap.of();
                }
                Optional<KeyType> keyType = switch (String.valueOf(resultSet.getString("TABLE_MODEL"))) {
                    case "DUP_KEYS" -> Optional.of(KeyType.DUPLICATE);
                    case "PRIMARY_KEYS" -> Optional.of(KeyType.PRIMARY);
                    case "UNIQUE_KEYS" -> Optional.of(KeyType.UNIQUE);
                    case "AGG_KEYS" -> Optional.of(KeyType.AGGREGATE);
                    default -> Optional.empty();
                };
                if (keyType.isEmpty()) {
                    // not a native table (e.g. a view or an external table)
                    return ImmutableMap.of();
                }
                ImmutableMap.Builder<String, Object> properties = ImmutableMap.builder();
                properties.put(KEY_TYPE_PROPERTY, keyType.get());
                List<String> keys = identifiers(resultSet.getString(keyType.get() == KeyType.PRIMARY ? "PRIMARY_KEY" : "SORT_KEY"));
                if (!keys.isEmpty()) {
                    properties.put(KEYS_PROPERTY, keys);
                }
                List<String> partitionedBy = identifiers(resultSet.getString("PARTITION_KEY"));
                if (!partitionedBy.isEmpty()) {
                    properties.put(PARTITIONED_BY_PROPERTY, partitionedBy);
                }
                if ("HASH".equalsIgnoreCase(resultSet.getString("DISTRIBUTE_TYPE"))) {
                    List<String> distributedBy = identifiers(resultSet.getString("DISTRIBUTE_KEY"));
                    if (!distributedBy.isEmpty()) {
                        properties.put(DISTRIBUTED_BY_PROPERTY, distributedBy);
                        int buckets = resultSet.getInt("DISTRIBUTE_BUCKET");
                        if (buckets > 0) {
                            properties.put(BUCKETS_PROPERTY, buckets);
                        }
                    }
                }
                return properties.buildOrThrow();
            }
        }
    }

    @Override
    public boolean comparesNanLikeTrino()
    {
        return true;
    }

    @Override
    public boolean ordersNanLikeTrino(SortOrder sortOrder)
    {
        // NaN was returned between negative infinity and the other numbers
        return false;
    }

    @Override
    public boolean supportsNonFiniteNumbersInSql()
    {
        // every expression that would give NaN or an infinity gives NULL instead
        return false;
    }

    @Override
    public int resultSetDecimalPrecisionExcess()
    {
        // StarRocks sends the display length of the column, precision + 2, where MySQL sends what the driver expects:
        // the driver reports decimal(15, 2) as precision 17 and decimal(38, 2) as precision 40
        return 2;
    }

    @Override
    public boolean widensDecimalsBeyondTrino()
    {
        // only a query that casts to such a type has it
        return false;
    }

    /**
     * StarRocks reports rejected rows as "Insert has filtered data ... tracking sql = select tracking_log from
     * information_schema.load_tracking_logs where job_id=N". Only a statement of exactly that form is run.
     */
    @Override
    public Optional<String> insertErrorDetail(Connection connection, String errorMessage)
            throws SQLException
    {
        Matcher matcher = TRACKING_SQL.matcher(errorMessage);
        if (!matcher.find()) {
            return Optional.empty();
        }
        try (Statement statement = connection.createStatement()) {
            statement.setQueryTimeout(TRACKING_QUERY_TIMEOUT_SECONDS);
            try (ResultSet resultSet = statement.executeQuery("SELECT tracking_log FROM information_schema.load_tracking_logs WHERE job_id = " + Long.parseLong(matcher.group(1)))) {
                if (!resultSet.next()) {
                    return Optional.empty();
                }
                String log = resultSet.getString(1);
                if (log == null || log.isBlank()) {
                    return Optional.empty();
                }
                log = log.strip();
                return Optional.of(log.length() > MAX_TRACKING_LOG_LENGTH ? log.substring(0, MAX_TRACKING_LOG_LENGTH) + "..." : log);
            }
        }
    }

    @Override
    public boolean streamLoadJsonAsText()
    {
        // a string would be stored as a JSON string
        return false;
    }

    /**
     * Uses the transaction interface: the plain Stream Load interface of StarRocks commits immediately.
     * A transaction lives on the backend that began it until it is prepared; from then on the frontend owns it.
     */
    @Override
    public void streamLoad(StreamLoadHttpClient httpClient, ConnectorIdentity identity, String databaseName, String tableName, String label, Map<String, String> headers, byte[] body, Set<URI> avoidBackends)
    {
        Map<String, String> transaction = ImmutableMap.of(
                "label", label,
                "db", databaseName,
                "table", tableName,
                "timeout", Long.toString(httpClient.timeoutSeconds()));
        String target = "load into %s.%s".formatted(databaseName, tableName);
        StreamLoadHttpClient.Response begin = httpClient.backend(identity, Optional.empty(), "POST", "/api/transaction/begin", transaction, Optional.empty(), false, avoidBackends);
        checkStreamLoadResponse(httpClient, identity, begin, "Status", "OK", "begin a " + target);
        Optional<URI> backend = Optional.of(begin.endpoint());
        try {
            Map<String, String> loadHeaders = ImmutableMap.<String, String>builder().putAll(transaction).putAll(headers).buildOrThrow();
            checkStreamLoadResponse(httpClient, identity, httpClient.backend(identity, backend, "PUT", "/api/transaction/load", loadHeaders, Optional.of(body), true, ImmutableSet.of()), "Status", "OK", target);
            checkStreamLoadResponse(httpClient, identity, httpClient.backend(identity, backend, "POST", "/api/transaction/prepare", transaction, Optional.empty(), true, ImmutableSet.of()), "Status", "OK", target);
        }
        catch (StreamLoadTransportException e) {
            // The backend did not answer, so asking it to roll back would only wait once more. The caller aborts
            // the transaction through a frontend, which also covers a prepare request whose answer was lost
            throw e;
        }
        catch (RuntimeException e) {
            try {
                // a transaction that is not prepared is only known to its backend
                checkStreamLoadResponse(httpClient, identity, httpClient.backend(identity, backend, "POST", "/api/transaction/rollback", transaction, Optional.empty()), "Status", "OK", "abort load " + label);
            }
            catch (RuntimeException rollbackFailure) {
                e.addSuppressed(rollbackFailure);
            }
            throw e;
        }
    }

    @Override
    public void commitStreamLoad(StreamLoadHttpClient httpClient, ConnectorIdentity identity, String databaseName, String label)
    {
        // committing a transaction again is not an error
        StreamLoadHttpClient.Response response = httpClient.frontend(identity, "POST", "/api/transaction/commit", ImmutableMap.of("label", label, "db", databaseName));
        checkStreamLoadResponse(httpClient, identity, response, "Status", "OK", "commit load " + label);
    }

    @Override
    public void abortStreamLoad(StreamLoadHttpClient httpClient, ConnectorIdentity identity, String databaseName, String label)
    {
        // The frontend rolls a prepared transaction back itself and redirects for one that is not prepared yet
        // to the backend that began it
        Map<String, String> headers = ImmutableMap.of("label", label, "db", databaseName);
        StreamLoadHttpClient.Response response = httpClient.frontend(identity, "POST", "/api/transaction/rollback", headers);
        if (!response.text("Status").equalsIgnoreCase("OK")) {
            // With configured backend addresses the redirect cannot be followed to the backend it names, so all are asked
            for (URI backend : httpClient.backendUrls()) {
                try {
                    StreamLoadHttpClient.Response backendResponse = httpClient.backend(identity, Optional.of(backend), "POST", "/api/transaction/rollback", headers, Optional.empty());
                    if (backendResponse.text("Status").equalsIgnoreCase("OK")) {
                        return;
                    }
                }
                catch (StreamLoadTransportException e) {
                    // a backend that is gone has lost its unprepared transactions with it
                }
            }
        }
        checkStreamLoadResponse(httpClient, identity, response, "Status", "OK", "abort load " + label);
    }

    @Override
    public List<String> openStreamLoadLabels(Connection connection, String databaseName, String labelPrefix)
            throws SQLException
    {
        // A user sees the loads of their own here. SHOW PROC '/transactions/...' needs the OPERATE privilege on SYSTEM,
        // which the user of a catalog usually does not have
        String sql = "SELECT LABEL FROM information_schema.stream_loads WHERE DB_NAME = " + stringLiteral(databaseName) + " AND STATE NOT IN ('FINISHED', 'CANCELLED')";
        ImmutableList.Builder<String> labels = ImmutableList.builder();
        try (Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery(sql)) {
            while (resultSet.next()) {
                String label = resultSet.getString("LABEL");
                if (label != null && label.startsWith(labelPrefix)) {
                    labels.add(label);
                }
            }
        }
        return labels.build();
    }
}
