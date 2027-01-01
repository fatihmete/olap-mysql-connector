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

import io.fatihmete.trino.olap.OlapTableProperties.KeyType;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.security.ConnectorIdentity;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Function;

/**
 * Everything that differs between OLAP databases speaking the MySQL protocol.
 * {@link OlapMySqlClient} holds the logic shared by all of them.
 */
public interface OlapDialect
{
    /**
     * Lower-case names of databases that are internal to the remote system and must not be listed.
     */
    Set<String> systemSchemas();

    /**
     * Remote session variables to set on every connection, with their values as SQL literals.
     */
    Map<String, String> sessionVariables();

    /**
     * Whether the remote type is a 128-bit integer, which Trino can only represent as {@code decimal(38, 0)}.
     */
    boolean isLargeInt(JdbcTypeHandle typeHandle);

    boolean isBoolean(JdbcTypeHandle typeHandle);

    /**
     * Remote type able to hold any Trino varchar value of the given length in characters, or any value at all when the length is absent.
     */
    String varcharDataType(OptionalInt characterLength);

    String doubleDataType();

    /**
     * @throws io.trino.spi.TrinoException when the remote database has no binary column type
     */
    String varbinaryDataType();

    /**
     * Remote type for a Trino timestamp of the given precision, which is at most 6.
     */
    String timestampDataType(int precision);

    /**
     * Argument for {@code sum} over an integer column, widened so that the remote sum cannot wrap around silently.
     */
    String wideIntegerSumArgument(String argument);

    /**
     * Argument for {@code sum} over a decimal column, widened so that the remote sum cannot wrap around silently,
     * or empty when the remote database has no type wide enough, in which case the sum is not pushed down.
     */
    Optional<String> wideDecimalSumArgument(String argument, int scale);

    /**
     * Largest decimal precision whose remote {@code sum} is computed in a type wide enough that it cannot overflow.
     */
    int maxDecimalPrecisionWithSafeSum();

    String integerAverageFormat();

    /**
     * A call of {@code stddev_samp} or {@code var_samp} that returns NULL for a single value, as Trino does.
     */
    String sampleStatistic(String functionName, String argument);

    /**
     * Whether a DELETE on a table of the model takes any condition, rather than only comparisons of columns with constants.
     */
    boolean supportsDeleteWithExpressions(KeyType keyType);

    /**
     * @param columns the table columns, in table order
     * @param columnDefinitions function producing the column definition for a column and its optional aggregate function
     */
    String createTableSql(
            String quotedTableName,
            List<ColumnMetadata> columns,
            ColumnDefinitions columnDefinitions,
            Optional<String> comment,
            Map<String, Object> tableProperties,
            Function<String, String> identifierQuote);

    String setTableCommentSql(String quotedTableName, String comment);

    String renameTableSql(String quotedTableName, String quotedNewTableName);

    /**
     * @param position empty to append the column, otherwise {@code FIRST} or {@code AFTER <column>}
     */
    String addColumnSql(String quotedTableName, String columnDefinition, Optional<String> position);

    /**
     * Blocks until schema changes of the table that were submitted on this connection's server are applied.
     */
    void awaitSchemaChange(Connection connection, String schemaName, String tableName)
            throws SQLException;

    Map<String, Object> getTableProperties(Connection connection, String schemaName, String tableName)
            throws SQLException;

    String stringLiteral(String value);

    /**
     * Whether a comparison with NaN is false, except {@code <>}, as in Trino.
     * Otherwise NaN compares as the largest number and as equal to itself, consistently in every comparison, and
     * {@code isnan} tests for it.
     */
    boolean comparesNanLikeTrino();

    /**
     * Whether {@code ORDER BY} puts NaN where Trino does: with NULLS LAST it is the largest number, and with
     * NULLS FIRST it comes first in ascending and last in descending order.
     */
    boolean ordersNanLikeTrino(SortOrder sortOrder);

    /**
     * Whether {@code CAST('NaN' AS DOUBLE)} and the like give the value rather than NULL.
     */
    boolean supportsNonFiniteNumbersInSql();

    /**
     * Whether a JSON column takes its Stream Load value as a string holding JSON text rather than as a nested JSON value.
     */
    boolean streamLoadJsonAsText();

    /**
     * How much larger than its precision the remote database reports a decimal column of a query result.
     * This only concerns the metadata of a result, as read for the {@code query} table function; the columns of a
     * table are described correctly.
     */
    int resultSetDecimalPrecisionExcess();

    /**
     * Whether the remote type of an ordinary decimal expression, such as a sum, can have more than 38 digits. Its
     * values usually have fewer, so in a query result it is read as {@code decimal(38, s)}, and a value that does not
     * fit fails the query.
     */
    boolean widensDecimalsBeyondTrino();

    /**
     * The pattern that means remotely, in {@code value LIKE pattern} without an {@code ESCAPE} clause, what the
     * given pattern means in Trino with the given escape character (a code point), or empty when there is none
     * or when the pattern is not valid in Trino.
     */
    Optional<String> likePattern(String pattern, Optional<Integer> escape);

    /**
     * The reason for a failed insert that the remote database does not put in its error message but keeps
     * for looking up, or empty when the message points to none.
     */
    default Optional<String> insertErrorDetail(Connection connection, String errorMessage)
            throws SQLException
    {
        return Optional.empty();
    }

    /**
     * Fails for a column name that a Stream Load request cannot address.
     */
    default void checkStreamLoadColumnName(String columnName) {}

    /**
     * Loads rows into a table in a new transaction with the given label and leaves the transaction prepared:
     * durable, but invisible until {@link #commitStreamLoad} is called.
     *
     * <p>
     * A {@link StreamLoadTransportException} means that the transaction is in an unknown state. It must never be
     * committed; the rows can be loaded again under another label.
     *
     * @param headers the description of the request body, see {@link StreamLoadRowEncoder#headers()}
     * @param avoidBackends backends that have just failed, not to be used as long as there is another one
     */
    void streamLoad(StreamLoadHttpClient httpClient, ConnectorIdentity identity, String databaseName, String tableName, String label, Map<String, String> headers, byte[] body, Set<URI> avoidBackends);

    /**
     * Commits a prepared transaction. To be called through {@link StreamLoadCommitter}, which knows what to do when
     * the answer is lost.
     */
    void commitStreamLoad(StreamLoadHttpClient httpClient, ConnectorIdentity identity, String databaseName, String label);

    void abortStreamLoad(StreamLoadHttpClient httpClient, ConnectorIdentity identity, String databaseName, String label);

    /**
     * Labels of the load transactions of a database that are neither committed nor aborted and start with the given prefix.
     */
    List<String> openStreamLoadLabels(Connection connection, String databaseName, String labelPrefix)
            throws SQLException;

    /**
     * Whether a commit must not simply be repeated when its answer is lost, and is answered before queries see the rows.
     * Then {@link #streamLoadStates} tells what became of a transaction.
     */
    default boolean tracksStreamLoadStates()
    {
        return false;
    }

    /**
     * The load transactions of a database with the given labels, by label. Transactions that ended
     * long ago can be missing. Only for a dialect that {@link #tracksStreamLoadStates}.
     */
    default Map<String, StreamLoadState> streamLoadStates(Connection connection, String databaseName, Collection<String> labels)
            throws SQLException
    {
        throw new UnsupportedOperationException();
    }

    interface ColumnDefinitions
    {
        /**
         * Definition of the column at the given position; positions beyond the declared columns are connector-internal columns.
         */
        String get(int position, Optional<String> aggregateFunction, boolean forceNotNull);

        int count();
    }
}
