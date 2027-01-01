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
import io.fatihmete.trino.olap.OlapTableProperties.KeyType;
import io.trino.plugin.jdbc.DefaultJdbcMetadata;
import io.trino.plugin.jdbc.JdbcClient;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcQueryEventListener;
import io.trino.plugin.jdbc.JdbcTableHandle;
import io.trino.plugin.jdbc.TimestampTimeZoneDomain;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.type.DecimalType;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.fatihmete.trino.olap.OlapSessionProperties.isConvertAvgToSumCount;
import static io.fatihmete.trino.olap.OlapTableProperties.KEY_TYPE_PROPERTY;
import static io.trino.spi.expression.StandardFunctions.CAST_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.DIVIDE_FUNCTION_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static java.util.Objects.requireNonNull;

/**
 * Adds to the metadata of the JDBC connectors that an average over a decimal can be pushed down as a sum and a count,
 * with the division left to Trino, and keeps expressions away from the statements that cannot have them.
 * <p>
 * The remote database rounds a decimal average its own way, so {@code avg} itself is not pushed down. Its sum and
 * its count are exact, and Trino divides them as it divides any two decimals: rounding half away from zero to the
 * scale of the argument, which is what Trino's own {@code avg} does.
 */
public class OlapJdbcMetadata
        extends DefaultJdbcMetadata
{
    private static final int MAX_PRECISION = 38;
    // wide enough for every bigint
    private static final DecimalType COUNT_AS_DECIMAL = createDecimalType(19, 0);

    private final JdbcClient jdbcClient;
    private final OlapDialect dialect;

    public OlapJdbcMetadata(
            JdbcClient jdbcClient,
            OlapDialect dialect,
            TimestampTimeZoneDomain timestampTimeZoneDomain,
            boolean precalculateStatisticsForPushdown,
            Set<JdbcQueryEventListener> jdbcQueryEventListeners)
    {
        super(jdbcClient, timestampTimeZoneDomain, precalculateStatisticsForPushdown, jdbcQueryEventListeners);
        this.jdbcClient = requireNonNull(jdbcClient, "jdbcClient is null");
        this.dialect = requireNonNull(dialect, "dialect is null");
    }

    /**
     * An expression turns the table into a subquery, and Trino can only write to a table. So the target of a row by row
     * UPDATE, DELETE or MERGE, which is the table that is read with row ids, keeps its expressions in Trino.
     */
    @Override
    public Optional<ProjectionApplicationResult<ConnectorTableHandle>> applyProjection(
            ConnectorSession session,
            ConnectorTableHandle handle,
            List<ConnectorExpression> projections,
            Map<String, ColumnHandle> assignments)
    {
        if (projections.stream().anyMatch(projection -> !(projection instanceof Variable)) &&
                assignments.values().stream().anyMatch(column -> ((JdbcColumnHandle) column).getColumnName().equals(MERGE_ROW_ID))) {
            return Optional.empty();
        }
        return super.applyProjection(session, handle, projections, assignments);
    }

    /**
     * A DELETE with any condition is accepted for some table models only. For the others a condition has to compare
     * columns with constants, so a DELETE with an expression is left to Trino, which does it row by row.
     */
    @Override
    public Optional<ConnectorTableHandle> applyDelete(ConnectorSession session, ConnectorTableHandle handle)
    {
        if (handle instanceof JdbcTableHandle table &&
                table.isNamedRelation() &&
                !table.getConstraintExpressions().isEmpty() &&
                !(jdbcClient.getTableProperties(session, table).get(KEY_TYPE_PROPERTY) instanceof KeyType keyType && dialect.supportsDeleteWithExpressions(keyType))) {
            return Optional.empty();
        }
        return super.applyDelete(session, handle);
    }

    @Override
    public Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
            ConnectorSession session,
            ConnectorTableHandle table,
            List<AggregateFunction> aggregates,
            Map<String, ColumnHandle> assignments,
            List<List<ColumnHandle>> groupingSets)
    {
        if (!isConvertAvgToSumCount(session) || aggregates.stream().noneMatch(OlapJdbcMetadata::isDecimalAverage)) {
            return super.applyAggregation(session, table, aggregates, assignments, groupingSets);
        }

        // every average becomes two aggregates; all others keep their place
        List<AggregateFunction> remoteAggregates = new ArrayList<>();
        for (AggregateFunction aggregate : aggregates) {
            if (isDecimalAverage(aggregate)) {
                DecimalType type = (DecimalType) aggregate.getOutputType();
                remoteAggregates.add(new AggregateFunction("sum", createDecimalType(MAX_PRECISION, type.getScale()), aggregate.getArguments(), ImmutableList.of(), false, Optional.empty()));
                remoteAggregates.add(new AggregateFunction("count", BIGINT, aggregate.getArguments(), ImmutableList.of(), false, Optional.empty()));
            }
            else {
                remoteAggregates.add(aggregate);
            }
        }

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = super.applyAggregation(session, table, remoteAggregates, assignments, groupingSets);
        if (result.isEmpty()) {
            return Optional.empty();
        }

        List<ConnectorExpression> remoteProjections = result.get().getProjections();
        ImmutableList.Builder<ConnectorExpression> projections = ImmutableList.builder();
        int position = 0;
        for (AggregateFunction aggregate : aggregates) {
            if (isDecimalAverage(aggregate)) {
                DecimalType type = (DecimalType) aggregate.getOutputType();
                ConnectorExpression sum = remoteProjections.get(position++);
                ConnectorExpression count = remoteProjections.get(position++);
                // decimal(38, s) / decimal(19, 0) is a decimal(38, s), rounded half away from zero.
                // When there is no value the sum is NULL, and so is the quotient
                ConnectorExpression quotient = new Call(
                        sum.getType(),
                        DIVIDE_FUNCTION_NAME,
                        ImmutableList.of(sum, new Call(COUNT_AS_DECIMAL, CAST_FUNCTION_NAME, ImmutableList.of(count))));
                // an average is never outside the range of its values
                projections.add(new Call(type, CAST_FUNCTION_NAME, ImmutableList.of(quotient)));
            }
            else {
                projections.add(remoteProjections.get(position++));
            }
        }

        return Optional.of(new AggregationApplicationResult<>(
                result.get().getHandle(),
                projections.build(),
                result.get().getAssignments(),
                result.get().getGroupingColumnMapping(),
                result.get().isPrecalculateStatistics()));
    }

    private static boolean isDecimalAverage(AggregateFunction aggregate)
    {
        return aggregate.getFunctionName().equals("avg") &&
                aggregate.getOutputType() instanceof DecimalType &&
                aggregate.getArguments().size() == 1 &&
                aggregate.getArguments().getFirst() instanceof Variable &&
                aggregate.getArguments().getFirst().getType().equals(aggregate.getOutputType()) &&
                !aggregate.isDistinct() &&
                aggregate.getFilter().isEmpty() &&
                aggregate.getSortItems().isEmpty();
    }
}
