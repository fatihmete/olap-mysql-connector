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
import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.fatihmete.trino.olap.OlapTableProperties.KeyType;
import io.trino.matching.Captures;
import io.trino.plugin.base.aggregation.AggregateFunctionRewriter;
import io.trino.plugin.base.aggregation.AggregateFunctionRule;
import io.trino.plugin.base.aggregation.AggregateFunctionRule.RewriteContext;
import io.trino.plugin.base.expression.ConnectorExpressionRewriter;
import io.trino.plugin.base.mapping.IdentifierMapping;
import io.trino.plugin.base.projection.ProjectFunctionRewriter;
import io.trino.plugin.base.projection.ProjectFunctionRule;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.ColumnMapping;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.DoubleReadFunction;
import io.trino.plugin.jdbc.DoubleWriteFunction;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcExpression;
import io.trino.plugin.jdbc.JdbcJoinCondition;
import io.trino.plugin.jdbc.JdbcMergeTableHandle;
import io.trino.plugin.jdbc.JdbcOutputTableHandle;
import io.trino.plugin.jdbc.JdbcSortItem;
import io.trino.plugin.jdbc.JdbcStatisticsConfig;
import io.trino.plugin.jdbc.JdbcTableHandle;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.LongReadFunction;
import io.trino.plugin.jdbc.LongWriteFunction;
import io.trino.plugin.jdbc.ObjectReadFunction;
import io.trino.plugin.jdbc.PredicatePushdownController;
import io.trino.plugin.jdbc.QueryBuilder;
import io.trino.plugin.jdbc.RemoteTableName;
import io.trino.plugin.jdbc.WriteMapping;
import io.trino.plugin.jdbc.aggregation.ImplementAvgFloatingPoint;
import io.trino.plugin.jdbc.aggregation.ImplementCount;
import io.trino.plugin.jdbc.aggregation.ImplementCountAll;
import io.trino.plugin.jdbc.aggregation.ImplementCountDistinct;
import io.trino.plugin.jdbc.aggregation.ImplementMinMax;
import io.trino.plugin.jdbc.aggregation.ImplementStddevPop;
import io.trino.plugin.jdbc.aggregation.ImplementVariancePop;
import io.trino.plugin.jdbc.expression.JdbcConnectorExpressionRewriterBuilder;
import io.trino.plugin.jdbc.expression.ParameterizedExpression;
import io.trino.plugin.jdbc.logging.RemoteQueryModifier;
import io.trino.plugin.mysql.MySqlClient;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ColumnPosition;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.JoinCondition;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.Int128;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarcharType;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static io.fatihmete.trino.olap.OlapTableProperties.KEYS_PROPERTY;
import static io.fatihmete.trino.olap.OlapTableProperties.KEY_TYPE_PROPERTY;
import static io.trino.plugin.jdbc.CaseSensitivity.CASE_INSENSITIVE;
import static io.trino.plugin.jdbc.CaseSensitivity.CASE_SENSITIVE;
import static io.trino.plugin.jdbc.JdbcErrorCode.JDBC_ERROR;
import static io.trino.plugin.jdbc.PredicatePushdownController.CASE_INSENSITIVE_CHARACTER_PUSHDOWN;
import static io.trino.plugin.jdbc.PredicatePushdownController.DISABLE_PUSHDOWN;
import static io.trino.plugin.jdbc.PredicatePushdownController.FULL_PUSHDOWN;
import static io.trino.plugin.jdbc.StandardColumnMappings.booleanColumnMapping;
import static io.trino.plugin.jdbc.StandardColumnMappings.booleanWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.longDecimalWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.longTimestampWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.timestampWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.varbinaryWriteFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.varcharReadFunction;
import static io.trino.plugin.jdbc.StandardColumnMappings.varcharWriteFunction;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.Decimals.MAX_PRECISION;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TimestampType.MAX_SHORT_PRECISION;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.math.RoundingMode.UNNECESSARY;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.joining;

/**
 * JDBC client for OLAP databases that speak the MySQL protocol.
 * <p>
 * It extends the unmodified Trino {@link MySqlClient} and overrides only what differs,
 * delegating everything specific to one database to an {@link OlapDialect}.
 */
public class OlapMySqlClient
        extends MySqlClient
{
    // Marks a remote expression whose value may exceed decimal(38, s), so it has to be range-checked when read
    private static final String CHECKED_DECIMAL_TYPE_NAME = "olap_checked_decimal";
    // Placeholder in a column definition for the aggregate function of an AGGREGATE key table
    private static final String AGGREGATE_FUNCTION_PLACEHOLDER = " /*aggregate*/";
    // Placeholder in a column definition for the nullability of a nullable column, which a key may have to override
    private static final String NULLABLE_PLACEHOLDER = " /*nullable*/";

    // Column sizes from here on are those of types without a declared length (Doris reports 2147483643 for STRING)
    private static final int UNBOUNDED_STRING_SIZE = 1 << 30;

    private final OlapDialect dialect;

    // one idle daemon thread for all catalogs; it only runs after a failed Stream Load insert
    private static final ScheduledExecutorService STREAM_LOAD_CLEANUP_EXECUTOR = newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "olap-stream-load-cleanup");
        thread.setDaemon(true);
        return thread;
    });

    // Where NaN compares as the largest number, "x > 1" also selects NaN, which it does not in Trino.
    // "x > 1 AND x <= Infinity" selects the same rows in both
    private static final PredicatePushdownController PUSH_DOWN_WITHOUT_NAN = (session, domain) -> {
        PredicatePushdownController.DomainPushdownResult result = FULL_PUSHDOWN.apply(session, withoutNan(domain));
        return new PredicatePushdownController.DomainPushdownResult(
                result.getPushedDown(),
                result.getRemainingFilter().isAll() ? result.getRemainingFilter() : domain);
    };

    private final LongWriteFunction realWriteFunction;
    private final DoubleWriteFunction doubleWriteFunction;
    private final boolean caseSensitiveStrings;
    private final boolean streamLoad;
    private final StreamLoadHttpClient streamLoadHttpClient;
    private final StreamLoadCommitter streamLoadCommitter;
    private final boolean statisticsEnabled;
    private final ConnectorExpressionRewriter<ParameterizedExpression> connectorExpressionRewriter;
    private final AggregateFunctionRewriter<JdbcExpression, ?> aggregateFunctionRewriter;
    private final ProjectFunctionRewriter<JdbcExpression, ParameterizedExpression> projectFunctionRewriter;

    @Inject
    public OlapMySqlClient(
            BaseJdbcConfig config,
            JdbcStatisticsConfig statisticsConfig,
            ConnectionFactory connectionFactory,
            QueryBuilder queryBuilder,
            TypeManager typeManager,
            IdentifierMapping identifierMapping,
            RemoteQueryModifier queryModifier,
            OlapMySqlConfig olapConfig,
            OlapStreamLoadConfig streamLoadConfig,
            StreamLoadHttpClient streamLoadHttpClient,
            StreamLoadCommitter streamLoadCommitter,
            OlapDialect dialect)
    {
        super(config, statisticsConfig, connectionFactory, queryBuilder, typeManager, identifierMapping, queryModifier);
        this.dialect = requireNonNull(dialect, "dialect is null");
        this.caseSensitiveStrings = olapConfig.isCaseSensitiveStrings();
        this.realWriteFunction = realWriteFunction(dialect.supportsNonFiniteNumbersInSql());
        this.doubleWriteFunction = doubleWriteFunction(dialect.supportsNonFiniteNumbersInSql());
        this.streamLoad = streamLoadConfig.getInsertMode() == OlapInsertMode.STREAM_LOAD;
        this.streamLoadHttpClient = requireNonNull(streamLoadHttpClient, "streamLoadHttpClient is null");
        this.streamLoadCommitter = requireNonNull(streamLoadCommitter, "streamLoadCommitter is null");
        this.statisticsEnabled = statisticsConfig.isEnabled();

        JdbcConnectorExpressionRewriterBuilder rewriterBuilder = JdbcConnectorExpressionRewriterBuilder.newBuilder()
                .addStandardRules(this::quoted)
                .add(new RewriteOlapExactExpression(dialect, caseSensitiveStrings))
                // No "real" on the list; pushdown on REAL is disabled also in toColumnMapping.
                // "double" only where the remote database compares NaN as Trino does
                .withTypeClass("numeric_type", dialect.comparesNanLikeTrino()
                        ? ImmutableSet.of("tinyint", "smallint", "integer", "bigint", "decimal", "double")
                        : ImmutableSet.of("tinyint", "smallint", "integer", "bigint", "decimal"))
                .map("$equal(left: numeric_type, right: numeric_type)").to("left = right")
                .map("$not_equal(left: numeric_type, right: numeric_type)").to("left <> right")
                .map("$less_than(left: numeric_type, right: numeric_type)").to("left < right")
                .map("$less_than_or_equal(left: numeric_type, right: numeric_type)").to("left <= right")
                .map("$greater_than(left: numeric_type, right: numeric_type)").to("left > right")
                .map("$greater_than_or_equal(left: numeric_type, right: numeric_type)").to("left >= right")
                // A test for NULL of an expression that is itself evaluated remotely, exactly and as a whole.
                // The remote database follows the same three-valued logic as Trino
                .map("$not($is_null(value))").to("value IS NOT NULL")
                .map("$is_null(value)").to("value IS NULL");
        if (!dialect.comparesNanLikeTrino()) {
            rewriterBuilder.add(new RewriteOlapDoubleComparison());
        }
        if (caseSensitiveStrings) {
            // Remote strings compare like Trino varchar: by code point, case-sensitive and without padding.
            // LIKE with a constant pattern is rewritten for the remote escaping rules
            rewriterBuilder
                    .add(new RewriteOlapLike(dialect))
                    // NOT is only ever applied to something that is evaluated remotely exactly: a rule rewrites an
                    // expression as a whole or not at all, and no rule here produces a mere pre-filter. Predicates that
                    // are pushed down as a pre-filter and re-checked by Trino are domains of columns, handled by the
                    // pushdown controllers of toColumnMapping, and never reach this rewriter
                    .add(new RewriteOlapNot(dialect))
                    .withTypeClass("string_type", ImmutableSet.of("varchar"))
                    .map("$equal(left: string_type, right: string_type)").to("left = right")
                    .map("$not_equal(left: string_type, right: string_type)").to("left <> right")
                    .map("$less_than(left: string_type, right: string_type)").to("left < right")
                    .map("$less_than_or_equal(left: string_type, right: string_type)").to("left <= right")
                    .map("$greater_than(left: string_type, right: string_type)").to("left > right")
                    .map("$greater_than_or_equal(left: string_type, right: string_type)").to("left >= right");
        }
        this.connectorExpressionRewriter = rewriterBuilder.build();

        this.projectFunctionRewriter = new ProjectFunctionRewriter<>(
                this.connectorExpressionRewriter,
                ImmutableSet.<ProjectFunctionRule<JdbcExpression, ParameterizedExpression>>builder()
                        .add(new RewriteOlapCast(dialect, (session, type) -> toWriteMapping(session, type).getDataType()))
                        .add(new RewriteOlapExactExpression.Projection())
                        .build());

        JdbcTypeHandle bigintTypeHandle = new JdbcTypeHandle(Types.BIGINT, Optional.of("bigint"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        ImmutableSet.Builder<AggregateFunctionRule<JdbcExpression, ParameterizedExpression>> aggregateRules =
                ImmutableSet.<AggregateFunctionRule<JdbcExpression, ParameterizedExpression>>builder()
                        .add(new ImplementCountAll(bigintTypeHandle))
                        .add(new ImplementCount(bigintTypeHandle))
                        .add(new ImplementCountDistinct(bigintTypeHandle, caseSensitiveStrings))
                        .add(new ImplementMinMax(caseSensitiveStrings)
                        {
                            @Override
                            public Optional<JdbcExpression> rewrite(AggregateFunction aggregateFunction, Captures captures, RewriteContext<ParameterizedExpression> context)
                            {
                                // StarRocks returns the largest finite number for max over negative infinities
                                if (aggregateFunction.getOutputType() == REAL || aggregateFunction.getOutputType() == DOUBLE) {
                                    return Optional.empty();
                                }
                                return super.rewrite(aggregateFunction, captures, context);
                            }
                        })
                        .add(new ImplementOlapSum(dialect))
                        .add(new ImplementAvgFloatingPoint())
                        .add(new ImplementOlapAvgBigint(dialect))
                        // avg(decimal) is not pushed down: the remote division rounds to an intermediate scale first,
                        // which can differ from Trino's result in the last digit
                        .add(new ImplementStddevPop())
                        .add(new ImplementVariancePop())
                        .add(new ImplementOlapStatistics(dialect, "stddev_pop", "stddev_pop", BIGINT))
                        .add(new ImplementOlapStatistics(dialect, "var_pop", "var_pop", BIGINT));
        for (Type argumentType : List.of(BIGINT, DOUBLE)) {
            aggregateRules
                    .add(new ImplementOlapStatistics(dialect, "stddev_samp", "stddev_samp", argumentType))
                    .add(new ImplementOlapStatistics(dialect, "var_samp", "var_samp", argumentType))
                    // a query that says stddev or variance reaches the connector under that name
                    .add(new ImplementOlapStatistics(dialect, "stddev", "stddev_samp", argumentType))
                    .add(new ImplementOlapStatistics(dialect, "variance", "var_samp", argumentType));
        }
        this.aggregateFunctionRewriter = new AggregateFunctionRewriter<>(this.connectorExpressionRewriter, aggregateRules.build());
    }

    /**
     * The same domain in a form that does not select NaN where NaN compares as the largest number: ranges without an
     * upper bound end at infinity. IS NOT NULL is not a comparison and keeps selecting NaN.
     */
    static Domain withoutNan(Domain domain)
    {
        if (domain.getValues().isAll() || domain.getValues().isNone()) {
            return domain;
        }
        ImmutableList.Builder<Range> ranges = ImmutableList.builder();
        for (Range range : domain.getValues().getRanges().getOrderedRanges()) {
            if (!range.isHighUnbounded()) {
                ranges.add(range);
            }
            else if (!range.isLowInclusive() && range.getLowBoundedValue().equals(Double.POSITIVE_INFINITY)) {
                // nothing is greater than infinity
            }
            else {
                ranges.add(Range.range(DOUBLE, range.getLowBoundedValue(), range.isLowInclusive(), Double.POSITIVE_INFINITY, true));
            }
        }
        return Domain.create(ValueSet.copyOfRanges(DOUBLE, ranges.build()), domain.isNullAllowed());
    }

    static JdbcTypeHandle checkedDecimalTypeHandle(int scale)
    {
        return new JdbcTypeHandle(Types.DECIMAL, Optional.of(CHECKED_DECIMAL_TYPE_NAME), Optional.of(MAX_PRECISION), Optional.of(scale), Optional.empty(), Optional.empty());
    }

    @Override
    public Optional<ParameterizedExpression> convertPredicate(ConnectorSession session, ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        return connectorExpressionRewriter.rewrite(session, expression, assignments);
    }

    @Override
    public Optional<JdbcExpression> convertProjection(ConnectorSession session, JdbcTableHandle handle, ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        return projectFunctionRewriter.rewrite(session, handle, expression, assignments);
    }

    @Override
    public Optional<JdbcExpression> implementAggregation(ConnectorSession session, AggregateFunction aggregate, Map<String, ColumnHandle> assignments)
    {
        return aggregateFunctionRewriter.rewrite(session, aggregate, assignments);
    }

    @Override
    public boolean supportsAggregationPushdown(ConnectorSession session, JdbcTableHandle table, List<AggregateFunction> aggregates, Map<String, ColumnHandle> assignments, List<List<ColumnHandle>> groupingSets)
    {
        if (caseSensitiveStrings) {
            return true;
        }
        return preventTextualTypeAggregationPushdown(groupingSets);
    }

    @Override
    protected boolean filterRemoteSchema(String schemaName)
    {
        if (dialect.systemSchemas().contains(schemaName.toLowerCase(ENGLISH))) {
            return false;
        }
        return super.filterRemoteSchema(schemaName);
    }

    /**
     * The columns of a query result, for the {@code query} table function. The remote database describes them
     * less exactly than the columns of a table:
     * <ul>
     * <li>a decimal is reported with a precision that is too large, which would turn every {@code decimal(38, s)},
     * such as the sum of a decimal, into a type without a fixed precision;
     * <li>a 128-bit integer is reported as {@code CHAR} with a length that is shorter than its values, so the
     * length is not used.
     * </ul>
     */
    @Override
    protected List<JdbcColumnHandle> getColumns(ConnectorSession session, Connection connection, ResultSetMetaData metadata)
            throws SQLException
    {
        ImmutableList.Builder<JdbcColumnHandle> columns = ImmutableList.builder();
        for (int column = 1; column <= metadata.getColumnCount(); column++) {
            String name = metadata.getColumnLabel(column);
            int jdbcType = metadata.getColumnType(column);
            int precision = metadata.getPrecision(column);
            if (jdbcType == Types.DECIMAL || jdbcType == Types.NUMERIC) {
                // never below the scale, whatever is reported
                precision = Math.max(precision - dialect.resultSetDecimalPrecisionExcess(), Math.max(1, metadata.getScale(column)));
            }
            else if (jdbcType == Types.CHAR) {
                precision = 0;
            }
            boolean widened = jdbcType == Types.DECIMAL && precision > MAX_PRECISION && metadata.getScale(column) <= MAX_PRECISION && dialect.widensDecimalsBeyondTrino();
            JdbcTypeHandle typeHandle = widened ? checkedDecimalTypeHandle(metadata.getScale(column)) : new JdbcTypeHandle(
                    jdbcType,
                    Optional.ofNullable(metadata.getColumnTypeName(column)),
                    Optional.of(precision),
                    Optional.of(metadata.getScale(column)),
                    Optional.empty(),
                    Optional.of(metadata.isCaseSensitive(column) ? CASE_SENSITIVE : CASE_INSENSITIVE));
            Type type = toColumnMapping(session, connection, typeHandle)
                    .orElseThrow(() -> new TrinoException(NOT_SUPPORTED, "Unsupported type: %s of column: %s".formatted(typeHandle, name)))
                    .getType();
            columns.add(new JdbcColumnHandle(name, typeHandle, type));
        }
        return columns.build();
    }

    @Override
    public Optional<ColumnMapping> toColumnMapping(ConnectorSession session, Connection connection, JdbcTypeHandle typeHandle)
    {
        String jdbcTypeName = typeHandle.jdbcTypeName()
                .orElseThrow(() -> new TrinoException(JDBC_ERROR, "Type name is missing: " + typeHandle))
                .toLowerCase(ENGLISH);

        Optional<ColumnMapping> mapping = getForcedMappingToVarchar(typeHandle);
        if (mapping.isPresent()) {
            return mapping;
        }

        if (jdbcTypeName.equals(CHECKED_DECIMAL_TYPE_NAME)) {
            return Optional.of(checkedDecimalColumnMapping(createDecimalType(MAX_PRECISION, typeHandle.decimalDigits().orElse(0))));
        }
        if (dialect.isLargeInt(typeHandle)) {
            // A 128-bit integer has up to 39 digits; values that do not fit decimal(38, 0) fail the query instead of being altered
            return Optional.of(checkedDecimalColumnMapping(createDecimalType(MAX_PRECISION, 0)));
        }
        if (dialect.isBoolean(typeHandle)) {
            return Optional.of(booleanColumnMapping());
        }
        switch (typeHandle.jdbcType()) {
            // as in the MySQL connector, but reading the value as sent: the driver fails on NaN and the infinities
            case Types.REAL -> {
                return Optional.of(ColumnMapping.longMapping(
                        REAL,
                        new LongReadFunction()
                        {
                            @Override
                            public boolean isNull(ResultSet resultSet, int columnIndex)
                                    throws SQLException
                            {
                                return resultSet.getBytes(columnIndex) == null;
                            }

                            @Override
                            public long readLong(ResultSet resultSet, int columnIndex)
                                    throws SQLException
                            {
                                return floatToRawIntBits((float) parseFloatingPoint(resultSet.getBytes(columnIndex), true));
                            }
                        },
                        realWriteFunction,
                        DISABLE_PUSHDOWN));
            }
            case Types.DOUBLE -> {
                return Optional.of(ColumnMapping.doubleMapping(
                        DOUBLE,
                        new DoubleReadFunction()
                        {
                            @Override
                            public boolean isNull(ResultSet resultSet, int columnIndex)
                                    throws SQLException
                            {
                                return resultSet.getBytes(columnIndex) == null;
                            }

                            @Override
                            public double readDouble(ResultSet resultSet, int columnIndex)
                                    throws SQLException
                            {
                                return parseFloatingPoint(resultSet.getBytes(columnIndex), false);
                            }
                        },
                        doubleWriteFunction,
                        dialect.comparesNanLikeTrino() ? FULL_PUSHDOWN : PUSH_DOWN_WITHOUT_NAN));
            }
            default -> {}
        }
        if (!jdbcTypeName.equals("json")) {
            switch (typeHandle.jdbcType()) {
                case Types.CHAR, Types.VARCHAR, Types.NVARCHAR, Types.LONGVARCHAR, Types.LONGNVARCHAR -> {
                    // CHAR is mapped to varchar as well: the remote database does not pad CHAR values,
                    // so Trino's char semantics (trailing spaces are insignificant) would not match
                    return Optional.of(stringColumnMapping(typeHandle.columnSize().orElse(0)));
                }
                default -> {}
            }
        }
        return super.toColumnMapping(session, connection, typeHandle);
    }

    private ColumnMapping stringColumnMapping(int columnSize)
    {
        // The remote length is in bytes, which is an upper bound for the length in characters
        VarcharType varcharType = (columnSize > 0 && columnSize < UNBOUNDED_STRING_SIZE)
                ? createVarcharType(columnSize)
                : createUnboundedVarcharType();
        PredicatePushdownController pushdownController = caseSensitiveStrings ? FULL_PUSHDOWN : CASE_INSENSITIVE_CHARACTER_PUSHDOWN;
        return ColumnMapping.sliceMapping(varcharType, varcharReadFunction(varcharType), varcharWriteFunction(), pushdownController);
    }

    private static ColumnMapping checkedDecimalColumnMapping(DecimalType decimalType)
    {
        checkArgument(!decimalType.isShort(), "Expected long decimal: %s", decimalType);
        return ColumnMapping.objectMapping(
                decimalType,
                ObjectReadFunction.of(Int128.class, (resultSet, columnIndex) -> {
                    // the driver cannot parse every 128-bit integer as a number, so parse the text
                    BigDecimal value = new BigDecimal(resultSet.getString(columnIndex));
                    try {
                        value = value.setScale(decimalType.getScale(), UNNECESSARY);
                    }
                    catch (ArithmeticException e) {
                        throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Remote value %s cannot be represented as %s", value, decimalType), e);
                    }
                    if (value.precision() > decimalType.getPrecision()) {
                        throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Remote value %s is out of range for %s", value, decimalType));
                    }
                    return Decimals.encodeScaledValue(value, decimalType.getScale());
                }),
                longDecimalWriteFunction(decimalType),
                FULL_PUSHDOWN);
    }

    @Override
    public WriteMapping toWriteMapping(ConnectorSession session, Type type)
    {
        if (type == BOOLEAN) {
            return WriteMapping.booleanMapping("boolean", booleanWriteFunction());
        }
        if (type == REAL) {
            return WriteMapping.longMapping("float", realWriteFunction);
        }
        if (type == DOUBLE) {
            return WriteMapping.doubleMapping(dialect.doubleDataType(), doubleWriteFunction);
        }
        if (type instanceof TimestampType timestampType) {
            // The remote type has at most microsecond precision
            if (timestampType.getPrecision() <= MAX_SHORT_PRECISION) {
                return WriteMapping.longMapping(dialect.timestampDataType(timestampType.getPrecision()), timestampWriteFunction(timestampType));
            }
            return WriteMapping.objectMapping(dialect.timestampDataType(MAX_SHORT_PRECISION), longTimestampWriteFunction(timestampType, MAX_SHORT_PRECISION));
        }
        if (VARBINARY.equals(type)) {
            return WriteMapping.sliceMapping(dialect.varbinaryDataType(), varbinaryWriteFunction());
        }
        if (type instanceof VarcharType varcharType) {
            OptionalInt length = varcharType.isUnbounded() ? OptionalInt.empty() : OptionalInt.of(varcharType.getBoundedLength());
            return WriteMapping.sliceMapping(dialect.varcharDataType(length), varcharWriteFunction());
        }
        if (type instanceof CharType) {
            throw new TrinoException(NOT_SUPPORTED, "Unsupported column type: " + type.getDisplayName() + ". The remote database does not pad CHAR values; use varchar instead");
        }
        WriteMapping writeMapping = super.toWriteMapping(session, type);
        String dataType = writeMapping.getDataType().toLowerCase(ENGLISH);
        if (dataType.startsWith("time(") || dataType.startsWith("timestamp(")) {
            throw new TrinoException(NOT_SUPPORTED, "Unsupported column type: " + type.getDisplayName());
        }
        return writeMapping;
    }

    @Override
    protected String getColumnDefinitionSql(ConnectorSession session, ColumnMetadata column, String columnName)
    {
        StringBuilder definition = new StringBuilder()
                .append(quoted(columnName))
                .append(" ")
                .append(toWriteMapping(session, column.getType()).getDataType())
                .append(AGGREGATE_FUNCTION_PLACEHOLDER)
                .append(column.isNullable() ? NULLABLE_PLACEHOLDER : " NOT NULL");
        column.getComment().ifPresent(comment -> definition.append(" COMMENT ").append(dialect.stringLiteral(comment)));
        return definition.toString();
    }

    @Override
    protected List<String> createTableSqls(RemoteTableName remoteTableName, List<String> columns, ConnectorTableMetadata tableMetadata)
    {
        OlapDialect.ColumnDefinitions columnDefinitions = new OlapDialect.ColumnDefinitions()
        {
            @Override
            public String get(int position, Optional<String> aggregateFunction, boolean forceNotNull)
            {
                return columns.get(position)
                        .replace(AGGREGATE_FUNCTION_PLACEHOLDER, aggregateFunction.map(function -> " " + function).orElse(""))
                        .replace(NULLABLE_PLACEHOLDER, forceNotNull ? " NOT NULL" : " NULL");
            }

            @Override
            public int count()
            {
                return columns.size();
            }
        };
        return ImmutableList.of(dialect.createTableSql(
                quoted(remoteTableName),
                tableMetadata.getColumns(),
                columnDefinitions,
                tableMetadata.getComment(),
                tableMetadata.getProperties(),
                this::quoted));
    }

    @Override
    public void addColumn(ConnectorSession session, JdbcTableHandle handle, ColumnMetadata column, ColumnPosition position)
    {
        verify(handle.getAuthorization().isEmpty(), "Unexpected authorization is required for table: %s", handle);
        RemoteTableName table = handle.asPlainTable().getRemoteTableName();
        try (Connection connection = connectionFactory.openConnection(session)) {
            verify(connection.getAutoCommit());
            String columnName = column.getName();
            verifyColumnName(connection.getMetaData(), columnName);
            String remoteColumnName = getIdentifierMapping().toRemoteColumnName(getRemoteIdentifiers(connection), columnName);
            Optional<String> remotePosition = switch (position) {
                case ColumnPosition.First _ -> Optional.of("FIRST");
                case ColumnPosition.After after -> Optional.of("AFTER " + quoted(after.columnName()));
                case ColumnPosition.Last _ -> Optional.empty();
            };
            addColumn(session, connection, table, getColumnDefinitionSql(session, column, remoteColumnName), remotePosition);
        }
        catch (SQLException e) {
            throw new TrinoException(JDBC_ERROR, e);
        }
    }

    @Override
    protected void addColumn(ConnectorSession session, Connection connection, RemoteTableName table, ColumnMetadata column)
            throws SQLException
    {
        String columnName = column.getName();
        verifyColumnName(connection.getMetaData(), columnName);
        String remoteColumnName = getIdentifierMapping().toRemoteColumnName(getRemoteIdentifiers(connection), columnName);
        addColumn(session, connection, table, getColumnDefinitionSql(session, column, remoteColumnName), Optional.empty());
    }

    private void addColumn(ConnectorSession session, Connection connection, RemoteTableName table, String columnDefinition, Optional<String> position)
            throws SQLException
    {
        String definition = columnDefinition
                .replace(AGGREGATE_FUNCTION_PLACEHOLDER, "")
                .replace(NULLABLE_PLACEHOLDER, " NULL");
        execute(session, connection, dialect.addColumnSql(quoted(table), definition, position));
        dialect.awaitSchemaChange(connection, databaseName(table), table.getTableName());
    }

    @Override
    public void dropColumn(ConnectorSession session, JdbcTableHandle handle, JdbcColumnHandle column)
    {
        super.dropColumn(session, handle, column);
        // Often done at once, but a key column, for example, takes a job that rewrites the table. Until it is finished
        // the column is still there, and the table takes no other change
        RemoteTableName table = handle.asPlainTable().getRemoteTableName();
        try (Connection connection = connectionFactory.openConnection(session)) {
            dialect.awaitSchemaChange(connection, databaseName(table), table.getTableName());
        }
        catch (SQLException e) {
            throw new TrinoException(JDBC_ERROR, e);
        }
    }

    @Override
    protected void renameTable(ConnectorSession session, Connection connection, String catalogName, String remoteSchemaName, String remoteTableName, String newRemoteSchemaName, String newRemoteTableName)
            throws SQLException
    {
        // The database name is carried either as the JDBC catalog or as the JDBC schema, depending on the caller
        String databaseName = remoteSchemaName != null ? remoteSchemaName : catalogName;
        if (newRemoteSchemaName != null && !newRemoteSchemaName.equals(databaseName)) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support renaming tables across schemas");
        }
        execute(session, connection, dialect.renameTableSql(quoted(null, databaseName, remoteTableName), quoted(newRemoteTableName)));
    }

    /**
     * The database name is carried as the JDBC catalog for tables found through metadata and as the JDBC schema for tables being created.
     */
    /**
     * The driver refuses to bind NaN and the infinities as numbers, so they are bound as text and cast remotely,
     * where the remote database can cast them.
     */
    private static LongWriteFunction realWriteFunction(boolean nonFiniteSupported)
    {
        return new LongWriteFunction()
        {
            @Override
            public String getBindExpression()
            {
                return "CAST(? AS FLOAT)";
            }

            @Override
            public void set(PreparedStatement statement, int index, long value)
                    throws SQLException
            {
                float number = intBitsToFloat(toIntExact(value));
                if (Float.isFinite(number)) {
                    statement.setFloat(index, number);
                }
                else {
                    statement.setString(index, nonFiniteText(Float.toString(number), nonFiniteSupported));
                }
            }

            @Override
            public void setNull(PreparedStatement statement, int index)
                    throws SQLException
            {
                statement.setNull(index, Types.REAL);
            }
        };
    }

    private static DoubleWriteFunction doubleWriteFunction(boolean nonFiniteSupported)
    {
        return new DoubleWriteFunction()
        {
            @Override
            public String getBindExpression()
            {
                return "CAST(? AS DOUBLE)";
            }

            @Override
            public void set(PreparedStatement statement, int index, double value)
                    throws SQLException
            {
                // Always as text: StarRocks reads a number with an exponent as a decimal first, which turns
                // values below about 1e-76 into zero, while the cast of a string is exact
                statement.setString(index, Double.isFinite(value) ? Double.toString(value) : nonFiniteText(Double.toString(value), nonFiniteSupported));
            }

            @Override
            public void setNull(PreparedStatement statement, int index)
                    throws SQLException
            {
                statement.setNull(index, Types.DOUBLE);
            }
        };
    }

    private static String nonFiniteText(String text, boolean supported)
    {
        if (!supported) {
            throw new TrinoException(NOT_SUPPORTED, "The remote database turns %s into NULL in SQL statements; it can only be written with olap.insert-mode=STREAM_LOAD".formatted(text));
        }
        return text;
    }

    /**
     * Parses the text the remote database sends for a floating point value.
     * StarRocks writes {@code nan}, {@code inf} and {@code -inf}; Doris writes {@code NaN}, {@code Infinity} and {@code -Infinity}.
     */
    static double parseFloatingPoint(byte[] value, boolean single)
    {
        // the bytes as sent: for a FLOAT column the driver parses the value even when it is asked for a string
        String text = new String(value, US_ASCII);
        return switch (text.trim().toLowerCase(ENGLISH)) {
            case "nan", "-nan", "+nan" -> Double.NaN;
            case "inf", "+inf", "infinity", "+infinity" -> Double.POSITIVE_INFINITY;
            case "-inf", "-infinity" -> Double.NEGATIVE_INFINITY;
            // a float is parsed as such, so that it is rounded once, like the driver does
            default -> single ? Float.parseFloat(text) : Double.parseDouble(text);
        };
    }

    static String databaseName(RemoteTableName table)
    {
        return table.getCatalogName().filter(name -> !name.isEmpty())
                .or(table::getSchemaName)
                .orElseThrow(() -> new IllegalArgumentException("No database name in " + table));
    }

    @Override
    public Map<String, Object> getTableProperties(ConnectorSession session, JdbcTableHandle tableHandle)
    {
        RemoteTableName remoteTableName = tableHandle.getRequiredNamedRelation().getRemoteTableName();
        String databaseName = databaseName(remoteTableName);
        try (Connection connection = connectionFactory.openConnection(session)) {
            return dialect.getTableProperties(connection, databaseName, remoteTableName.getTableName());
        }
        catch (SQLException e) {
            throw new TrinoException(JDBC_ERROR, e);
        }
    }

    @Override
    public void setTableComment(ConnectorSession session, JdbcTableHandle handle, Optional<String> comment)
    {
        execute(session, dialect.setTableCommentSql(quoted(handle.asPlainTable().getRemoteTableName()), comment.orElse("")));
    }

    /**
     * The columns that identify a row, which MERGE and row-by-row UPDATE and DELETE need: the key of a PRIMARY or UNIQUE key table.
     * The JDBC driver reports no primary keys for these databases.
     */
    @Override
    public List<JdbcColumnHandle> getPrimaryKeys(ConnectorSession session, RemoteTableName remoteTableName)
    {
        String databaseName = databaseName(remoteTableName);
        Map<String, Object> properties;
        try (Connection connection = connectionFactory.openConnection(session)) {
            properties = dialect.getTableProperties(connection, databaseName, remoteTableName.getTableName());
        }
        catch (SQLException e) {
            throw new TrinoException(JDBC_ERROR, e);
        }
        Object keyType = properties.get(KEY_TYPE_PROPERTY);
        if (keyType != KeyType.PRIMARY && keyType != KeyType.UNIQUE) {
            return ImmutableList.of();
        }
        List<JdbcColumnHandle> columns = getColumns(session, new SchemaTableName(databaseName, remoteTableName.getTableName()), remoteTableName);
        ImmutableList.Builder<JdbcColumnHandle> keys = ImmutableList.builder();
        for (Object key : (List<?>) properties.getOrDefault(KEYS_PROPERTY, ImmutableList.of())) {
            Optional<JdbcColumnHandle> column = columns.stream()
                    .filter(candidate -> candidate.getColumnName().equalsIgnoreCase((String) key))
                    .findFirst();
            if (column.isEmpty()) {
                // a key column of a type this connector does not expose: rows cannot be identified
                return ImmutableList.of();
            }
            keys.add(column.get());
        }
        return keys.build();
    }

    @Override
    public void finishInsertTable(ConnectorSession session, JdbcOutputTableHandle handle, Set<Long> pageSinkIds)
    {
        commitStreamLoads(session, handle, pageSinkIds);
        super.finishInsertTable(session, handle, pageSinkIds);
    }

    @Override
    public void commitCreateTable(ConnectorSession session, JdbcOutputTableHandle handle, Set<Long> pageSinkIds)
    {
        commitStreamLoads(session, handle, pageSinkIds);
        super.commitCreateTable(session, handle, pageSinkIds);
    }

    @Override
    public void finishMerge(ConnectorSession session, JdbcMergeTableHandle handle, Set<Long> pageSinkIds)
    {
        // MERGE writes with JDBC also in Stream Load mode, so its page sink identifiers are not load transactions
        super.finishInsertTable(session, handle.getOutputTableHandle(), pageSinkIds);
    }

    /**
     * With Stream Load, the fragments of the page sinks identify load transactions that are prepared but not yet visible.
     * Committing them here, after every writer has finished, is what makes the insert atomic.
     */
    private void commitStreamLoads(ConnectorSession session, JdbcOutputTableHandle handle, Set<Long> transactions)
    {
        if (!streamLoad || handle.getPageSinkIdColumnName().isPresent()) {
            // with a page sink identifier column the sinks have committed their loads into the temporary table
            return;
        }
        String databaseName = databaseName(handle.getRemoteTableName());
        List<String> labels = transactions.stream()
                .map(transaction -> StreamLoadPageSink.label(session.getQueryId(), transaction))
                .toList();
        streamLoadCommitter.checkNotAborted(session, databaseName, labels);
        labels.forEach(label -> streamLoadCommitter.commit(session, databaseName, label));
        // the rows of a temporary table are copied next, and rows that are not visible yet would be missing in the target
        streamLoadCommitter.awaitVisible(session, databaseName, labels, handle.getTemporaryTableName().isPresent());
    }

    @Override
    public void rollbackTemporaryTableCreation(ConnectorSession session, JdbcOutputTableHandle handle)
    {
        if (streamLoad) {
            abortStreamLoads(session, handle);
            // A writer that was in the middle of a load when the query failed prepares its transaction after this point,
            // and a writer that has finished is not told to abort. Its load ends within the load timeout.
            long timeoutSeconds = streamLoadHttpClient.timeoutSeconds();
            for (long delaySeconds : new long[] {2, 10, 30, 120, timeoutSeconds + 60}) {
                if (delaySeconds <= timeoutSeconds + 60) {
                    STREAM_LOAD_CLEANUP_EXECUTOR.schedule(() -> abortStreamLoads(session, handle), delaySeconds, SECONDS);
                }
            }
        }
        super.rollbackTemporaryTableCreation(session, handle);
    }

    /**
     * StarRocks refuses to drop a table while a load into it is committed but not visible yet, which would leave the
     * temporary table of a failed query behind for good. Nobody else uses such a table, so it is dropped with FORCE.
     * That also keeps it out of the recycle bin. The tables of users are dropped as usual.
     */
    @Override
    protected void dropTable(ConnectorSession session, RemoteTableName remoteTableName, boolean temporaryTable)
    {
        if (!temporaryTable) {
            super.dropTable(session, remoteTableName, false);
            return;
        }
        execute(session, "DROP TABLE " + quoted(remoteTableName) + " FORCE");
    }

    /**
     * Aborts the load transactions a failed query left behind. This is best effort: a transaction that cannot be aborted
     * stays invisible and is removed by the remote database when it times out.
     */
    private void abortStreamLoads(ConnectorSession session, JdbcOutputTableHandle handle)
    {
        String databaseName = databaseName(handle.getRemoteTableName());
        List<String> labels;
        try (Connection connection = connectionFactory.openConnection(session)) {
            labels = dialect.openStreamLoadLabels(connection, databaseName, StreamLoadPageSink.labelPrefix(session.getQueryId()));
        }
        catch (SQLException | RuntimeException e) {
            return;
        }
        for (String label : labels) {
            try {
                dialect.abortStreamLoad(streamLoadHttpClient, session.getIdentity(), databaseName, label);
            }
            catch (RuntimeException e) {
                // keep aborting the others
            }
        }
    }

    @Override
    public OptionalLong delete(ConnectorSession session, JdbcTableHandle handle)
    {
        if (handle.isNamedRelation() && handle.getConstraint().isAll() && handle.getConstraintExpressions().isEmpty() && handle.getLimit().isEmpty()) {
            // The remote database refuses a DELETE without a WHERE clause
            truncateTable(session, handle);
            return OptionalLong.empty();
        }
        return super.delete(session, handle);
    }

    @Override
    public boolean supportsTopN(ConnectorSession session, JdbcTableHandle handle, List<JdbcSortItem> sortOrder)
    {
        if (sortOrder.stream().anyMatch(item -> (item.column().getColumnType() == REAL || item.column().getColumnType() == DOUBLE) && !dialect.ordersNanLikeTrino(item.sortOrder()))) {
            return false;
        }
        if (caseSensitiveStrings) {
            // Remote strings are ordered by code point, like Trino varchar
            return true;
        }
        return super.supportsTopN(session, handle, sortOrder);
    }

    @Override
    protected Optional<TopNFunction> topNFunction()
    {
        return Optional.of((query, sortItems, limit) -> {
            String orderBy = sortItems.stream()
                    .map(sortItem -> {
                        // Always state the NULL ordering explicitly so that it does not depend on remote defaults
                        String ordering = switch (sortItem.sortOrder()) {
                            case ASC_NULLS_FIRST -> "ASC NULLS FIRST";
                            case ASC_NULLS_LAST -> "ASC NULLS LAST";
                            case DESC_NULLS_FIRST -> "DESC NULLS FIRST";
                            case DESC_NULLS_LAST -> "DESC NULLS LAST";
                        };
                        return format("%s %s", quoted(sortItem.column().getColumnName()), ordering);
                    })
                    .collect(joining(", "));
            return format("%s ORDER BY %s LIMIT %s", query, orderBy, limit);
        });
    }

    @Override
    protected boolean isSupportedJoinCondition(ConnectorSession session, JdbcJoinCondition joinCondition)
    {
        if (joinCondition.getOperator() == JoinCondition.Operator.IDENTICAL) {
            return false;
        }
        if (!dialect.comparesNanLikeTrino() && Stream.of(joinCondition.getLeftColumn(), joinCondition.getRightColumn())
                .anyMatch(column -> column.getColumnType() == REAL || column.getColumnType() == DOUBLE)) {
            return false;
        }
        if (caseSensitiveStrings) {
            return Stream.of(joinCondition.getLeftColumn(), joinCondition.getRightColumn())
                    .noneMatch(column -> column.getColumnType() instanceof CharType);
        }
        return super.isSupportedJoinCondition(session, joinCondition);
    }

    @Override
    public TableStatistics getTableStatistics(ConnectorSession session, JdbcTableHandle handle)
    {
        if (!statisticsEnabled || !handle.isNamedRelation()) {
            return TableStatistics.empty();
        }
        // The MySQL statistics tables (index cardinality, histograms) do not exist remotely; only the row count is available
        RemoteTableName remoteTableName = handle.getRequiredNamedRelation().getRemoteTableName();
        String sql = "SELECT TABLE_ROWS FROM information_schema.tables WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND TABLE_TYPE = 'BASE TABLE'";
        try (Connection connection = connectionFactory.openConnection(session);
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, databaseName(remoteTableName));
            statement.setString(2, remoteTableName.getTableName());
            try (ResultSet resultSet = statement.executeQuery()) {
                if (!resultSet.next()) {
                    return TableStatistics.empty();
                }
                long rowCount = resultSet.getLong(1);
                if (resultSet.wasNull() || rowCount < 0) {
                    return TableStatistics.empty();
                }
                return TableStatistics.builder().setRowCount(Estimate.of(rowCount)).build();
            }
        }
        catch (SQLException e) {
            throw new TrinoException(JDBC_ERROR, "Failed fetching statistics for table: " + handle, e);
        }
    }
}
