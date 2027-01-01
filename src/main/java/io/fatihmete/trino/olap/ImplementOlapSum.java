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

import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.plugin.base.aggregation.AggregateFunctionRule;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcExpression;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.expression.ParameterizedExpression;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.expression.Variable;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;

import java.sql.Types;
import java.util.Optional;

import static io.trino.matching.Capture.newCapture;
import static io.trino.plugin.base.aggregation.AggregateFunctionPatterns.functionName;
import static io.trino.plugin.base.aggregation.AggregateFunctionPatterns.hasFilter;
import static io.trino.plugin.base.aggregation.AggregateFunctionPatterns.hasSortOrder;
import static io.trino.plugin.base.aggregation.AggregateFunctionPatterns.singleArgument;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.variable;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.Decimals.MAX_PRECISION;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

/**
 * Implements {@code sum(x)}.
 * <p>
 * The remote database computes integer and decimal sums in fixed-width types and wraps around silently on overflow,
 * while Trino fails the query. The sum is therefore computed in a wider remote type and the result is range-checked
 * when it is read, so an overflow fails the query here as well.
 */
public class ImplementOlapSum
        implements AggregateFunctionRule<JdbcExpression, ParameterizedExpression>
{
    private static final Capture<Variable> ARGUMENT = newCapture();
    private static final JdbcTypeHandle BIGINT_TYPE_HANDLE = new JdbcTypeHandle(Types.BIGINT, Optional.of("bigint"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());

    private final OlapDialect dialect;

    public ImplementOlapSum(OlapDialect dialect)
    {
        this.dialect = requireNonNull(dialect, "dialect is null");
    }

    @Override
    public Pattern<AggregateFunction> getPattern()
    {
        return Pattern.typeOf(AggregateFunction.class)
                .with(hasSortOrder().equalTo(false))
                .with(hasFilter().equalTo(false))
                .with(functionName().equalTo("sum"))
                .with(singleArgument().matching(variable().capturedAs(ARGUMENT)));
    }

    @Override
    public Optional<JdbcExpression> rewrite(AggregateFunction aggregateFunction, Captures captures, RewriteContext<ParameterizedExpression> context)
    {
        Variable argument = captures.get(ARGUMENT);
        JdbcColumnHandle columnHandle = (JdbcColumnHandle) context.getAssignment(argument.getName());
        Type inputType = columnHandle.getColumnType();
        Type outputType = aggregateFunction.getOutputType();
        ParameterizedExpression rewrittenArgument = context.rewriteExpression(argument).orElseThrow();

        String sumArgument;
        JdbcTypeHandle resultTypeHandle;
        if (outputType == BIGINT && (inputType == TINYINT || inputType == SMALLINT || inputType == INTEGER || inputType == BIGINT)) {
            // reading a result that does not fit bigint fails in the JDBC driver
            sumArgument = dialect.wideIntegerSumArgument(rewrittenArgument.expression());
            resultTypeHandle = BIGINT_TYPE_HANDLE;
        }
        else if (outputType == DOUBLE && inputType == DOUBLE) {
            sumArgument = rewrittenArgument.expression();
            resultTypeHandle = columnHandle.getJdbcTypeHandle();
        }
        else if (inputType instanceof DecimalType inputDecimal &&
                outputType instanceof DecimalType outputDecimal &&
                outputDecimal.getPrecision() == MAX_PRECISION &&
                outputDecimal.getScale() == inputDecimal.getScale()) {
            boolean wide = dialect.isLargeInt(columnHandle.getJdbcTypeHandle()) || inputDecimal.getPrecision() > dialect.maxDecimalPrecisionWithSafeSum();
            if (wide) {
                Optional<String> wideArgument = dialect.wideDecimalSumArgument(rewrittenArgument.expression(), inputDecimal.getScale());
                if (wideArgument.isEmpty()) {
                    return Optional.empty();
                }
                sumArgument = wideArgument.get();
            }
            else {
                sumArgument = rewrittenArgument.expression();
            }
            resultTypeHandle = OlapMySqlClient.checkedDecimalTypeHandle(outputDecimal.getScale());
        }
        else {
            return Optional.empty();
        }

        return Optional.of(new JdbcExpression(
                format(aggregateFunction.isDistinct() ? "sum(DISTINCT %s)" : "sum(%s)", sumArgument),
                rewrittenArgument.parameters(),
                resultTypeHandle));
    }
}
