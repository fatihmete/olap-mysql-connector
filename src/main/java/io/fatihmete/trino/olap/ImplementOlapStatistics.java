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
import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.plugin.base.aggregation.AggregateFunctionRule;
import io.trino.plugin.jdbc.JdbcExpression;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.expression.ParameterizedExpression;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.expression.Variable;
import io.trino.spi.type.Type;

import java.sql.Types;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static io.trino.matching.Capture.newCapture;
import static io.trino.plugin.base.aggregation.AggregateFunctionPatterns.basicAggregation;
import static io.trino.plugin.base.aggregation.AggregateFunctionPatterns.functionName;
import static io.trino.plugin.base.aggregation.AggregateFunctionPatterns.singleArgument;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.type;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.variable;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static java.util.Objects.requireNonNull;

/**
 * Implements {@code stddev_pop}, {@code stddev_samp}, {@code var_pop} and {@code var_samp} over integers, and
 * the alternative names {@code stddev} and {@code variance} of the sample functions over integers and doubles.
 * <p>
 * Trino has these functions for {@code bigint} and {@code double}; narrower integers are widened to
 * {@code bigint} first. Its {@code bigint} version converts every value to a double and then computes exactly as
 * the {@code double} version does, so the remote function is given the value as a double as well.
 */
public class ImplementOlapStatistics
        implements AggregateFunctionRule<JdbcExpression, ParameterizedExpression>
{
    private static final Capture<Variable> ARGUMENT = newCapture();

    private final OlapDialect dialect;
    private final String functionName;
    private final String remoteFunctionName;
    private final Type argumentType;

    /**
     * @param functionName the name Trino calls the function by, which is the one the query used
     * @param argumentType bigint or double
     */
    public ImplementOlapStatistics(OlapDialect dialect, String functionName, String remoteFunctionName, Type argumentType)
    {
        this.dialect = requireNonNull(dialect, "dialect is null");
        this.functionName = requireNonNull(functionName, "functionName is null");
        this.remoteFunctionName = requireNonNull(remoteFunctionName, "remoteFunctionName is null");
        checkArgument(argumentType == BIGINT || argumentType == DOUBLE, "Unsupported argument type: %s", argumentType);
        this.argumentType = argumentType;
    }

    @Override
    public Pattern<AggregateFunction> getPattern()
    {
        return basicAggregation()
                .with(functionName().equalTo(functionName))
                .with(singleArgument().matching(
                        variable()
                                .with(type().matching(type -> type == argumentType))
                                .capturedAs(ARGUMENT)));
    }

    @Override
    public Optional<JdbcExpression> rewrite(AggregateFunction aggregateFunction, Captures captures, AggregateFunctionRule.RewriteContext<ParameterizedExpression> context)
    {
        Variable argument = captures.get(ARGUMENT);
        verify(aggregateFunction.getOutputType() == DOUBLE);

        ParameterizedExpression rewrittenArgument = context.rewriteExpression(argument).orElseThrow();
        // the dialect may repeat the argument, which is a column and has no parameters
        verify(rewrittenArgument.parameters().isEmpty(), "Unexpected parameters: %s", rewrittenArgument);
        String value = argumentType == BIGINT ? "CAST(%s AS DOUBLE)".formatted(rewrittenArgument.expression()) : rewrittenArgument.expression();
        return Optional.of(new JdbcExpression(
                remoteFunctionName.endsWith("_samp") ? dialect.sampleStatistic(remoteFunctionName, value) : "%s(%s)".formatted(remoteFunctionName, value),
                ImmutableList.of(),
                new JdbcTypeHandle(Types.DOUBLE, Optional.of("double"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty())));
    }
}
