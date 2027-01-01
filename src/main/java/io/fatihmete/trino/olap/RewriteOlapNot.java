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

import com.google.common.collect.ImmutableSet;
import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.plugin.base.expression.ConnectorExpressionRule;
import io.trino.plugin.jdbc.expression.ParameterizedExpression;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.FunctionName;

import java.util.Optional;
import java.util.Set;

import static io.trino.matching.Capture.newCapture;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.argument;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.argumentCount;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.call;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.expression;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.functionName;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.type;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.IS_NULL_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.NOT_FUNCTION_NAME;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static java.util.Objects.requireNonNull;

/**
 * Pushes down {@code NOT}, except over a comparison by order of floating point numbers.
 * <p>
 * Where the remote database compares NaN as the largest number, {@link RewriteOlapDoubleComparison} gives comparisons
 * a form that can be negated, and there is no exception.
 * <p>
 * StarRocks turns {@code NOT (x < y)} into {@code x >= y}, also inside {@code AND} and {@code OR}. With NaN both
 * are false, so rows would be missing for which the predicate is true. {@code =} and {@code <>} are each other's
 * opposite with NaN as well.
 */
public class RewriteOlapNot
        implements ConnectorExpressionRule<Call, ParameterizedExpression>
{
    private static final Set<FunctionName> ORDER_COMPARISONS = ImmutableSet.of(
            LESS_THAN_OPERATOR_FUNCTION_NAME,
            LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME,
            GREATER_THAN_OPERATOR_FUNCTION_NAME,
            GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME);

    private static final Capture<ConnectorExpression> VALUE = newCapture();
    private static final Pattern<Call> PATTERN = call()
            .with(functionName().equalTo(NOT_FUNCTION_NAME))
            .with(type().equalTo(BOOLEAN))
            .with(argumentCount().equalTo(1))
            .with(argument(0).matching(expression().capturedAs(VALUE).with(type().equalTo(BOOLEAN))));

    private final OlapDialect dialect;

    public RewriteOlapNot(OlapDialect dialect)
    {
        this.dialect = requireNonNull(dialect, "dialect is null");
    }

    @Override
    public Pattern<Call> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Optional<ParameterizedExpression> rewrite(Call call, Captures captures, RewriteContext<ParameterizedExpression> context)
    {
        if (dialect.comparesNanLikeTrino() && comparesFloatingPointOrder(captures.get(VALUE))) {
            return Optional.empty();
        }
        return context.defaultRewrite(captures.get(VALUE))
                .map(value -> new ParameterizedExpression("NOT (%s)".formatted(value.expression()), value.parameters()));
    }

    private static boolean comparesFloatingPointOrder(ConnectorExpression expression)
    {
        if (!(expression instanceof Call call) || call.getFunctionName().equals(IS_NULL_FUNCTION_NAME)) {
            // NOT is not moved into a test for NULL, and whether a comparison is NULL does not depend on NaN
            return false;
        }
        if (ORDER_COMPARISONS.contains(call.getFunctionName()) && call.getArguments().stream().anyMatch(argument -> argument.getType() == DOUBLE || argument.getType() == REAL)) {
            return true;
        }
        return call.getArguments().stream().anyMatch(RewriteOlapNot::comparesFloatingPointOrder);
    }
}
