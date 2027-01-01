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
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.plugin.base.expression.ConnectorExpressionRule;
import io.trino.plugin.jdbc.QueryParameter;
import io.trino.plugin.jdbc.expression.ParameterizedExpression;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.FunctionName;
import io.trino.spi.expression.Variable;

import java.util.Map;
import java.util.Optional;

import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.argumentCount;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.call;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.functionName;
import static io.trino.spi.expression.StandardFunctions.EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.NOT_EQUAL_OPERATOR_FUNCTION_NAME;
import static io.trino.spi.type.DoubleType.DOUBLE;

/**
 * Pushes down comparisons of {@code double} columns with each other and with constants to a database where NaN is
 * equal to itself and larger than every other number. In Trino every comparison with NaN is false, except {@code <>}.
 * <p>
 * The result is Trino's in all cases, including NULL when either side is NULL, so it can be negated and tested for
 * NULL. A comparison of one column with constants alone does not come here: that is a domain of the column.
 */
public class RewriteOlapDoubleComparison
        implements ConnectorExpressionRule<Call, ParameterizedExpression>
{
    private static final Map<FunctionName, String> OPERATORS = ImmutableMap.<FunctionName, String>builder()
            .put(EQUAL_OPERATOR_FUNCTION_NAME, "=")
            .put(NOT_EQUAL_OPERATOR_FUNCTION_NAME, "<>")
            .put(LESS_THAN_OPERATOR_FUNCTION_NAME, "<")
            .put(LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, "<=")
            .put(GREATER_THAN_OPERATOR_FUNCTION_NAME, ">")
            .put(GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME, ">=")
            .buildOrThrow();
    private static final Pattern<Call> PATTERN = call()
            .with(functionName().matching(OPERATORS::containsKey))
            .with(argumentCount().equalTo(2))
            .matching(call -> call.getArguments().stream().allMatch(argument -> argument.getType() == DOUBLE));

    @Override
    public Pattern<Call> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Optional<ParameterizedExpression> rewrite(Call call, Captures captures, RewriteContext<ParameterizedExpression> context)
    {
        Optional<ParameterizedExpression> left = operand(call.getArguments().get(0), context);
        Optional<ParameterizedExpression> right = operand(call.getArguments().get(1), context);
        if (left.isEmpty() || right.isEmpty()) {
            return Optional.empty();
        }
        String operator = OPERATORS.get(call.getFunctionName());
        // The side that makes the remote comparison true when it is NaN. For = and <> both sides have to be NaN
        // to make a difference, so either will do
        boolean checkRight = operator.startsWith("<") && !operator.equals("<>");
        ParameterizedExpression checked = checkRight ? right.get() : left.get();
        ParameterizedExpression other = checkRight ? left.get() : right.get();
        // the test of the other side for NULL keeps the result NULL for NaN compared with NULL
        String expression = operator.equals("<>")
                ? "((%s <> %s) OR (isnan(%s) AND %s IS NOT NULL))"
                : "((%s " + operator + " %s) AND (NOT isnan(%s) OR %s IS NULL))";
        return Optional.of(new ParameterizedExpression(
                expression.formatted(left.get().expression(), right.get().expression(), checked.expression(), other.expression()),
                ImmutableList.<QueryParameter>builder()
                        .addAll(left.get().parameters())
                        .addAll(right.get().parameters())
                        .addAll(checked.parameters())
                        .addAll(other.parameters())
                        .build()));
    }

    /**
     * Columns and constants only: an operand is repeated in the result.
     */
    private static Optional<ParameterizedExpression> operand(ConnectorExpression expression, RewriteContext<ParameterizedExpression> context)
    {
        return switch (expression) {
            case Variable variable -> context.defaultRewrite(variable);
            case Constant constant when constant.getValue() instanceof Double value -> Optional.of(new ParameterizedExpression("CAST(? AS DOUBLE)", ImmutableList.of(new QueryParameter(DOUBLE, Optional.of(value)))));
            default -> Optional.empty();
        };
    }
}
