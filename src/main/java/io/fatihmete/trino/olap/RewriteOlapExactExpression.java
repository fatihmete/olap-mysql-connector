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
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.plugin.base.expression.ConnectorExpressionRule;
import io.trino.plugin.base.projection.ProjectFunctionRule;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.JdbcExpression;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.QueryParameter;
import io.trino.plugin.jdbc.expression.ParameterizedExpression;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.FunctionName;
import io.trino.spi.expression.Variable;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.math.BigInteger;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.call;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.functionName;
import static io.trino.spi.expression.StandardFunctions.ADD_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.CAST_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.COALESCE_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.MODULO_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.MULTIPLY_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.SUBTRACT_FUNCTION_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static java.util.Objects.requireNonNull;

/**
 * Pushes down {@code +}, {@code -}, {@code *}, {@code %}, {@code coalesce} and casts that keep the value, over integers
 * and decimals, and {@code coalesce} over strings.
 * <p>
 * Trino fails a query when a result does not fit its type. StarRocks wraps around for integers and returns NULL for
 * decimals, without an error. An expression is therefore only pushed down when the types of its columns and the values
 * of its constants prove that no part of it can overflow: {@code quantity * price} over {@code integer} and
 * {@code decimal(12, 2)} is, {@code bigint_column + 1} is not. Division is left to Trino, which rounds differently and
 * fails on a division by zero.
 */
public class RewriteOlapExactExpression
        implements ConnectorExpressionRule<Call, ParameterizedExpression>
{
    private static final Set<FunctionName> FUNCTIONS = ImmutableSet.of(
            ADD_FUNCTION_NAME,
            SUBTRACT_FUNCTION_NAME,
            MULTIPLY_FUNCTION_NAME,
            MODULO_FUNCTION_NAME,
            COALESCE_FUNCTION_NAME,
            CAST_FUNCTION_NAME);
    private static final Pattern<Call> PATTERN = call().with(functionName().matching(FUNCTIONS::contains));

    private final OlapDialect dialect;
    private final boolean caseSensitiveStrings;

    public RewriteOlapExactExpression(OlapDialect dialect, boolean caseSensitiveStrings)
    {
        this.dialect = requireNonNull(dialect, "dialect is null");
        this.caseSensitiveStrings = caseSensitiveStrings;
    }

    @Override
    public Pattern<Call> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Optional<ParameterizedExpression> rewrite(Call call, Captures captures, RewriteContext<ParameterizedExpression> context)
    {
        if (range(call, context.getAssignments()).isEmpty() && !isString(call, context.getAssignments())) {
            return Optional.empty();
        }

        List<String> arguments = new ArrayList<>();
        ImmutableList.Builder<QueryParameter> parameters = ImmutableList.builder();
        for (ConnectorExpression argument : call.getArguments()) {
            Optional<ParameterizedExpression> rewritten = context.defaultRewrite(argument);
            if (rewritten.isEmpty()) {
                return Optional.empty();
            }
            String expression = rewritten.get().expression();
            // the remote database derives the type of a literal from its digits
            arguments.add(argument instanceof Constant && argument.getType() instanceof DecimalType ? cast(expression, argument.getType()) : expression);
            parameters.addAll(rewritten.get().parameters());
        }

        FunctionName function = call.getFunctionName();
        String expression;
        if (function.equals(COALESCE_FUNCTION_NAME)) {
            expression = "coalesce(%s)".formatted(String.join(", ", arguments));
        }
        else if (function.equals(CAST_FUNCTION_NAME)) {
            // remote strings carry no length semantics
            expression = call.getType() instanceof VarcharType ? arguments.getFirst() : cast(arguments.getFirst(), call.getType());
        }
        else {
            String operator = function.equals(ADD_FUNCTION_NAME) ? "+" : function.equals(SUBTRACT_FUNCTION_NAME) ? "-" : function.equals(MULTIPLY_FUNCTION_NAME) ? "*" : "%";
            expression = "(%s) %s (%s)".formatted(arguments.get(0), operator, arguments.get(1));
            if (call.getType() instanceof DecimalType) {
                // the remote type of a result can be wider than Trino's
                expression = cast(expression, call.getType());
            }
        }
        return Optional.of(new ParameterizedExpression(expression, parameters.build()));
    }

    private static String cast(String expression, Type type)
    {
        return "CAST(%s AS %s)".formatted(expression, type instanceof DecimalType decimal ? "DECIMAL(%s, %s)".formatted(decimal.getPrecision(), decimal.getScale()) : type == INTEGER ? "INT" : type.getBaseName());
    }

    /**
     * The values an expression can have, or empty when it is not one of the supported expressions or when it, or a
     * part of it, could overflow.
     */
    private Optional<Range> range(ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        Optional<Range> typeRange = Range.ofType(expression.getType());
        if (typeRange.isEmpty()) {
            return Optional.empty();
        }
        int scale = typeRange.get().scale();
        return switch (expression) {
            // LARGEINT is read as decimal(38, 0), but can hold more
            case Variable variable -> typeRange.filter(_ -> !dialect.isLargeInt(((JdbcColumnHandle) assignments.get(variable.getName())).getJdbcTypeHandle()));
            case Constant constant -> switch (constant.getValue()) {
                case Long value -> Optional.of(Range.of(BigInteger.valueOf(value), scale));
                case Int128 value -> Optional.of(Range.of(value.toBigInteger(), scale));
                case null, default -> Optional.empty();
            };
            case Call call -> {
                List<Range> arguments = new ArrayList<>();
                for (ConnectorExpression argument : call.getArguments()) {
                    Optional<Range> range = range(argument, assignments);
                    if (range.isEmpty()) {
                        yield Optional.empty();
                    }
                    arguments.add(range.get());
                }
                yield callRange(call, arguments, scale).filter(range -> typeRange.get().contains(range));
            }
            default -> Optional.empty();
        };
    }

    private static Optional<Range> callRange(Call call, List<Range> arguments, int scale)
    {
        FunctionName function = call.getFunctionName();
        Range first = arguments.getFirst();
        if (function.equals(CAST_FUNCTION_NAME)) {
            if (call.getArguments().getFirst().getType() instanceof DecimalType && !(call.getType() instanceof DecimalType)) {
                return Optional.empty();
            }
            return first.rescale(scale);
        }
        if (function.equals(COALESCE_FUNCTION_NAME)) {
            return Optional.of(new Range(
                    arguments.stream().map(Range::min).min(BigInteger::compareTo).orElseThrow(),
                    arguments.stream().map(Range::max).max(BigInteger::compareTo).orElseThrow(),
                    scale));
        }
        if (arguments.size() != 2) {
            return Optional.empty();
        }
        Range second = arguments.get(1);
        if (function.equals(MULTIPLY_FUNCTION_NAME)) {
            if (first.scale() + second.scale() != scale) {
                return Optional.empty();
            }
            List<BigInteger> products = List.of(
                    first.min().multiply(second.min()),
                    first.min().multiply(second.max()),
                    first.max().multiply(second.min()),
                    first.max().multiply(second.max()));
            return Optional.of(new Range(products.stream().min(BigInteger::compareTo).orElseThrow(), products.stream().max(BigInteger::compareTo).orElseThrow(), scale));
        }
        if (function.equals(MODULO_FUNCTION_NAME)) {
            // Trino fails on a zero, where the remote database returns NULL
            if (call.getType() instanceof DecimalType || !(call.getArguments().get(1) instanceof Constant) || second.min().signum() <= 0) {
                return Optional.empty();
            }
            BigInteger largest = second.max().subtract(BigInteger.ONE);
            return Optional.of(new Range(largest.negate(), largest, scale));
        }
        Optional<Range> left = first.rescale(scale);
        Optional<Range> right = second.rescale(scale);
        if (left.isEmpty() || right.isEmpty()) {
            return Optional.empty();
        }
        if (function.equals(ADD_FUNCTION_NAME)) {
            return Optional.of(new Range(left.get().min().add(right.get().min()), left.get().max().add(right.get().max()), scale));
        }
        if (function.equals(SUBTRACT_FUNCTION_NAME)) {
            return Optional.of(new Range(left.get().min().subtract(right.get().max()), left.get().max().subtract(right.get().min()), scale));
        }
        return Optional.empty();
    }

    /**
     * Whether an expression is a string that is the same remotely.
     */
    private boolean isString(ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        if (!caseSensitiveStrings || !(expression.getType() instanceof VarcharType type)) {
            return false;
        }
        return switch (expression) {
            case Variable variable -> RewriteOlapCast.isString(((JdbcColumnHandle) assignments.get(variable.getName())).getJdbcTypeHandle());
            case Constant constant -> constant.getValue() != null;
            case Call call when call.getFunctionName().equals(COALESCE_FUNCTION_NAME) -> call.getArguments().stream().allMatch(argument -> isString(argument, assignments));
            // a shorter target truncates in Trino
            case Call call when call.getFunctionName().equals(CAST_FUNCTION_NAME) -> isString(call.getArguments().getFirst(), assignments) &&
                    (type.isUnbounded() || (call.getArguments().getFirst().getType() instanceof VarcharType source && !source.isUnbounded() && source.getBoundedLength() <= type.getBoundedLength()));
            default -> false;
        };
    }

    /**
     * Unscaled values from min to max.
     */
    private record Range(BigInteger min, BigInteger max, int scale)
    {
        static Range of(BigInteger value, int scale)
        {
            return new Range(value, value, scale);
        }

        static Optional<Range> ofType(Type type)
        {
            if (type instanceof DecimalType decimal) {
                BigInteger max = BigInteger.TEN.pow(decimal.getPrecision()).subtract(BigInteger.ONE);
                return Optional.of(new Range(max.negate(), max, decimal.getScale()));
            }
            int bits = type == TINYINT ? 7 : type == SMALLINT ? 15 : type == INTEGER ? 31 : type == BIGINT ? 63 : 0;
            if (bits == 0) {
                return Optional.empty();
            }
            BigInteger limit = BigInteger.ONE.shiftLeft(bits);
            return Optional.of(new Range(limit.negate(), limit.subtract(BigInteger.ONE), 0));
        }

        Optional<Range> rescale(int newScale)
        {
            if (newScale < scale) {
                // rounds
                return Optional.empty();
            }
            BigInteger factor = BigInteger.TEN.pow(newScale - scale);
            return Optional.of(new Range(min.multiply(factor), max.multiply(factor), newScale));
        }

        boolean contains(Range other)
        {
            return scale == other.scale && min.compareTo(other.min) <= 0 && max.compareTo(other.max) >= 0;
        }
    }

    /**
     * The same expressions as a column of the remote query, which is what an aggregation over them needs.
     */
    public static class Projection
            implements ProjectFunctionRule<JdbcExpression, ParameterizedExpression>
    {
        @Override
        public Pattern<? extends ConnectorExpression> getPattern()
        {
            return PATTERN;
        }

        @Override
        public Optional<JdbcExpression> rewrite(ConnectorTableHandle handle, ConnectorExpression expression, Captures captures, RewriteContext<ParameterizedExpression> context)
        {
            return typeHandle(expression.getType())
                    .flatMap(typeHandle -> context.rewriteExpression(expression)
                            .map(rewritten -> new JdbcExpression(rewritten.expression(), rewritten.parameters(), typeHandle)));
        }

        private static Optional<JdbcTypeHandle> typeHandle(Type type)
        {
            return switch (type) {
                case DecimalType decimal -> Optional.of(typeHandle(Types.DECIMAL, "decimal", Optional.of(decimal.getPrecision()), Optional.of(decimal.getScale())));
                case VarcharType varchar -> Optional.of(typeHandle(Types.VARCHAR, "varchar", varchar.getLength(), Optional.empty()));
                // without a size it would be a boolean
                case Type _ when type == TINYINT -> Optional.of(typeHandle(Types.TINYINT, "tinyint", Optional.of(3), Optional.empty()));
                case Type _ when type == SMALLINT -> Optional.of(typeHandle(Types.SMALLINT, "smallint", Optional.empty(), Optional.empty()));
                case Type _ when type == INTEGER -> Optional.of(typeHandle(Types.INTEGER, "int", Optional.empty(), Optional.empty()));
                case Type _ when type == BIGINT -> Optional.of(typeHandle(Types.BIGINT, "bigint", Optional.empty(), Optional.empty()));
                default -> Optional.empty();
            };
        }

        private static JdbcTypeHandle typeHandle(int jdbcType, String name, Optional<Integer> size, Optional<Integer> digits)
        {
            return new JdbcTypeHandle(jdbcType, Optional.of(name), size, digits, Optional.empty(), Optional.empty());
        }
    }
}
