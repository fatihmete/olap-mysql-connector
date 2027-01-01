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
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.plugin.base.expression.ConnectorExpressionRule;
import io.trino.plugin.jdbc.QueryParameter;
import io.trino.plugin.jdbc.expression.ParameterizedExpression;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.type.VarcharType;

import java.util.Optional;

import static io.trino.matching.Capture.newCapture;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.argument;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.call;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.expression;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.functionName;
import static io.trino.plugin.base.expression.ConnectorExpressionPatterns.type;
import static io.trino.spi.expression.StandardFunctions.LIKE_FUNCTION_NAME;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Objects.requireNonNull;

/**
 * Pushes down {@code LIKE} with a constant pattern, with or without {@code ESCAPE}.
 * <p>
 * The remote database has no {@code ESCAPE} clause: its escape character is always the backslash. The pattern
 * is therefore rewritten by the dialect into one that means the same remotely, which is only possible when it
 * is known while planning. A pattern that is not a constant, that Trino would reject, or that contains a character
 * outside the Basic Multilingual Plane is left to Trino.
 * <p>
 * Only to be used where remote strings are case-sensitive, as Trino's {@code LIKE} is.
 */
public class RewriteOlapLike
        implements ConnectorExpressionRule<Call, ParameterizedExpression>
{
    private static final Capture<ConnectorExpression> LIKE_VALUE = newCapture();
    private static final Capture<Constant> LIKE_PATTERN = newCapture();
    private static final Pattern<Call> PATTERN = call()
            .with(functionName().equalTo(LIKE_FUNCTION_NAME))
            .with(type().equalTo(BOOLEAN))
            .matching(call -> call.getArguments().size() == 2 || call.getArguments().size() == 3)
            .with(argument(0).matching(expression().capturedAs(LIKE_VALUE).with(type().matching(VarcharType.class::isInstance))))
            .with(argument(1).matching(Pattern.typeOf(Constant.class).capturedAs(LIKE_PATTERN).with(type().matching(VarcharType.class::isInstance))));

    private final OlapDialect dialect;

    public RewriteOlapLike(OlapDialect dialect)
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
        if (!(captures.get(LIKE_PATTERN).getValue() instanceof Slice pattern)) {
            // a NULL pattern
            return Optional.empty();
        }
        Optional<Integer> escape = Optional.empty();
        if (call.getArguments().size() == 3) {
            if (!(call.getArguments().get(2) instanceof Constant constant) || !(constant.getType() instanceof VarcharType) || !(constant.getValue() instanceof Slice slice)) {
                return Optional.empty();
            }
            String escapeString = slice.toStringUtf8();
            if (escapeString.codePointCount(0, escapeString.length()) != 1) {
                // Trino fails the query
                return Optional.empty();
            }
            escape = Optional.of(escapeString.codePointAt(0));
        }
        if (pattern.toStringUtf8().codePoints().anyMatch(Character::isSupplementaryCodePoint) || escape.filter(Character::isSupplementaryCodePoint).isPresent()) {
            // Trino's own LIKE is not consistent with itself for such a character between wildcards: in Trino 484
            // 'a😀c' LIKE '_😀_' is true for a row of a table but false for a constant. These are left to Trino
            return Optional.empty();
        }
        Optional<String> remotePattern = dialect.likePattern(pattern.toStringUtf8(), escape);
        if (remotePattern.isEmpty()) {
            return Optional.empty();
        }
        Optional<ParameterizedExpression> value = context.defaultRewrite(captures.get(LIKE_VALUE));
        if (value.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new ParameterizedExpression(
                "(%s) LIKE ?".formatted(value.get().expression()),
                ImmutableList.<QueryParameter>builder()
                        .addAll(value.get().parameters())
                        .add(new QueryParameter(VARCHAR, Optional.of(Slices.utf8Slice(remotePattern.get()))))
                        .build()));
    }
}
