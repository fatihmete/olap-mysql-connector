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
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.plugin.jdbc.expression.AbstractRewriteCast;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.sql.Types;
import java.util.List;
import java.util.Optional;
import java.util.function.BiFunction;

import static java.util.Objects.requireNonNull;

/**
 * Pushes down casts that cannot change a value: widening an integer and widening a varchar.
 * <p>
 * Trino inserts such casts whenever two columns of different width meet, e.g. {@code sum(int_column)} or a join
 * between {@code varchar(20)} and {@code varchar(30)} keys. Without this rule they would keep the aggregation
 * or the join in Trino.
 */
public class RewriteOlapCast
        extends AbstractRewriteCast
{
    // ordered from narrowest to widest
    private static final List<Integer> INTEGER_TYPES = ImmutableList.of(Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT);
    private static final List<Integer> STRING_TYPES = ImmutableList.of(Types.CHAR, Types.VARCHAR, Types.NVARCHAR, Types.LONGVARCHAR, Types.LONGNVARCHAR);

    private final OlapDialect dialect;

    public RewriteOlapCast(OlapDialect dialect, BiFunction<ConnectorSession, Type, String> jdbcTypeProvider)
    {
        super(jdbcTypeProvider);
        this.dialect = requireNonNull(dialect, "dialect is null");
    }

    @Override
    protected Optional<JdbcTypeHandle> toJdbcTypeHandle(JdbcTypeHandle sourceType, Type targetType)
    {
        if (targetType instanceof VarcharType varcharType) {
            if (!isString(sourceType)) {
                return Optional.empty();
            }
            if (varcharType.isUnbounded()) {
                return Optional.of(new JdbcTypeHandle(Types.VARCHAR, Optional.of("varchar"), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()));
            }
            int sourceLength = sourceType.columnSize().orElse(0);
            if (sourceLength <= 0 || sourceLength > varcharType.getBoundedLength()) {
                // narrowing truncates in Trino
                return Optional.empty();
            }
            return Optional.of(new JdbcTypeHandle(Types.VARCHAR, Optional.of("varchar"), Optional.of(varcharType.getBoundedLength()), Optional.empty(), Optional.empty(), Optional.empty()));
        }

        int targetJdbcType = switch (targetType) {
            case SmallintType _ -> Types.SMALLINT;
            case IntegerType _ -> Types.INTEGER;
            case BigintType _ -> Types.BIGINT;
            default -> Types.NULL;
        };
        if (targetJdbcType == Types.NULL || dialect.isBoolean(sourceType) || dialect.isLargeInt(sourceType)) {
            return Optional.empty();
        }
        int sourceRank = INTEGER_TYPES.indexOf(sourceType.jdbcType());
        if (sourceRank < 0 || sourceRank > INTEGER_TYPES.indexOf(targetJdbcType)) {
            // narrowing fails on overflow in Trino
            return Optional.empty();
        }
        return Optional.of(new JdbcTypeHandle(targetJdbcType, Optional.of(targetType.getBaseName()), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()));
    }

    @Override
    protected String buildCast(Type sourceType, Type targetType, String expression, String castType)
    {
        if (targetType instanceof VarcharType) {
            // remote strings carry no length semantics, so the value is already what the cast would return
            return expression;
        }
        return "CAST(%s AS %s)".formatted(expression, castType);
    }

    static boolean isString(JdbcTypeHandle typeHandle)
    {
        return STRING_TYPES.contains(typeHandle.jdbcType()) && !typeHandle.jdbcTypeName().map(name -> name.equalsIgnoreCase("json")).orElse(false);
    }
}
