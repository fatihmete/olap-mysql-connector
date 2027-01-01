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
import io.fatihmete.trino.olap.OlapTableProperties.KeyType;
import io.trino.plugin.jdbc.JdbcTypeHandle;
import io.trino.spi.connector.ColumnMetadata;
import org.junit.jupiter.api.Test;

import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestStarRocksDialect
{
    private static final StarRocksDialect DIALECT = new StarRocksDialect();
    private static final List<ColumnMetadata> COLUMNS = ImmutableList.of(
            new ColumnMetadata("id", BIGINT),
            new ColumnMetadata("name", VARCHAR),
            new ColumnMetadata("amount", BIGINT));

    @Test
    void testVarcharLengthIsInBytes()
    {
        assertThat(DIALECT.varcharDataType(OptionalInt.empty())).isEqualTo("string");
        assertThat(DIALECT.varcharDataType(OptionalInt.of(1))).isEqualTo("varchar(4)");
        assertThat(DIALECT.varcharDataType(OptionalInt.of(262144))).isEqualTo("varchar(1048576)");
        assertThat(DIALECT.varcharDataType(OptionalInt.of(Integer.MAX_VALUE - 1))).isEqualTo("varchar(1048576)");
    }

    @Test
    void testLikePattern()
    {
        assertThat(DIALECT.likePattern("a%b_c", Optional.empty())).hasValue("a%b_c");
        assertThat(DIALECT.likePattern("", Optional.empty())).hasValue("");
        // a backslash is an ordinary character in Trino
        assertThat(DIALECT.likePattern("a\\b", Optional.empty())).hasValue("a\\\\b");
        assertThat(DIALECT.likePattern("a\\%", Optional.empty())).hasValue("a\\\\%");
        assertThat(DIALECT.likePattern("a\\", Optional.empty())).hasValue("a\\\\");
        assertThat(DIALECT.likePattern("a!%b!_c!!d%", Optional.of((int) '!'))).hasValue("a\\%b\\_c!d%");
        assertThat(DIALECT.likePattern("a\\%b\\\\c", Optional.of((int) '\\'))).hasValue("a\\%b\\\\c");
        assertThat(DIALECT.likePattern("a%%b%_", Optional.of((int) '%'))).hasValue("a\\%b\\_");
        assertThat(DIALECT.likePattern("a😀%b😀😀", Optional.of("😀".codePointAt(0)))).hasValue("a\\%b😀");
        // not valid in Trino
        assertThat(DIALECT.likePattern("a!b", Optional.of((int) '!'))).isEmpty();
        assertThat(DIALECT.likePattern("ab!", Optional.of((int) '!'))).isEmpty();
    }

    @Test
    void testTypeDetection()
    {
        assertThat(DIALECT.isLargeInt(typeHandle(Types.BIGINT, "BIGINT UNSIGNED", 39))).isTrue();
        assertThat(DIALECT.isLargeInt(typeHandle(Types.BIGINT, "BIGINT", 19))).isFalse();
        assertThat(DIALECT.isBoolean(typeHandle(Types.TINYINT, "TINYINT", 0))).isTrue();
        assertThat(DIALECT.isBoolean(typeHandle(Types.TINYINT, "TINYINT", 3))).isFalse();
    }

    @Test
    void testStringLiteral()
    {
        assertThat(DIALECT.stringLiteral("it's a \\ \"x\"")).isEqualTo("'it\\'s a \\\\ \"x\"'");
    }

    @Test
    void testMinimalCreateTable()
    {
        assertThat(createTable(ImmutableMap.of(), Optional.empty()))
                .isEqualTo("CREATE TABLE `db`.`t` (`id` bigint NULL, `name` string NULL, `amount` bigint NULL)");
    }

    @Test
    void testFullCreateTable()
    {
        Map<String, Object> properties = ImmutableMap.<String, Object>builder()
                .put("key_type", KeyType.AGGREGATE)
                .put("keys", ImmutableList.of("ID", "name"))
                .put("distributed_by", ImmutableList.of("id"))
                .put("buckets", 8)
                .put("partitioned_by", ImmutableList.of("name", "date_trunc('day', created)"))
                .put("replication_num", 3)
                .put("aggregations", ImmutableMap.of("amount", "sum"))
                .put("properties", ImmutableMap.of("compression", "ZSTD"))
                .buildOrThrow();
        assertThat(createTable(properties, Optional.of("it's")))
                .isEqualTo("CREATE TABLE `db`.`t` (`id` bigint NULL, `name` string NULL, `amount` bigint SUM NULL) " +
                        "AGGREGATE KEY (`id`, `name`) " +
                        "COMMENT 'it\\'s' " +
                        "PARTITION BY `name`, date_trunc('day', created) " +
                        "DISTRIBUTED BY HASH (`id`) BUCKETS 8 " +
                        "PROPERTIES ('replication_num' = '3', 'compression' = 'ZSTD')");
    }

    @Test
    void testPrimaryKeyColumnsAreNotNull()
    {
        assertThat(createTable(ImmutableMap.of("key_type", KeyType.PRIMARY, "keys", ImmutableList.of("id")), Optional.empty()))
                .isEqualTo("CREATE TABLE `db`.`t` (`id` bigint NOT NULL, `name` string NULL, `amount` bigint NULL) PRIMARY KEY (`id`)");
    }

    @Test
    void testKeysMustBeLeadingColumns()
    {
        assertThatThrownBy(() -> createTable(ImmutableMap.of("keys", ImmutableList.of("name")), Optional.empty()))
                .hasMessageContaining("Key columns must be the leading columns of the table");
        assertThatThrownBy(() -> createTable(ImmutableMap.of("keys", ImmutableList.of("id", "amount")), Optional.empty()))
                .hasMessageContaining("expected 'name' at position 2 of property 'keys' but found 'amount'");
    }

    private static String createTable(Map<String, Object> properties, Optional<String> comment)
    {
        OlapDialect.ColumnDefinitions definitions = new OlapDialect.ColumnDefinitions()
        {
            @Override
            public String get(int position, Optional<String> aggregateFunction, boolean forceNotNull)
            {
                ColumnMetadata column = COLUMNS.get(position);
                return "`%s` %s%s %s".formatted(
                        column.getName(),
                        column.getType() == BIGINT ? "bigint" : "string",
                        aggregateFunction.map(function -> " " + function).orElse(""),
                        forceNotNull ? "NOT NULL" : "NULL");
            }

            @Override
            public int count()
            {
                return COLUMNS.size();
            }
        };
        return DIALECT.createTableSql("`db`.`t`", COLUMNS, definitions, comment, properties, name -> "`" + name + "`");
    }

    private static JdbcTypeHandle typeHandle(int jdbcType, String name, int columnSize)
    {
        return new JdbcTypeHandle(jdbcType, Optional.of(name), Optional.of(columnSize), Optional.empty(), Optional.empty(), Optional.empty());
    }
}
