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
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.testing.TestingConnectorContext;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestDorisDialect
{
    private static final DorisDialect DIALECT = new DorisDialect();
    private static final List<ColumnMetadata> COLUMNS = ImmutableList.of(
            new ColumnMetadata("id", BIGINT),
            new ColumnMetadata("name", VARCHAR),
            new ColumnMetadata("amount", BIGINT));

    @Test
    void testVarcharLengthIsInBytes()
    {
        assertThat(DIALECT.varcharDataType(OptionalInt.empty())).isEqualTo("string");
        assertThat(DIALECT.varcharDataType(OptionalInt.of(1))).isEqualTo("varchar(4)");
        assertThat(DIALECT.varcharDataType(OptionalInt.of(16383))).isEqualTo("varchar(65532)");
        // longer than the longest VARCHAR
        assertThat(DIALECT.varcharDataType(OptionalInt.of(16384))).isEqualTo("string");
    }

    @Test
    void testTimestampKeepsItsPrecision()
    {
        assertThat(DIALECT.timestampDataType(0)).isEqualTo("datetime");
        assertThat(DIALECT.timestampDataType(3)).isEqualTo("datetime(3)");
        assertThat(DIALECT.timestampDataType(6)).isEqualTo("datetime(6)");
    }

    @Test
    void testUnsupported()
    {
        assertThatThrownBy(DIALECT::varbinaryDataType).hasMessageContaining("Unsupported column type: varbinary");
        assertThatThrownBy(() -> createTable(ImmutableMap.of("key_type", KeyType.PRIMARY, "keys", ImmutableList.of("id")), Optional.empty()))
                .hasMessageContaining("Doris has no PRIMARY KEY tables");
    }

    @Test
    void testAggregations()
    {
        // the wide sum needs the session variable
        assertThat(DIALECT.wideDecimalSumArgument("x", 2)).hasValue("CAST(x AS DECIMAL(76, 2))");
        assertThat(DIALECT.sessionVariables()).containsEntry("enable_decimal256", "true").containsEntry("push_topn_to_agg", "false");
        assertThat(DIALECT.sampleStatistic("var_samp", "x")).isEqualTo("CASE WHEN count(x) > 1 THEN var_samp(x) END");
    }

    @Test
    void testLikePattern()
    {
        assertThat(DIALECT.likePattern("a_%", Optional.empty())).hasValue("a_%");
        assertThat(DIALECT.likePattern("a\\%", Optional.empty())).hasValue("a\\\\%");
        assertThat(DIALECT.likePattern("a!_c", Optional.of((int) '!'))).hasValue("a\\_c");
        assertThat(DIALECT.likePattern("\\!_", Optional.of((int) '!'))).hasValue("\\\\\\_");
        // Doris does not match a wildcard _ right after a backslash
        assertThat(DIALECT.likePattern("a\\_c", Optional.empty())).isEmpty();
        assertThat(DIALECT.likePattern("\\\\_", Optional.empty())).isEmpty();
        assertThat(DIALECT.likePattern("\\%_", Optional.empty())).hasValue("\\\\%_");
    }

    @Test
    void testDomainsWithoutNan()
    {
        double infinity = Double.POSITIVE_INFINITY;
        assertThat(withoutNan(Range.greaterThan(DOUBLE, 1.0))).isEqualTo(ValueSet.ofRanges(Range.range(DOUBLE, 1.0, false, infinity, true)));
        assertThat(withoutNan(Range.lessThan(DOUBLE, 1.0), Range.greaterThan(DOUBLE, 1.0)))
                .isEqualTo(ValueSet.ofRanges(Range.lessThan(DOUBLE, 1.0), Range.range(DOUBLE, 1.0, false, infinity, true)));
        assertThat(withoutNan(Range.greaterThanOrEqual(DOUBLE, infinity))).isEqualTo(ValueSet.of(DOUBLE, infinity));
        assertThat(withoutNan(Range.greaterThan(DOUBLE, infinity))).isEqualTo(ValueSet.none(DOUBLE));
        // bounded above: NaN is not in it
        assertThat(withoutNan(Range.lessThan(DOUBLE, 1.0))).isEqualTo(ValueSet.ofRanges(Range.lessThan(DOUBLE, 1.0)));
        assertThat(withoutNan(Range.equal(DOUBLE, 1.0))).isEqualTo(ValueSet.of(DOUBLE, 1.0));
        // not a comparison
        assertThat(OlapMySqlClient.withoutNan(Domain.notNull(DOUBLE))).isEqualTo(Domain.notNull(DOUBLE));
        assertThat(OlapMySqlClient.withoutNan(Domain.onlyNull(DOUBLE))).isEqualTo(Domain.onlyNull(DOUBLE));
        assertThat(OlapMySqlClient.withoutNan(Domain.create(ValueSet.ofRanges(Range.greaterThan(DOUBLE, infinity)), true))).isEqualTo(Domain.onlyNull(DOUBLE));
    }

    private static ValueSet withoutNan(Range first, Range... rest)
    {
        return OlapMySqlClient.withoutNan(Domain.create(ValueSet.ofRanges(first, rest), false)).getValues();
    }

    /**
     * The catalog is refused when it is created, not when the first INSERT runs.
     */
    @Test
    void testCatalogsStart()
    {
        ConnectorFactory factory = getOnlyElement(new OlapMySqlPlugin().getConnectorFactories());
        Map<String, String> properties = ImmutableMap.of(
                "olap.dialect", "doris",
                "connection-url", "jdbc:mysql://localhost:1",
                "bootstrap.quiet", "true");
        factory.create("test", properties, new TestingConnectorContext()).shutdown();
        factory.create(
                "test",
                ImmutableMap.<String, String>builder()
                        .putAll(properties)
                        .put("olap.insert-mode", "STREAM_LOAD")
                        .put("olap.stream-load.fe-urls", "http://localhost:1")
                        .buildOrThrow(),
                new TestingConnectorContext()).shutdown();
    }

    @Test
    void testCreateTable()
    {
        assertThat(createTable(ImmutableMap.of(), Optional.empty()))
                .isEqualTo("CREATE TABLE `db`.`t` (`id` bigint NULL, `name` string NULL, `amount` bigint NULL)");

        Map<String, Object> properties = ImmutableMap.<String, Object>builder()
                .put("key_type", KeyType.UNIQUE)
                .put("keys", ImmutableList.of("ID", "name"))
                .put("distributed_by", ImmutableList.of("id"))
                .put("buckets", 8)
                .put("partitioned_by", ImmutableList.of("Name"))
                .put("replication_num", 3)
                .buildOrThrow();
        assertThat(createTable(properties, Optional.of("it's")))
                .isEqualTo("CREATE TABLE `db`.`t` (`id` bigint NULL, `name` string NULL, `amount` bigint NULL) " +
                        "UNIQUE KEY (`id`, `name`) " +
                        "COMMENT 'it\\'s' " +
                        "AUTO PARTITION BY LIST (`name`) () " +
                        "DISTRIBUTED BY HASH (`id`) BUCKETS 8 " +
                        "PROPERTIES ('replication_num' = '3')");
    }

    @Test
    void testPartitionClause()
    {
        assertThat(createTable(ImmutableMap.of("partitioned_by", ImmutableList.of("date_trunc(created, 'day')")), Optional.empty()))
                .endsWith(" AUTO PARTITION BY RANGE (date_trunc(created, 'day')) ()");
        assertThatThrownBy(() -> createTable(ImmutableMap.of("partitioned_by", ImmutableList.of("name", "date_trunc(created, 'day')")), Optional.empty()))
                .hasMessageContaining("Property 'partitioned_by' must be either a list of columns or a single expression");
    }

    @Test
    void testUniqueKeyRequiresDistribution()
    {
        assertThatThrownBy(() -> createTable(ImmutableMap.of("key_type", KeyType.UNIQUE, "keys", ImmutableList.of("id")), Optional.empty()))
                .hasMessageContaining("Property 'distributed_by' is required when 'key_type' is UNIQUE");
    }

    @Test
    void testParseTableProperties()
    {
        assertThat(DorisDialect.parseTableProperties(
                """
                CREATE TABLE `kp` (
                  `id` int NOT NULL,
                  `s` varchar(10) NOT NULL,
                  `v` int NULL COMMENT "UNIQUE KEY(`v`)"
                ) ENGINE=OLAP
                UNIQUE KEY(`id`, `s`)
                AUTO PARTITION BY LIST (`s`)
                (PARTITION pa1 VALUES IN (("a")))
                DISTRIBUTED BY HASH(`id`) BUCKETS 4
                PROPERTIES (
                "replication_allocation" = "tag.location.default: 1"
                );"""))
                .isEqualTo(ImmutableMap.of(
                        "key_type", KeyType.UNIQUE,
                        "keys", ImmutableList.of("id", "s"),
                        "partitioned_by", ImmutableList.of("s"),
                        "distributed_by", ImmutableList.of("id"),
                        "buckets", 4));
        assertThat(DorisDialect.parseTableProperties(
                """
                CREATE TABLE `t` (
                  `id` int NULL
                ) ENGINE=OLAP
                DUPLICATE KEY(`id`)
                DISTRIBUTED BY RANDOM BUCKETS AUTO
                PROPERTIES ();"""))
                .isEqualTo(ImmutableMap.of("key_type", KeyType.DUPLICATE, "keys", ImmutableList.of("id")));
        assertThat(DorisDialect.parseTableProperties("CREATE VIEW `v` AS SELECT 1")).isEmpty();
    }

    /**
     * A Doris with separate storage refuses LIKE in SHOW TRANSACTION.
     */
    @Test
    void testLoadsAreLookedUpByExactLabel()
            throws SQLException
    {
        List<String> statements = new ArrayList<>();
        Connection connection = connection(statements, ImmutableMap.of("a", "PRECOMMITTED", "b", "COMMITTED", "c", "VISIBLE", "d", "ABORTED"), "transaction with label %s does not exist");
        assertThat(DIALECT.streamLoadStates(connection, "db", ImmutableList.of("a", "b", "forgotten", "c", "d")))
                .isEqualTo(ImmutableMap.of(
                        "a", StreamLoadState.OPEN,
                        "b", StreamLoadState.COMMITTED,
                        "c", StreamLoadState.VISIBLE,
                        "d", StreamLoadState.ABORTED));
        assertThat(statements).hasSize(5)
                .contains("SHOW TRANSACTION FROM `db` WHERE LABEL = 'forgotten'")
                .noneMatch(statement -> statement.contains("LIKE"));
    }

    @Test
    void testFailedLookUpIsNotAForgottenLoad()
    {
        Connection connection = connection(new ArrayList<>(), ImmutableMap.of("a", "VISIBLE"), "Unknown database 'db' (label %s)");
        assertThatThrownBy(() -> DIALECT.streamLoadStates(connection, "db", ImmutableList.of("a", "b")))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("Unknown database");
    }

    /**
     * Answers {@code SHOW TRANSACTION} for the given labels, and fails with the given message for any other label.
     */
    private static Connection connection(List<String> statements, Map<String, String> transactions, String messageForOthers)
    {
        Statement statement = proxy(Statement.class, (method, arguments) -> {
            if (!method.equals("executeQuery")) {
                return null;
            }
            String sql = (String) arguments[0];
            statements.add(sql);
            String label = sql.substring(sql.indexOf('\'') + 1, sql.lastIndexOf('\''));
            if (!transactions.containsKey(label)) {
                throw new SQLException("errCode = 2, detailMessage = " + messageForOthers.formatted(label));
            }
            Iterator<String> rows = List.of(label).iterator();
            return proxy(ResultSet.class, (resultSetMethod, columns) -> switch (resultSetMethod) {
                case "next" -> {
                    boolean hasNext = rows.hasNext();
                    if (hasNext) {
                        rows.next();
                    }
                    yield hasNext;
                }
                case "getString" -> columns[0].equals("Label") ? label : transactions.get(label);
                default -> null;
            });
        });
        return proxy(Connection.class, (method, _) -> method.equals("createStatement") ? statement : null);
    }

    private interface Answer
    {
        Object call(String method, Object[] arguments)
                throws SQLException;
    }

    private static <T> T proxy(Class<T> type, Answer answer)
    {
        return type.cast(Proxy.newProxyInstance(
                TestDorisDialect.class.getClassLoader(),
                new Class<?>[] {type},
                (_, method, arguments) -> answer.call(method.getName(), arguments)));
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
}
