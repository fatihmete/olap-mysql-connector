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

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

class TestOlapMySqlTypeMapping
        extends BaseOlapMySqlTest
{
    private boolean streamLoadCatalogCreated;

    @Test
    void testWriteMapping()
    {
        assertUpdate(
                """
                CREATE TABLE written (
                    c_boolean boolean,
                    c_tinyint tinyint,
                    c_smallint smallint,
                    c_integer integer,
                    c_bigint bigint,
                    c_real real,
                    c_double double,
                    c_decimal decimal(38, 10),
                    c_short_decimal decimal(9, 2),
                    c_date date,
                    c_timestamp timestamp(6),
                    c_timestamp_3 timestamp(3),
                    c_varchar varchar,
                    c_varchar_10 varchar(10),
                    c_varchar_huge varchar(500000),
                    c_json json,
                    c_varbinary varbinary)
                """);
        assertThat(showCreateRemoteTable("written"))
                .contains("`c_boolean` boolean")
                .contains("`c_tinyint` tinyint")
                .contains("`c_smallint` smallint")
                .contains("`c_integer` int")
                .contains("`c_bigint` bigint")
                .contains("`c_real` float")
                .contains("`c_double` double")
                .contains("`c_decimal` decimal(38, 10)")
                .contains("`c_short_decimal` decimal(9, 2)")
                .contains("`c_date` date")
                .contains("`c_timestamp` datetime")
                .contains("`c_timestamp_3` datetime")
                // STRING is VARCHAR(65533)
                .contains("`c_varchar` varchar(65533)")
                // the remote length is in bytes
                .contains("`c_varchar_10` varchar(40)")
                .contains("`c_varchar_huge` varchar(1048576)")
                .contains("`c_json` json")
                .contains("`c_varbinary` varbinary");

        assertThat(query("SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = '" + schema + "' AND table_name = 'written'"))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                        ('c_boolean', 'boolean'),
                        ('c_tinyint', 'tinyint'),
                        ('c_smallint', 'smallint'),
                        ('c_integer', 'integer'),
                        ('c_bigint', 'bigint'),
                        ('c_real', 'real'),
                        ('c_double', 'double'),
                        ('c_decimal', 'decimal(38,10)'),
                        ('c_short_decimal', 'decimal(9,2)'),
                        ('c_date', 'date'),
                        ('c_timestamp', 'timestamp(6)'),
                        ('c_timestamp_3', 'timestamp(6)'),
                        ('c_varchar', 'varchar(65533)'),
                        ('c_varchar_10', 'varchar(40)'),
                        ('c_varchar_huge', 'varchar(1048576)'),
                        ('c_json', 'json'),
                        ('c_varbinary', 'varbinary')
                        """);

        assertUpdate(
                """
                INSERT INTO written VALUES
                (true, 127, 32767, 2147483647, 9223372036854775807, REAL '1.5', 1.25e0,
                 DECIMAL '9999999999999999999999999999.9999999999', DECIMAL '-1234567.89',
                 DATE '2024-02-29', TIMESTAMP '2024-02-29 23:59:59.123456', TIMESTAMP '2024-02-29 23:59:59.123',
                 'İstanbul ığüşöç 😀', 'ıııııııııı', 'x', JSON '{"a":[1,2,{"b":"ç"}]}', X'00FF10'),
                (false, -128, -32768, -2147483648, -9223372036854775808, REAL '-0.25', -1e300,
                 DECIMAL '-9999999999999999999999999999.9999999999', DECIMAL '0.01',
                 DATE '0001-01-01', TIMESTAMP '0001-01-01 00:00:00.000001', TIMESTAMP '1970-01-01 00:00:00.000',
                 '', '', '', JSON '[]', X''),
                (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
                """,
                3);

        assertThat(query(
                """
                SELECT c_boolean, c_tinyint, c_smallint, c_integer, c_bigint, c_real, c_double, c_decimal, c_short_decimal, c_date, c_timestamp, c_timestamp_3,
                       CAST(c_varchar AS varchar), CAST(c_varchar_10 AS varchar), CAST(c_varchar_huge AS varchar), c_varbinary
                FROM written
                """))
                .matches(
                        """
                        VALUES
                        (true, TINYINT '127', SMALLINT '32767', 2147483647, 9223372036854775807, REAL '1.5', 1.25e0,
                         DECIMAL '9999999999999999999999999999.9999999999', CAST(-1234567.89 AS decimal(9, 2)),
                         DATE '2024-02-29', TIMESTAMP '2024-02-29 23:59:59.123456', TIMESTAMP '2024-02-29 23:59:59.123000',
                         VARCHAR 'İstanbul ığüşöç 😀', VARCHAR 'ıııııııııı', VARCHAR 'x', X'00FF10'),
                        (false, TINYINT '-128', SMALLINT '-32768', -2147483648, -9223372036854775808, REAL '-0.25', -1e300,
                         DECIMAL '-9999999999999999999999999999.9999999999', CAST(0.01 AS decimal(9, 2)),
                         DATE '0001-01-01', TIMESTAMP '0001-01-01 00:00:00.000001', TIMESTAMP '1970-01-01 00:00:00.000000',
                         VARCHAR '', VARCHAR '', VARCHAR '', X''),
                        (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
                        """);
        assertThat(query("SELECT json_format(c_json) FROM written WHERE c_boolean")).matches("VALUES VARCHAR '{\"a\":[1,2,{\"b\":\"ç\"}]}'");
        // an empty string stays an empty string and NULL stays NULL
        assertThat(query("SELECT count(*) FROM written WHERE c_varchar = ''")).matches("VALUES BIGINT '1'");
        assertThat(query("SELECT count(*) FROM written WHERE c_varchar IS NULL")).matches("VALUES BIGINT '1'");
        assertUpdate("DROP TABLE written");
    }

    @Test
    void testTimestampWithHigherPrecisionIsRounded()
    {
        assertUpdate("CREATE TABLE ts9 (id integer, ts timestamp(9))");
        assertUpdate("INSERT INTO ts9 VALUES (1, TIMESTAMP '2024-01-01 00:00:00.123456789'), (2, TIMESTAMP '2024-01-01 00:00:00.999999500')", 2);
        assertThat(query("SELECT ts FROM ts9 ORDER BY id")).ordered().matches("VALUES TIMESTAMP '2024-01-01 00:00:00.123457', TIMESTAMP '2024-01-01 00:00:01.000000'");
        assertUpdate("DROP TABLE ts9");
    }

    @Test
    void testReadMapping()
    {
        onRemote(
                """
                CREATE TABLE ${schema}.remote_types (
                    id INT,
                    c_largeint LARGEINT,
                    c_string STRING,
                    c_char CHAR(10),
                    c_varchar VARCHAR(20),
                    c_json JSON,
                    c_boolean BOOLEAN,
                    c_tinyint TINYINT,
                    c_datetime DATETIME,
                    c_float FLOAT,
                    c_decimal32 DECIMAL(9, 3),
                    c_array ARRAY<INT>,
                    c_map MAP<STRING, INT>,
                    c_struct STRUCT<a INT, b STRING>
                )
                DUPLICATE KEY (id) DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ('replication_num' = '1')
                """);
        onRemote(
                """
                INSERT INTO ${schema}.remote_types VALUES
                (1, 12345678901234567890123456789012345678, 'text', 'ab', 'İı', parse_json('{"k": [1, "two"]}'), true, 5, '2024-01-01 01:02:03.000004', 1.5, 123456.789, [1, 2], map{'a': 1}, row(1, 'x')),
                (2, -1, '', 'ab ', '', parse_json('[]'), false, -5, '2024-01-01 00:00:00', -1.5, -0.001, [], map{}, null),
                (3, null, null, null, null, null, null, null, null, null, null, null, null, null)
                """);

        // STRING is VARCHAR(65533) in StarRocks and a type without a length in Doris
        String stringType = isDoris() ? "varchar" : "varchar(65533)";
        // ARRAY, MAP and STRUCT columns are not exposed
        assertThat(query("SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = '" + schema + "' AND table_name = 'remote_types'"))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                        ('id', 'integer'),
                        ('c_largeint', 'decimal(38,0)'),
                        ('c_string', '%s'),
                        ('c_char', 'varchar(10)'),
                        ('c_varchar', 'varchar(20)'),
                        ('c_json', 'json'),
                        ('c_boolean', 'boolean'),
                        ('c_tinyint', 'tinyint'),
                        ('c_datetime', 'timestamp(6)'),
                        ('c_float', 'real'),
                        ('c_decimal32', 'decimal(9,3)')
                        """.formatted(stringType));
        assertThat(query("SELECT c_array FROM remote_types")).failure().hasMessageContaining("Column 'c_array' cannot be resolved");

        assertThat(query("SELECT id, c_largeint, c_string, c_char, c_varchar, json_format(c_json), c_boolean, c_tinyint, c_datetime, c_float, c_decimal32 FROM remote_types"))
                .matches(
                        """
                        VALUES
                        (1, CAST('12345678901234567890123456789012345678' AS decimal(38, 0)), CAST('text' AS %s), CAST('ab' AS varchar(10)), CAST('İı' AS varchar(20)),
                         VARCHAR '{"k":[1,"two"]}', true, TINYINT '5', TIMESTAMP '2024-01-01 01:02:03.000004', REAL '1.5', CAST(123456.789 AS decimal(9, 3))),
                        (2, CAST('-1' AS decimal(38, 0)), '', 'ab ', '', VARCHAR '[]', false, TINYINT '-5', TIMESTAMP '2024-01-01 00:00:00.000000', REAL '-1.5', CAST(-0.001 AS decimal(9, 3))),
                        (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
                        """.formatted(stringType));

        // values can be written into columns of remote-only types
        assertUpdate("INSERT INTO remote_types (id, c_largeint, c_char, c_boolean) VALUES (4, DECIMAL '99999999999999999999999999999999999999', 'zz', true)", 1);
        assertThat(queryRemote("SELECT CAST(c_largeint AS STRING), c_char FROM ${schema}.remote_types WHERE id = 4 AND c_boolean = true"))
                .containsExactly(java.util.List.of("99999999999999999999999999999999999999", "zz"));
    }

    @Test
    void testNonFiniteFloatingPointValues()
    {
        assertUpdate("CREATE TABLE test_non_finite (id integer, c_real real, c_double double)");
        assertUpdate(
                """
                INSERT INTO test_non_finite VALUES
                (4, REAL '3.4028235e38', 1.7976931348623157e308),
                (5, REAL '1.4e-45', 2.2250738585072014e-308),
                (6, REAL '0.1', 0.1e0),
                (7, NULL, NULL)
                """,
                4);
        if (!isDoris()) {
            // StarRocks turns these values into NULL in every SQL expression, so they are refused rather than lost
            assertThat(query("INSERT INTO test_non_finite VALUES (1, nan(), nan())")).failure().hasMessageContaining("turns NaN into NULL in SQL statements");
            assertThat(query("SELECT id FROM test_non_finite WHERE c_double = infinity()")).failure().hasMessageContaining("turns Infinity into NULL");
        }
        insertNonFinite("test_non_finite VALUES (1, nan(), nan()), (2, REAL 'Infinity', infinity()), (3, REAL '-Infinity', -infinity())", 3);
        assertThat(query("SELECT id, c_real, c_double FROM test_non_finite"))
                .matches(
                        """
                        VALUES
                        (1, CAST(nan() AS real), nan()),
                        (2, REAL 'Infinity', infinity()),
                        (3, REAL '-Infinity', -infinity()),
                        (4, REAL '3.4028235e38', 1.7976931348623157e308),
                        (5, REAL '1.4e-45', 2.2250738585072014e-308),
                        (6, REAL '0.1', 0.1e0),
                        (7, CAST(NULL AS real), CAST(NULL AS double))
                        """);
        assertThat(query("SELECT id FROM test_non_finite WHERE is_nan(c_double) OR is_infinite(c_real)")).matches("VALUES 1, 2, 3");
        assertUpdate("DROP TABLE test_non_finite");
    }

    /**
     * NaN and the infinities are where StarRocks differs from Trino: it orders NaN differently, and it returns the
     * largest finite number for the maximum of negative infinities. Whatever is pushed down has to give what
     * Trino computes itself.
     */
    @Test
    void testNonFiniteValuesInPushdown()
    {
        assertUpdate("CREATE TABLE test_non_finite_pushdown (id integer, g integer, d double, r real)");
        assertUpdate("INSERT INTO test_non_finite_pushdown VALUES (4, 1, 1e0, REAL '1'), (5, 1, 2e0, REAL '2'), (6, 2, 3e0, REAL '3'), (7, 2, NULL, NULL)", 4);
        insertNonFinite("test_non_finite_pushdown VALUES (1, 1, nan(), nan()), (2, 2, infinity(), REAL 'Infinity'), (3, 3, -infinity(), REAL '-Infinity')", 3);
        for (String column : List.of("d", "r")) {
            for (String sql : List.of(
                    "SELECT g, sum(x), min(x), max(x), avg(x), count(x) FROM t GROUP BY g",
                    "SELECT sum(x), min(x), max(x), avg(x) FROM t",
                    "SELECT id FROM (SELECT id FROM t ORDER BY x DESC, id LIMIT 3)",
                    "SELECT id FROM (SELECT id FROM t ORDER BY x, id LIMIT 3)",
                    "SELECT id FROM (SELECT id FROM t ORDER BY x DESC NULLS FIRST, id LIMIT 2)",
                    "SELECT id FROM (SELECT id FROM t ORDER BY x NULLS FIRST, id LIMIT 2)",
                    "SELECT id FROM (SELECT id FROM t ORDER BY x DESC, id LIMIT 1)",
                    "SELECT id FROM (SELECT id FROM t ORDER BY x, id LIMIT 6)",
                    "SELECT id FROM t WHERE x > 1",
                    "SELECT id FROM t WHERE x >= 1",
                    "SELECT id FROM t WHERE x < 2",
                    "SELECT id FROM t WHERE x <> 1",
                    "SELECT id FROM t WHERE x = 1 OR x > 2",
                    "SELECT id FROM t WHERE x IN (1, 3)",
                    "SELECT id FROM t WHERE x NOT IN (1, 3)",
                    "SELECT id FROM t WHERE x BETWEEN -1e30 AND 1e30",
                    "SELECT id FROM t WHERE x + 1 > 2",
                    "SELECT count(*), max(id) FROM t WHERE x > 1",
                    "SELECT count(DISTINCT x) FROM t",
                    "SELECT x, count(*) FROM t GROUP BY x",
                    "SELECT a.id, b.id FROM t a JOIN t b ON a.x = b.x",
                    "SELECT a.id, b.id FROM t a JOIN t b ON a.x < b.x AND a.g = b.g")) {
                // the same query over an expression that keeps Trino from pushing anything down but the scan
                String pushedDown = "WITH t AS (SELECT id, g, " + column + " AS x FROM test_non_finite_pushdown) " + sql;
                String computedByTrino = pushedDown.replace(column + " AS x", "IF(id > 0, " + column + ") AS x");
                assertThat(query(pushedDown)).describedAs(pushedDown).matches(computedByTrino);
            }
        }
        assertUpdate("DROP TABLE test_non_finite_pushdown");
    }

    @Test
    void testDoubleRoundTrip()
    {
        // every bit pattern has to come back unchanged, whether it is written as a value or compared in a pushed-down filter
        Random random = new Random(484);
        List<Double> values = new ArrayList<>(List.of(0.0, -0.0, 4.9e-324, -4.9e-324, 2.2250738585072014e-308, 1.7976931348623157e308, -1.7976931348623157e308, 0.1, 1e-77, 1e22, 123456789.123456789, 5e-324, 9007199254740993.0));
        while (values.size() < 300) {
            double value = Double.longBitsToDouble(random.nextLong());
            if (Double.isFinite(value)) {
                values.add(value);
            }
        }
        StringBuilder rows = new StringBuilder();
        for (int id = 0; id < values.size(); id++) {
            rows.append(id == 0 ? "" : ", ").append("(%s, from_ieee754_64(from_hex('%016X')))".formatted(id, Double.doubleToRawLongBits(values.get(id))));
        }
        assertUpdate("CREATE TABLE test_double_round_trip (id integer, v double)");
        assertUpdate("INSERT INTO test_double_round_trip VALUES " + rows, values.size());
        assertThat(query("SELECT id, to_hex(to_ieee754_64(v)) FROM test_double_round_trip"))
                .matches("SELECT id, to_hex(to_ieee754_64(v)) FROM (VALUES " + rows + ") t(id, v)");
        assertThat(query("SELECT id FROM test_double_round_trip WHERE v = from_ieee754_64(from_hex('%016X'))".formatted(Double.doubleToRawLongBits(values.get(20)))))
                .isFullyPushedDown()
                .matches("VALUES 20");
        assertUpdate("DROP TABLE test_double_round_trip");
    }

    private void insertNonFinite(String tableAndValues, long rows)
    {
        if (isDoris()) {
            assertUpdate("INSERT INTO " + tableAndValues, rows);
            return;
        }
        createStreamLoadCatalog();
        assertUpdate("INSERT INTO olap_stream_load." + schema + "." + tableAndValues, rows);
    }

    /**
     * A second catalog that writes with Stream Load, the only way StarRocks takes NaN and the infinities.
     */
    private synchronized void createStreamLoadCatalog()
    {
        if (streamLoadCatalogCreated) {
            return;
        }
        getQueryRunner().createCatalog("olap_stream_load", "olap_mysql", ImmutableMap.<String, String>builder()
                .put("olap.dialect", dialect().name())
                .put("connection-url", server.getJdbcUrl())
                .put("connection-user", server.getUsername())
                .putAll(streamLoadProperties())
                .buildOrThrow());
        streamLoadCatalogCreated = true;
    }

    @Test
    void testUnsupportedTypesCanBeConvertedToVarchar()
    {
        onRemote("CREATE TABLE ${schema}.nested (id INT, c_array ARRAY<INT>) DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        onRemote("INSERT INTO ${schema}.nested VALUES (1, [1, 2, 3])");
        assertThat(query(
                io.trino.Session.builder(getSession()).setCatalogSessionProperty("olap", "unsupported_type_handling", "CONVERT_TO_VARCHAR").build(),
                "SELECT c_array FROM nested"))
                .matches(isDoris() ? "VALUES VARCHAR '[1, 2, 3]'" : "VALUES VARCHAR '[1,2,3]'");
    }

    @Test
    void testValueTooLongFailsInsteadOfBeingTruncated()
    {
        assertUpdate("CREATE TABLE short_text (id integer, v varchar(2))");
        // varchar(2) becomes VARCHAR(8) remotely, so 8 bytes fit and 9 do not
        assertUpdate("INSERT INTO short_text VALUES (1, 'ıı')", 1);
        onRemote("INSERT INTO ${schema}.short_text VALUES (2, '12345678')");
        // too many characters for the Trino type: rejected by Trino
        assertThat(query("INSERT INTO short_text VALUES (3, '123456789')")).failure().hasMessageContaining("Cannot truncate non-space characters");
        // few enough characters but too many bytes: rejected by the remote database
        // and the reason StarRocks keeps in its tracking log is part of the error
        assertThat(query("INSERT INTO short_text VALUES (4, 'ııııı')")).failure()
                .hasMessageContaining("Insert has filtered data")
                .hasMessageContaining(isDoris() ? "schema length: 8; actual length: 10" : "is too long. The max length of 'v' is 8");
        assertThat(query("SELECT count(*) FROM short_text")).matches("VALUES BIGINT '2'");
        assertUpdate("DROP TABLE short_text");
    }
}
