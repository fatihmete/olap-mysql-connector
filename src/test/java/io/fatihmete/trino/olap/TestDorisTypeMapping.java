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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

final class TestDorisTypeMapping
        extends TestOlapMySqlTypeMapping
{
    @Override
    protected OlapDialectType dialect()
    {
        return OlapDialectType.DORIS;
    }

    @Test
    @Override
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
                    c_timestamp_0 timestamp(0),
                    c_varchar varchar,
                    c_varchar_10 varchar(10),
                    c_varchar_huge varchar(500000),
                    c_json json)
                """);
        assertThat(showCreateRemoteTable("written"))
                .contains("`c_boolean` boolean")
                .contains("`c_tinyint` tinyint")
                .contains("`c_smallint` smallint")
                .contains("`c_integer` int")
                .contains("`c_bigint` bigint")
                .contains("`c_real` float")
                .contains("`c_double` double")
                .contains("`c_decimal` decimal(38,10)")
                .contains("`c_short_decimal` decimal(9,2)")
                .contains("`c_date` date")
                .contains("`c_timestamp` datetime(6)")
                .contains("`c_timestamp_3` datetime(3)")
                .contains("`c_timestamp_0` datetime NULL")
                .contains("`c_varchar` text")
                // the remote length is in bytes
                .contains("`c_varchar_10` varchar(40)")
                // longer than the longest VARCHAR
                .contains("`c_varchar_huge` text")
                .contains("`c_json` json");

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
                        ('c_timestamp_3', 'timestamp(3)'),
                        ('c_timestamp_0', 'timestamp(0)'),
                        ('c_varchar', 'varchar'),
                        ('c_varchar_10', 'varchar(40)'),
                        ('c_varchar_huge', 'varchar'),
                        ('c_json', 'json')
                        """);

        assertUpdate(
                """
                INSERT INTO written VALUES
                (true, 127, 32767, 2147483647, 9223372036854775807, REAL '1.5', 1.25e0,
                 DECIMAL '9999999999999999999999999999.9999999999', DECIMAL '-1234567.89',
                 DATE '2024-02-29', TIMESTAMP '2024-02-29 23:59:59.123456', TIMESTAMP '2024-02-29 23:59:59.123', TIMESTAMP '2024-02-29 23:59:59',
                 'İstanbul ığüşöç 😀', 'ıııııııııı', 'x', JSON '{"a":[1,2,{"b":"ç"}]}'),
                (false, -128, -32768, -2147483648, -9223372036854775808, REAL '-0.25', -1e300,
                 DECIMAL '-9999999999999999999999999999.9999999999', DECIMAL '0.01',
                 DATE '0001-01-01', TIMESTAMP '0001-01-01 00:00:00.000001', TIMESTAMP '1970-01-01 00:00:00.000', TIMESTAMP '1970-01-01 00:00:00',
                 '', '', '', JSON '[]'),
                (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
                """,
                3);

        assertThat(query(
                """
                SELECT c_boolean, c_tinyint, c_smallint, c_integer, c_bigint, c_real, c_double, c_decimal, c_short_decimal, c_date, c_timestamp, c_timestamp_3, c_timestamp_0,
                       c_varchar, CAST(c_varchar_10 AS varchar), c_varchar_huge
                FROM written
                """))
                .matches(
                        """
                        VALUES
                        (true, TINYINT '127', SMALLINT '32767', 2147483647, 9223372036854775807, REAL '1.5', 1.25e0,
                         DECIMAL '9999999999999999999999999999.9999999999', CAST(-1234567.89 AS decimal(9, 2)),
                         DATE '2024-02-29', TIMESTAMP '2024-02-29 23:59:59.123456', TIMESTAMP '2024-02-29 23:59:59.123', TIMESTAMP '2024-02-29 23:59:59',
                         VARCHAR 'İstanbul ığüşöç 😀', VARCHAR 'ıııııııııı', VARCHAR 'x'),
                        (false, TINYINT '-128', SMALLINT '-32768', -2147483648, -9223372036854775808, REAL '-0.25', -1e300,
                         DECIMAL '-9999999999999999999999999999.9999999999', CAST(0.01 AS decimal(9, 2)),
                         DATE '0001-01-01', TIMESTAMP '0001-01-01 00:00:00.000001', TIMESTAMP '1970-01-01 00:00:00.000', TIMESTAMP '1970-01-01 00:00:00',
                         VARCHAR '', VARCHAR '', VARCHAR ''),
                        (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
                        """);
        assertThat(query("SELECT json_format(c_json) FROM written WHERE c_boolean")).matches("VALUES VARCHAR '{\"a\":[1,2,{\"b\":\"ç\"}]}'");
        // an empty string stays an empty string and NULL stays NULL
        assertThat(query("SELECT count(*) FROM written WHERE c_varchar = ''")).matches("VALUES BIGINT '1'");
        assertThat(query("SELECT count(*) FROM written WHERE c_varchar IS NULL")).matches("VALUES BIGINT '1'");
        assertUpdate("DROP TABLE written");
    }

    @Test
    void testVarbinaryIsRejected()
    {
        assertQueryFails("CREATE TABLE bad_binary (id bigint, v varbinary)", "Unsupported column type: varbinary. Doris tables cannot have VARBINARY columns");
    }
}
