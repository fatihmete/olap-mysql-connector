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

class TestOlapMySqlCreateTable
        extends BaseOlapMySqlTest
{
    @Test
    void testDefaultIsDuplicateKeyWithoutMySqlSyntax()
    {
        assertUpdate("CREATE TABLE plain (id bigint, name varchar(10), amount decimal(18, 2))");
        String ddl = showCreateRemoteTable("plain");
        assertThat(ddl).contains("DUPLICATE KEY").contains("DISTRIBUTED BY RANDOM");
        assertThat(ddl).doesNotContainIgnoringCase("CHARSET").doesNotContainIgnoringCase("COLLATE").doesNotContainIgnoringCase("InnoDB");
        assertUpdate("DROP TABLE plain");
    }

    @Test
    void testDuplicateKey()
    {
        assertUpdate(
                """
                CREATE TABLE dup (id bigint, day date, name varchar(10), amount decimal(18, 2))
                WITH (key_type = 'DUPLICATE', keys = ARRAY['id', 'day'], distributed_by = ARRAY['id'], buckets = 3, replication_num = 1)
                """);
        assertThat(showCreateRemoteTable("dup"))
                .contains("DUPLICATE KEY(`id`, `day`)")
                .contains("DISTRIBUTED BY HASH(`id`) BUCKETS 3")
                .contains(isDoris() ? "\"replication_allocation\" = \"tag.location.default: 1\"" : "\"replication_num\" = \"1\"");
        assertThat((String) computeScalar("SHOW CREATE TABLE dup"))
                .contains("key_type = 'DUPLICATE'")
                .contains("keys = ARRAY['id','day']")
                .contains("distributed_by = ARRAY['id']")
                .contains("buckets = 3");
        assertUpdate("DROP TABLE dup");
    }

    @Test
    void testPrimaryKey()
    {
        if (isDoris()) {
            assertQueryFails(
                    "CREATE TABLE pk (id bigint NOT NULL, amount bigint) WITH (key_type = 'PRIMARY', keys = ARRAY['id'], distributed_by = ARRAY['id'])",
                    "Doris has no PRIMARY KEY tables; use 'key_type' = 'UNIQUE', which is merge-on-write by default");
            return;
        }
        assertUpdate(
                """
                CREATE TABLE pk (id bigint NOT NULL, tenant varchar(10), amount decimal(18, 2))
                WITH (key_type = 'PRIMARY', keys = ARRAY['id', 'tenant'], distributed_by = ARRAY['id'])
                """);
        assertThat(showCreateRemoteTable("pk"))
                .contains("PRIMARY KEY(`id`, `tenant`)")
                // primary key columns are made NOT NULL even when declared nullable
                .contains("`tenant` varchar(40) NOT NULL")
                .contains("DISTRIBUTED BY HASH(`id`)");
        // a primary key table replaces the row with the same key
        assertUpdate("INSERT INTO pk VALUES (1, 'a', 1.00), (2, 'a', 2.00)", 2);
        assertUpdate("INSERT INTO pk VALUES (1, 'a', 9.00)", 1);
        assertThat(query("SELECT id, tenant, amount FROM pk")).matches("VALUES (BIGINT '1', CAST('a' AS varchar(40)), CAST(9.00 AS decimal(18, 2))), (2, 'a', 2.00)");
        assertUpdate("DROP TABLE pk");
    }

    @Test
    void testUniqueKey()
    {
        assertUpdate(
                """
                CREATE TABLE uk (id bigint, name varchar(10), amount decimal(18, 2))
                WITH (key_type = 'UNIQUE', keys = ARRAY['id'], distributed_by = ARRAY['id'], buckets = 2)
                """);
        assertThat(showCreateRemoteTable("uk"))
                .contains("UNIQUE KEY(`id`)")
                .contains("DISTRIBUTED BY HASH(`id`) BUCKETS 2");
        assertUpdate("INSERT INTO uk VALUES (1, 'a', 1.00)", 1);
        assertUpdate("INSERT INTO uk VALUES (1, 'b', 2.00)", 1);
        assertThat(query("SELECT name FROM uk")).matches("VALUES CAST('b' AS varchar(40))");
        assertUpdate("DROP TABLE uk");
    }

    @Test
    void testAggregateKey()
    {
        assertUpdate(
                """
                CREATE TABLE agg (day date, status varchar(10), amount decimal(18, 2), last_note varchar(10))
                WITH (
                    key_type = 'AGGREGATE',
                    keys = ARRAY['day', 'status'],
                    distributed_by = ARRAY['day'],
                    aggregations = MAP(ARRAY['amount', 'last_note'], ARRAY['SUM', 'REPLACE']))
                """);
        assertThat(showCreateRemoteTable("agg"))
                .contains("AGGREGATE KEY(`day`, `status`)")
                // StarRocks widens the column of a SUM aggregate itself
                .contains(isDoris() ? "`amount` decimal(18,2) SUM NULL" : "`amount` decimal(38, 2) SUM NULL")
                .contains("`last_note` varchar(40) REPLACE NULL");
        assertUpdate("INSERT INTO agg VALUES (DATE '2024-01-01', 'paid', 1.50, 'a')", 1);
        assertUpdate("INSERT INTO agg VALUES (DATE '2024-01-01', 'paid', 2.25, 'b')", 1);
        assertThat(query("SELECT amount, last_note FROM agg")).matches("VALUES (CAST(3.75 AS decimal(%s, 2)), CAST('b' AS varchar(40)))".formatted(isDoris() ? 18 : 38));
        assertUpdate("DROP TABLE agg");
    }

    @Test
    void testPartitionedByColumnsAndExpression()
    {
        assertUpdate(
                """
                CREATE TABLE part_cols (id bigint, region varchar(10), day date)
                WITH (partitioned_by = ARRAY['region', 'day'], distributed_by = ARRAY['id'])
                """);
        assertThat(showCreateRemoteTable("part_cols")).contains(isDoris() ? "AUTO PARTITION BY LIST (`region`, `day`)" : "PARTITION BY (`region`,`day`)");
        assertThat((String) computeScalar("SHOW CREATE TABLE part_cols")).contains("partitioned_by = ARRAY['region','day']");
        assertUpdate("INSERT INTO part_cols VALUES (1, 'eu', DATE '2024-01-01'), (2, 'us', DATE '2024-01-02')", 2);
        assertThat(query("SELECT count(*) FROM part_cols")).matches("VALUES BIGINT '2'");
        assertUpdate("DROP TABLE part_cols");

        // a partition expression is passed through as written, so it is in the syntax of the remote database
        if (isDoris()) {
            assertUpdate(
                    """
                    CREATE TABLE part_expr (id bigint, created timestamp(6) NOT NULL)
                    WITH (partitioned_by = ARRAY['date_trunc(created, ''day'')'], distributed_by = ARRAY['id'])
                    """);
            assertThat(showCreateRemoteTable("part_expr")).contains("AUTO PARTITION BY RANGE (date_trunc(`created`, 'day'))");
        }
        else {
            assertUpdate(
                    """
                    CREATE TABLE part_expr (id bigint, created timestamp(6))
                    WITH (partitioned_by = ARRAY['date_trunc(''day'', created)'], distributed_by = ARRAY['id'])
                    """);
            assertThat(showCreateRemoteTable("part_expr")).containsIgnoringCase("PARTITION BY date_trunc('day', created)");
        }
        assertUpdate("INSERT INTO part_expr VALUES (1, TIMESTAMP '2024-01-01 10:00:00'), (2, TIMESTAMP '2024-01-02 10:00:00')", 2);
        assertThat((String) computeScalar("SHOW CREATE TABLE part_expr")).contains("partitioned_by = ARRAY['created']");
        assertUpdate("DROP TABLE part_expr");
    }

    @Test
    void testPassThroughPropertiesAndComments()
    {
        // a property that SHOW CREATE TABLE of the remote database echoes
        String property = isDoris() ? "disable_auto_compaction" : "compression";
        String value = isDoris() ? "true" : "ZSTD";
        assertUpdate(
                """
                CREATE TABLE props (id bigint COMMENT 'the id', name varchar(10))
                COMMENT 'it''s a "table"'
                WITH (distributed_by = ARRAY['id'], properties = MAP(ARRAY['%s', 'replication_num'], ARRAY['%s', '1']))
                """.formatted(property, value));
        assertThat(showCreateRemoteTable("props"))
                .contains("\"%s\" = \"%s\"".formatted(property, value))
                .contains("COMMENT \"the id\"");
        assertThat(computeScalar("SELECT comment FROM system.metadata.table_comments WHERE schema_name = '" + schema + "' AND table_name = 'props'"))
                .isEqualTo("it's a \"table\"");
        assertUpdate("DROP TABLE props");
    }

    @Test
    void testCreateTableAsSelect()
    {
        assertUpdate(
                """
                CREATE TABLE ctas
                WITH (key_type = '%s', keys = ARRAY['nationkey'], distributed_by = ARRAY['nationkey'], buckets = 2)
                AS SELECT nationkey, name, regionkey FROM tpch.tiny.nation
                """.formatted(uniqueKeyType()),
                25);
        assertThat(showCreateRemoteTable("ctas")).contains(uniqueKeyType() + " KEY(`nationkey`)").contains("BUCKETS 2");
        assertThat((String) computeScalar("SHOW CREATE TABLE ctas")).contains("key_type = '" + uniqueKeyType() + "'").contains("keys = ARRAY['nationkey']");
        assertThat(query("SELECT count(*), min(name), max(name), sum(regionkey) FROM ctas")).matches("SELECT count(*), CAST(min(name) AS varchar(100)), CAST(max(name) AS varchar(100)), sum(regionkey) FROM tpch.tiny.nation");
        // no temporary table is left behind
        assertThat(query("SHOW TABLES LIKE 'tmp_trino_%'")).returnsEmptyResult();
        assertUpdate("DROP TABLE ctas");
    }

    @Test
    void testValidationErrors()
    {
        assertQueryFails(
                "CREATE TABLE bad (id bigint, name varchar(10)) WITH (key_type = 'UNIQUE')",
                "Property 'keys' is required when 'key_type' is UNIQUE");
        assertQueryFails(
                "CREATE TABLE bad (id bigint, name varchar(10)) WITH (keys = ARRAY['name'])",
                "Key columns must be the leading columns of the table, in the same order: expected 'id' at position 1 of property 'keys' but found 'name'");
        assertQueryFails(
                "CREATE TABLE bad (id bigint, name varchar(10), day date) WITH (keys = ARRAY['name', 'id'])",
                "Key columns must be the leading columns of the table.*");
        assertQueryFails(
                "CREATE TABLE bad (id bigint, name varchar(10)) WITH (keys = ARRAY['nope'])",
                "Column 'nope' specified in property 'keys' doesn't exist in table");
        assertQueryFails(
                "CREATE TABLE bad (id bigint, name varchar(10)) WITH (distributed_by = ARRAY['nope'])",
                "Column 'nope' specified in property 'distributed_by' doesn't exist in table");
        assertQueryFails(
                "CREATE TABLE bad (id bigint, name varchar(10)) WITH (buckets = 4)",
                "Property 'buckets' requires property 'distributed_by'");
        assertQueryFails(
                "CREATE TABLE bad (id bigint, name varchar(10)) WITH (distributed_by = ARRAY['id'], buckets = 0)",
                ".*buckets must be greater than 0.*");
        assertQueryFails(
                "CREATE TABLE bad (id bigint, name varchar(10)) WITH (key_type = 'UNIQUE', keys = ARRAY['id'])",
                "Property 'distributed_by' is required when 'key_type' is UNIQUE");
        assertQueryFails(
                "CREATE TABLE bad (id bigint, name varchar(10)) WITH (key_type = 'UNIQUE', keys = ARRAY['id'], distributed_by = ARRAY['name'])",
                "Column 'name' specified in property 'distributed_by' must be a key column when 'key_type' is UNIQUE");
        assertQueryFails(
                "CREATE TABLE bad (id bigint, v bigint) WITH (key_type = 'AGGREGATE', keys = ARRAY['id'], distributed_by = ARRAY['id'])",
                "Property 'aggregations' must specify an aggregate function for non-key column 'v'");
        assertQueryFails(
                "CREATE TABLE bad (id bigint, v bigint) WITH (key_type = 'AGGREGATE', keys = ARRAY['id'], distributed_by = ARRAY['id'], aggregations = MAP(ARRAY['v'], ARRAY['SUM); DROP']))",
                "Invalid aggregate function 'SUM\\); DROP' for column 'v' in property 'aggregations'");
        assertQueryFails(
                "CREATE TABLE bad (id bigint, v bigint) WITH (aggregations = MAP(ARRAY['v'], ARRAY['SUM']))",
                "Property 'aggregations' is only supported when 'key_type' is AGGREGATE");
        assertQueryFails(
                "CREATE TABLE bad (id bigint) WITH (replication_num = 1, properties = MAP(ARRAY['replication_num'], ARRAY['1']))",
                "Replication number is specified both in 'replication_num' and in 'properties'");
        assertQueryFails(
                "CREATE TABLE bad (id bigint) WITH (key_type = 'CLUSTERED')",
                ".*Invalid value \\[CLUSTERED]. Valid values: \\[DUPLICATE, PRIMARY, UNIQUE, AGGREGATE].*");
        assertQueryFails("CREATE TABLE bad (id bigint, c char(3))", "Unsupported column type: char\\(3\\).*");
        assertQueryFails("CREATE TABLE bad (id bigint, t time(3))", "Unsupported column type: time\\(3\\)");
        assertQueryFails("CREATE TABLE bad (id bigint, t timestamp(3) with time zone)", "Unsupported column type: timestamp\\(3\\) with time zone");
        assertThat(query("SHOW TABLES LIKE 'bad'")).returnsEmptyResult();
    }
}
