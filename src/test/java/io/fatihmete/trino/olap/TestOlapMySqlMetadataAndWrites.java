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

import io.trino.testing.MaterializedRow;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;

class TestOlapMySqlMetadataAndWrites
        extends BaseOlapMySqlTest
{
    @Override
    protected void setUpTables()
    {
        onRemote("CREATE TABLE ${schema}.items (id BIGINT, name VARCHAR(20)) DUPLICATE KEY (id) DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        onRemote("INSERT INTO ${schema}.items VALUES (1, 'one'), (2, 'two'), (3, 'three')");
    }

    @Test
    void testSystemDatabasesAreHidden()
    {
        // make sure the statistics database exists
        onRemote("ANALYZE TABLE ${schema}.items");
        String[] systemDatabases = isDoris() ? new String[] {"mysql", "__internal_schema"} : new String[] {"sys", "_statistics_"};
        // the statistics database of StarRocks is created some time after startup
        assertThat(queryRemote("SHOW DATABASES").stream().map(row -> row.getFirst().toString())).contains(systemDatabases[0]);
        assertThat(computeActual("SHOW SCHEMAS").getOnlyColumnAsSet())
                .contains(schema, "information_schema")
                .doesNotContain((Object[]) systemDatabases);
        // Trino's own information_schema is the only one visible
        assertThat(query("SELECT count(*) FROM information_schema.schemata WHERE schema_name IN ('sys', '_statistics_', 'mysql', '__internal_schema')")).matches("VALUES BIGINT '0'");
    }

    /**
     * The types of a query result, as read for the query table function. StarRocks reports a decimal there with a
     * precision that is two too large, and a 128-bit integer as a short CHAR.
     */
    @Test
    void testQueryTableFunctionResultTypes()
    {
        onRemote(
                """
                CREATE TABLE ${schema}.result_types (id INT, d DECIMAL(15, 2), w DECIMAL(38, 10), z DECIMAL(10, 0), s VARCHAR(20), b BIGINT, f DOUBLE, l LARGEINT)
                DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ('replication_num' = '1')
                """);
        onRemote(
                """
                INSERT INTO ${schema}.result_types VALUES
                (1, 9999999999999.99, 4999999999999999999999999999.9999999999, 9999999999, 'apple', 5, 1.5, 170141183460469231731687303715884105727),
                (2, 9999999999999.99, 4999999999999999999999999999.9999999999, -1, 'pear', 1, 2.5, -170141183460469231731687303715884105728),
                (3, -0.01, NULL, NULL, NULL, NULL, NULL, NULL)
                """);
        String remote = "SELECT sum(d) sum_d, avg(d) avg_d, min(d) min_d, max(d) max_d, sum(w) sum_w, sum(z) sum_z, count(*) cnt, count(d) cnt_d, " +
                "max(s) max_s, sum(b) sum_b, avg(b) avg_b, sum(f) sum_f, d * 2 twice, max(l) max_l, min(l) min_l " +
                "FROM " + schema + ".result_types WHERE id < 3 GROUP BY d";
        assertThat(query("SELECT * FROM TABLE(system.query(query => '" + remote + "'))"))
                .matches(
                        """
                        VALUES (
                            CAST(19999999999999.98 AS decimal(38, 2)),
                            CAST(9999999999999.99 AS decimal(38, ${average})),
                            CAST(9999999999999.99 AS decimal(15, 2)),
                            CAST(9999999999999.99 AS decimal(15, 2)),
                            CAST('9999999999999999999999999999.9999999998' AS decimal(38, 10)),
                            CAST(9999999998 AS decimal(38, 0)),
                            BIGINT '2',
                            BIGINT '2',
                            CAST('pear' AS ${text}),
                            BIGINT '6',
                            3e0,
                            4e0,
                            CAST(19999999999999.98 AS decimal(${product}, 2)),
                            VARCHAR '170141183460469231731687303715884105727',
                            VARCHAR '-170141183460469231731687303715884105728')
                        """
                                .replace("${average}", isDoris() ? "4" : "8")
                                .replace("${text}", isDoris() ? "varchar" : "varchar(64)")
                                .replace("${product}", isDoris() ? "18" : "24"));
        // the result can be used like any other relation
        assertThat(query("SELECT sum_d + 1, max_l FROM TABLE(system.query(query => '" + remote + "')) WHERE sum_d > 1 AND max_l = '170141183460469231731687303715884105727'"))
                .matches("VALUES (CAST(19999999999999.98 AS decimal(38, 2)) + 1, VARCHAR '170141183460469231731687303715884105727')");
        // a decimal column of a table keeps its own type
        assertThat(query("SELECT d, w, z FROM TABLE(system.query(query => 'SELECT d, w, z FROM " + schema + ".result_types WHERE id = 3'))"))
                .matches("VALUES (CAST(-0.01 AS decimal(15, 2)), CAST(NULL AS decimal(38, 10)), CAST(NULL AS decimal(10, 0)))");
        if (isDoris()) {
            // the remote type of a sum has more than 38 digits there, and a value that needs them fails the query
            assertThat(query("SELECT * FROM TABLE(system.query(query => 'SELECT sum(w * 100) FROM " + schema + ".result_types'))"))
                    .failure().hasMessageContaining("out of range for decimal(38,10)");
        }
        onRemote("DROP TABLE ${schema}.result_types");
    }

    @Test
    void testQueryTableFunction()
    {
        assertThat(query("SELECT * FROM TABLE(system.query(query => 'SELECT name, length(name) AS len FROM " + schema + ".items WHERE id = 3'))"))
                .skippingTypesCheck()
                .matches("VALUES ('three', 5)");
        // remote-only syntax passes through untouched
        assertThat(query("SELECT * FROM TABLE(system.query(query => 'SELECT CAST(cardinality([1, 2, 3]) AS INT) AS n'))"))
                .skippingTypesCheck()
                .matches("VALUES 3");
    }

    @Test
    void testExecuteProcedure()
    {
        assertUpdate("CALL system.execute('CREATE TABLE " + schema + ".via_execute (id INT) DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES (''replication_num'' = ''1'')')");
        assertThat(query("SHOW TABLES LIKE 'via_execute'")).skippingTypesCheck().matches("VALUES 'via_execute'");
        assertUpdate("CALL system.execute('DROP TABLE " + schema + ".via_execute')");
    }

    @Test
    void testInsertIsNonTransactionalByDefault()
    {
        assertThat(computeActual("SHOW SESSION LIKE 'olap.non_transactional_insert'").getMaterializedRows().getFirst().getField(1)).isEqualTo("true");
        assertThat(computeActual("SHOW SESSION LIKE 'olap.write_batch_size'").getMaterializedRows().getFirst().getField(1)).isEqualTo("10000");

        assertUpdate("CREATE TABLE inserted (id bigint, name varchar(25), comment varchar(152)) WITH (distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO inserted SELECT nationkey, name, comment FROM tpch.tiny.nation", 25);
        assertUpdate("INSERT INTO inserted SELECT custkey, name, comment FROM tpch.tiny.customer", 1500);
        assertThat(query("SELECT count(*), count(DISTINCT name), sum(id) FROM inserted"))
                .matches("SELECT BIGINT '1525', BIGINT '1525', (SELECT sum(nationkey) FROM tpch.tiny.nation) + (SELECT sum(custkey) FROM tpch.tiny.customer)");
        assertUpdate("DROP TABLE inserted");
    }

    @Test
    void testTransactionalInsertAndSmallBatches()
    {
        io.trino.Session session = io.trino.Session.builder(getSession())
                .setCatalogSessionProperty("olap", "non_transactional_insert", "false")
                .setCatalogSessionProperty("olap", "write_batch_size", "7")
                .build();
        assertUpdate("CREATE TABLE inserted_tx (id bigint, name varchar(25)) WITH (key_type = '" + uniqueKeyType() + "', keys = ARRAY['id'], distributed_by = ARRAY['id'])");
        assertUpdate(session, "INSERT INTO inserted_tx SELECT nationkey, name FROM tpch.tiny.nation", 25);
        assertThat(query("SELECT count(*), sum(id) FROM inserted_tx")).matches("VALUES (BIGINT '25', BIGINT '300')");
        assertThat(query("SHOW TABLES LIKE 'tmp_trino_%'")).returnsEmptyResult();
        assertUpdate("DROP TABLE inserted_tx");
    }

    @Test
    void testDeleteAndUpdate()
    {
        assertUpdate("CREATE TABLE dml (id bigint, name varchar(10), amount bigint) WITH (key_type = '" + uniqueKeyType() + "', keys = ARRAY['id'], distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO dml VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30), (4, 'd', 40), (5, 'e', 50), (6, 'f', 60)", 6);

        // a single remote statement
        assertUpdate("DELETE FROM dml WHERE id = 1", 1);
        assertUpdate("DELETE FROM dml WHERE name = 'b'", 1);
        assertUpdate("UPDATE dml SET amount = 31 WHERE id = 3", 1);
        assertUpdate("UPDATE dml SET name = 'D' WHERE name = 'd'", 1);
        assertThat(query("SELECT * FROM dml")).skippingTypesCheck().matches("VALUES (BIGINT '3', 'c', BIGINT '31'), (4, 'D', 40), (5, 'e', 50), (6, 'f', 60)");

        // row by row, identified by the table key
        assertUpdate("UPDATE dml SET amount = amount + 1 WHERE name IN ('c', 'D')", 2);
        assertUpdate("DELETE FROM dml WHERE amount % 10 = 0 AND id > 5", 1);
        assertThat(query("SELECT * FROM dml")).skippingTypesCheck().matches("VALUES (BIGINT '3', 'c', BIGINT '32'), (4, 'D', 41), (5, 'e', 50)");

        assertUpdate(
                """
                MERGE INTO dml t USING (VALUES (3, 'c3', 1), (5, 'gone', 0), (7, 'new', 70)) s(id, name, amount) ON t.id = s.id
                WHEN MATCHED AND s.amount = 0 THEN DELETE
                WHEN MATCHED THEN UPDATE SET name = s.name, amount = t.amount + s.amount
                WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.name, s.amount)
                """,
                3);
        assertThat(query("SELECT * FROM dml")).skippingTypesCheck().matches("VALUES (BIGINT '3', 'c3', BIGINT '33'), (4, 'D', 41), (7, 'new', 70)");

        assertUpdate("DELETE FROM dml");
        assertThat(query("SELECT count(*) FROM dml")).matches("VALUES BIGINT '0'");
        assertUpdate("DROP TABLE dml");
    }

    @Test
    void testDeleteAndUpdateOnDuplicateKeyTable()
    {
        assertUpdate("CREATE TABLE dml_dup (id bigint, name varchar(10), amount bigint) WITH (distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO dml_dup VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)", 3);
        // a DELETE that is a single remote statement works on every table model
        // StarRocks records such a DELETE as a predicate and reports no row count for it
        computeActual("DELETE FROM dml_dup WHERE id = 1");
        computeActual("DELETE FROM dml_dup WHERE name = 'b'");
        assertThat(query("SELECT id FROM dml_dup")).matches("VALUES BIGINT '3'");
        // rows of a table without a unique key cannot be identified
        assertQueryFails("DELETE FROM dml_dup WHERE amount % 10 = 0", "The connector can not perform merge on the target table without primary keys");
        assertQueryFails("UPDATE dml_dup SET amount = amount + 1", "The connector can not perform merge on the target table without primary keys");
        assertUpdate("DROP TABLE dml_dup");
    }

    /**
     * Expressions that can be evaluated remotely must neither reach the target of a row by row change nor a DELETE
     * that StarRocks does not accept with them.
     */
    @Test
    void testChangesWithExpressions()
    {
        for (String keyType : isDoris() ? List.of("UNIQUE") : List.of("PRIMARY", "UNIQUE")) {
            String table = "dml_expressions_" + keyType.toLowerCase(ENGLISH);
            assertUpdate("CREATE TABLE " + table + " (id bigint NOT NULL, i integer, b bigint, name varchar(10), long_name varchar(30), m decimal(10, 2)) " +
                    "WITH (key_type = '" + keyType + "', keys = ARRAY['id'], distributed_by = ARRAY['id'])");
            for (String condition : List.of("name LIKE 'a%'", "i = b", "b % 10 = 0", "m * i > 50", "coalesce(name, 'none') = 'none'", "NOT (name LIKE 'a%' OR i = 4)")) {
                assertUpdate("INSERT INTO " + table + " VALUES (1, 1, 10, 'a', 'x', 10), (2, 2, 2, 'b', 'y', 2), (3, 3, 30, 'ab', 'z', 30), (4, 4, 5, NULL, NULL, 1), (5, NULL, NULL, 'c', '', NULL)", 5);
                List<MaterializedRow> remaining = computeActual("SELECT id FROM " + table + " WHERE (" + condition + ") IS DISTINCT FROM true").getMaterializedRows();
                assertThat(remaining).describedAs(condition).hasSizeBetween(1, 4);
                assertUpdate("DELETE FROM " + table + " WHERE " + condition, 5 - remaining.size());
                assertEqualsIgnoreOrder(computeActual("SELECT id FROM " + table).getMaterializedRows(), remaining, condition);
                assertUpdate("TRUNCATE TABLE " + table);
            }
            if (keyType.equals(uniqueKeyType())) {
                assertUpdate("INSERT INTO " + table + " VALUES (1, 1, 10, 'a', 'x', 10), (2, 2, 2, 'b', 'y', 2), (3, NULL, 30, NULL, 'z', NULL)", 3);
                // columns of different width, for which Trino adds a cast
                assertUpdate("UPDATE " + table + " SET b = i, long_name = name", 3);
                assertUpdate("UPDATE " + table + " SET m = m + 1 WHERE coalesce(i, 0) < 2", 2);
                assertUpdate("UPDATE " + table + " SET i = 7 WHERE CAST(i AS bigint) * 2 = 4", 1);
                assertThat(query("SELECT * FROM " + table)).skippingTypesCheck()
                        .matches("VALUES (BIGINT '1', 1, BIGINT '1', 'a', 'a', 11.00), (2, 7, 2, 'b', 'b', 2.00), (3, NULL, NULL, NULL, NULL, NULL)");
                assertUpdate("MERGE INTO " + table + " t USING (SELECT id, CAST(id AS decimal(10, 0)) * 2 AS twice FROM " + table + ") s ON t.id = s.id " +
                        "WHEN MATCHED AND t.id % 3 = 0 THEN DELETE WHEN MATCHED THEN UPDATE SET m = t.m * 2 + s.twice, b = t.i", 3);
                assertThat(query("SELECT * FROM " + table)).skippingTypesCheck()
                        .matches("VALUES (BIGINT '1', 1, BIGINT '1', 'a', 'a', 24.00), (2, 7, 7, 'b', 'b', 8.00)");
            }
            assertUpdate("DROP TABLE " + table);
        }
        // without a key the rows cannot be identified, and nothing is deleted
        assertUpdate("CREATE TABLE dml_expressions (id bigint, name varchar(10)) WITH (distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO dml_expressions VALUES (1, 'a'), (2, 'b')", 2);
        assertQueryFails("DELETE FROM dml_expressions WHERE name LIKE 'a%'", "The connector can not perform merge on the target table without primary keys");
        assertThat(query("SELECT count(*) FROM dml_expressions")).matches("VALUES BIGINT '2'");
        assertUpdate("DROP TABLE dml_expressions");
    }

    @Test
    void testRenameAndCommentTable()
    {
        assertUpdate("CREATE TABLE to_rename (id bigint)");
        assertUpdate("ALTER TABLE to_rename RENAME TO renamed");
        assertThat(query("SHOW TABLES LIKE 'renamed'")).skippingTypesCheck().matches("VALUES 'renamed'");
        assertUpdate("COMMENT ON TABLE renamed IS 'new comment'");
        assertThat(computeScalar("SELECT comment FROM system.metadata.table_comments WHERE schema_name = '" + schema + "' AND table_name = 'renamed'")).isEqualTo("new comment");
        assertUpdate("DROP TABLE renamed");
    }

    @Test
    void testAddColumn()
    {
        assertUpdate("CREATE TABLE add_col (id bigint, name varchar(10)) WITH (distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO add_col VALUES (1, 'a')", 1);
        assertUpdate("ALTER TABLE add_col ADD COLUMN amount decimal(10, 2)");
        assertUpdate("ALTER TABLE add_col ADD COLUMN note varchar COMMENT 'a note' AFTER name");
        assertUpdate("INSERT INTO add_col VALUES (2, 'b', 'n', 1.50)", 1);
        assertThat(query("SELECT id, note, name, amount FROM add_col"))
                .skippingTypesCheck()
                .matches("VALUES (BIGINT '1', NULL, 'a', NULL), (2, 'n', 'b', 1.50)");
        assertUpdate("DROP TABLE add_col");
    }

    @Test
    void testRenameColumn()
    {
        assertUpdate("CREATE TABLE rename_col (id bigint, name varchar(10), amount decimal(10, 2)) WITH (key_type = '" + uniqueKeyType() + "', keys = ARRAY['id'], distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO rename_col VALUES (1, 'a', 1.50), (2, 'b', NULL)", 2);
        assertUpdate("ALTER TABLE rename_col RENAME COLUMN name TO \"müşteri adı\"");
        assertThat(query("SELECT id FROM rename_col WHERE \"müşteri adı\" = 'b'")).matches("VALUES BIGINT '2'").isFullyPushedDown();
        assertQueryFails("SELECT name FROM rename_col", ".*Column 'name' cannot be resolved");
        // the key column, which is also what the rows are distributed by
        assertUpdate("ALTER TABLE rename_col RENAME COLUMN id TO \"select\"");
        assertUpdate("INSERT INTO rename_col VALUES (2, 'B', 2.50), (3, 'c', 3.50)", 2);
        assertUpdate("UPDATE rename_col SET amount = amount + 1 WHERE \"select\" = 3", 1);
        assertThat(query("SELECT * FROM rename_col"))
                .skippingTypesCheck()
                .matches("VALUES (BIGINT '1', 'a', 1.50), (2, 'B', 2.50), (3, 'c', 4.50)");
        // a name that is taken, or that differs only in case
        assertQueryFails("ALTER TABLE rename_col RENAME COLUMN amount TO \"select\"", ".*Column 'select' already exists");
        assertQueryFails("ALTER TABLE rename_col RENAME COLUMN amount TO \"SELECT\"", ".*Column 'select' already exists");
        assertQueryFails("ALTER TABLE rename_col RENAME COLUMN missing TO other", ".*Column 'missing' does not exist");
        assertThat(query("SELECT count(\"select\"), sum(amount) FROM rename_col")).skippingTypesCheck().matches("VALUES (BIGINT '3', 8.50)");
        assertUpdate("DROP TABLE rename_col");
    }

    @Test
    void testDropColumn()
    {
        assertUpdate("CREATE TABLE drop_col (id bigint, name varchar(10), amount decimal(10, 2), note varchar(10)) WITH (key_type = '" + uniqueKeyType() + "', keys = ARRAY['id'], distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO drop_col VALUES (1, 'a', 1.50, 'x'), (2, 'b', 2.50, 'y')", 2);
        assertUpdate("ALTER TABLE drop_col DROP COLUMN name");
        assertUpdate("INSERT INTO drop_col VALUES (3, 3.50, 'z')", 1);
        assertThat(query("SELECT * FROM drop_col")).skippingTypesCheck().matches("VALUES (BIGINT '1', 1.50, 'x'), (2, 2.50, 'y'), (3, 3.50, 'z')");
        // a column of the same name and another type does not bring the old values back
        assertUpdate("ALTER TABLE drop_col ADD COLUMN name integer");
        assertThat(query("SELECT id, name FROM drop_col")).matches("VALUES (BIGINT '1', CAST(NULL AS integer)), (2, NULL), (3, NULL)");
        // refused by the remote database: the key, and what the rows are distributed by
        assertQueryFails("ALTER TABLE drop_col DROP COLUMN id", isDoris() ? ".*Can not drop partition or distribution column : id" : "(?s).*Can not drop key column in primary data model table.*");
        assertQueryFails("ALTER TABLE drop_col DROP COLUMN missing", ".*Column 'missing' does not exist");
        assertThat(query("SELECT count(*), sum(amount) FROM drop_col")).skippingTypesCheck().matches("VALUES (BIGINT '3', 7.50)");
        assertUpdate("DROP TABLE drop_col");

        assertUpdate("CREATE TABLE drop_distribution (id bigint, name varchar(10)) WITH (distributed_by = ARRAY['name'])");
        assertQueryFails("ALTER TABLE drop_distribution DROP COLUMN name", isDoris() ? ".*Can not drop partition or distribution column : name" : "(?s).*Distribution column\\[name] cannot be dropped.*");
        assertUpdate("DROP TABLE drop_distribution");
    }

    /**
     * Dropping a sort key column takes a job that rewrites the table and runs for seconds. The statement must not
     * end before that: the column would still be there, and the next change of the table would be refused.
     */
    @Test
    void testDropColumnWaitsForTheRemoteJob()
    {
        onRemote("CREATE TABLE ${schema}.drop_slow (id BIGINT, a INT, b INT, c INT) DUPLICATE KEY (id, a) DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        assertUpdate("INSERT INTO drop_slow VALUES (1, 10, 100, 1000), (2, 20, 200, 2000)", 2);
        // jobs that are finished at once, within the same second as the slow one
        assertUpdate("ALTER TABLE drop_slow DROP COLUMN c");
        assertUpdate("ALTER TABLE drop_slow ADD COLUMN d integer");
        assertUpdate("ALTER TABLE drop_slow DROP COLUMN a");
        assertThat(queryRemote("DESC ${schema}.drop_slow").stream().map(List::getFirst)).containsExactly("id", "b", "d");
        assertUpdate("INSERT INTO drop_slow VALUES (3, 300, 3)", 1);
        assertUpdate("ALTER TABLE drop_slow DROP COLUMN d");
        assertThat(query("SELECT * FROM drop_slow")).matches("VALUES (BIGINT '1', 100), (2, 200), (3, 300)");
        assertUpdate("DROP TABLE drop_slow");
    }

    @Test
    void testUnsupportedColumnChanges()
    {
        assertUpdate("CREATE TABLE change_type (id bigint, n integer NOT NULL) WITH (distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO change_type VALUES (1, 10)", 1);
        assertQueryFails("ALTER TABLE change_type ALTER COLUMN n SET DATA TYPE bigint", "This connector does not support setting column types");
        assertQueryFails("ALTER TABLE change_type ALTER COLUMN n DROP NOT NULL", "This connector does not support dropping a not null constraint");
        assertThat(query("SELECT id, n FROM change_type")).matches("VALUES (BIGINT '1', 10)");
        assertUpdate("DROP TABLE change_type");
    }

    @Test
    void testTruncate()
    {
        assertUpdate("CREATE TABLE to_truncate (id bigint, name varchar(10), extra integer) WITH (distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO to_truncate VALUES (1, 'a', 1), (2, 'b', 2)", 2);
        assertUpdate("TRUNCATE TABLE to_truncate");
        assertThat(query("SELECT count(*) FROM to_truncate")).matches("VALUES BIGINT '0'");
        assertUpdate("DROP TABLE to_truncate");
    }

    @Test
    void testCreateAndDropSchema()
    {
        String name = schema + "_extra";
        assertUpdate("CREATE SCHEMA " + name);
        assertThat(computeActual("SHOW SCHEMAS").getOnlyColumnAsSet()).contains(name);
        assertUpdate("CREATE TABLE " + name + ".t (id bigint)");
        assertUpdate("DROP TABLE " + name + ".t");
        assertUpdate("DROP SCHEMA " + name);
        assertThat(computeActual("SHOW SCHEMAS").getOnlyColumnAsSet()).doesNotContain(name);
    }

    @Test
    void testReadView()
    {
        onRemote("CREATE VIEW ${schema}.items_view AS SELECT id, name FROM ${schema}.items WHERE id > 1");
        assertThat(query("SELECT name FROM items_view WHERE name = 'two'")).skippingTypesCheck().matches("VALUES 'two'").isFullyPushedDown();
        assertThat((String) computeScalar("SHOW CREATE TABLE items_view")).doesNotContain("key_type");
        onRemote("DROP VIEW ${schema}.items_view");
    }

    @Test
    void testTableStatistics()
    {
        assertThat(query("SHOW STATS FOR items")).result().matches(result -> !result.getMaterializedRows().isEmpty());
    }
}
