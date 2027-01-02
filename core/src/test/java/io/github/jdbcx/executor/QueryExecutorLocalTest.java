/*
 * Copyright 2022-2026, Zhichun Wu
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.jdbcx.executor;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Properties;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Constants;
import io.github.jdbcx.Option;
import io.github.jdbcx.Result;
import io.github.jdbcx.Row;

public class QueryExecutorLocalTest {
    private static Connection newConnection() {
        try {
            return DriverManager.getConnection("jdbc:sqlite::memory:");
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test(groups = { "unit" })
    public void testGettersAndDryRun() throws SQLException {
        Properties config = new Properties();
        QueryExecutor.OPTION_PATH.setValue(config, "target/test-classes/queries/*.sql");
        QueryExecutor.OPTION_RESULT.setValue(config, JdbcExecutor.RESULT_SUMMARY);
        QueryExecutor executor = new QueryExecutor(null, config);
        Assert.assertEquals(executor.getPath(config).endsWith("*.sql"), true);
        Assert.assertEquals(executor.getResultType(config), JdbcExecutor.RESULT_SUMMARY);

        Properties props = new Properties();
        Option.EXEC_DRYRUN.setValue(props, Constants.TRUE_EXPR);
        Result<?> result = executor.execute("select 1", () -> {
            throw new IllegalStateException("should not connect");
        }, props);
        Row row = result.rows().iterator().next();
        Assert.assertEquals(row.value("query").asString(), "select 1");
    }

    @Test(groups = { "unit" })
    public void testInlineQueries() throws SQLException {
        QueryExecutor executor = new QueryExecutor(null, new Properties());
        Properties props = new Properties();

        Result<?> result = executor.execute(
                "--;; q1\nselect 1\n--;; q2\nselect 2", QueryExecutorLocalTest::newConnection, props);
        int count = 0;
        for (Row row : result.rows()) {
            Assert.assertEquals(row.value("query_count").asLong(), 1L);
            Assert.assertEquals(row.value("group").asInt(), count + 1);
            count++;
        }
        Assert.assertEquals(count, 2);

        result = executor.execute(
                "--;; create\ncreate table t(i int)\n--;; insert\ninsert into t values(1),(2)\n--;; select\nselect * from t",
                QueryExecutorLocalTest::newConnection, props);
        count = 0;
        long totalRows = 0L;
        for (Row row : result.rows()) {
            totalRows += row.value("affected_rows").asLong();
            count++;
        }
        Assert.assertEquals(count, 3);
        Assert.assertEquals(totalRows, 2L);

        QueryExecutor.OPTION_RESULT.setValue(props, JdbcExecutor.RESULT_FIRST_QUERY);
        result = executor.execute("--;; q1\nselect 1\n--;; q2\nselect 2", QueryExecutorLocalTest::newConnection,
                props);
        Assert.assertEquals(result.rows().iterator().next().value(0).asInt(), 2);

        QueryExecutor.OPTION_RESULT.setValue(props, JdbcExecutor.RESULT_FIRST);
        result = executor.execute("--;; q1\nselect 1\n--;; q2\nselect 2", QueryExecutorLocalTest::newConnection,
                props);
        Assert.assertEquals(result.rows().iterator().next().value(0).asInt(), 2);

        QueryExecutor.OPTION_RESULT.setValue(props, JdbcExecutor.RESULT_SUMMARY);
        result = executor.execute("   ", QueryExecutorLocalTest::newConnection, props);
        Assert.assertFalse(result.rows().iterator().hasNext());

        Assert.assertThrows(SQLException.class,
                () -> executor.execute("select * from non_existing_table", QueryExecutorLocalTest::newConnection,
                        props));
        Assert.assertThrows(SQLException.class,
                () -> executor.execute("not a sql", QueryExecutorLocalTest::newConnection, props));
    }

    @Test(groups = { "unit" })
    public void testParallelExecution() throws SQLException {
        QueryExecutor executor = new QueryExecutor(null, new Properties());
        Properties props = new Properties();
        Option.EXEC_PARALLELISM.setValue(props, "2");
        Result<?> result = executor.execute("--;; q1\nselect 1\n--;; q2\nselect 2",
                QueryExecutorLocalTest::newConnection, props);
        int count = 0;
        for (Row row : result.rows()) {
            Assert.assertEquals(row.value("query_count").asLong(), 1L);
            count++;
        }
        Assert.assertEquals(count, 2);

        Assert.assertThrows(SQLException.class,
                () -> executor.execute("select * from non_existing_table", QueryExecutorLocalTest::newConnection,
                        props));
    }

    @Test(groups = { "unit" })
    public void testStaticExecute() throws SQLException {
        Assert.assertEquals(QueryExecutor.execute(null, ""), new long[] { 0L, 0L });
        try (Connection conn = newConnection()) {
            long[] stats = QueryExecutor.execute(conn, "select 1");
            Assert.assertEquals(stats, new long[] { 1L, 0L, 0L });
            stats = QueryExecutor.execute(conn, "create table t2(i int)");
            Assert.assertEquals(stats[0], 0L);
            Assert.assertEquals(stats[1], 1L);
            stats = QueryExecutor.execute(conn, "insert into t2 values (1)");
            Assert.assertEquals(stats[0], 0L);
            Assert.assertEquals(stats[1], 1L);
            Assert.assertEquals(stats[2], 1L);
        }
    }
}
