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
package io.github.jdbcx.executor.jdbc;

import java.net.ConnectException;
import java.sql.BatchUpdateException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLWarning;

import org.testng.Assert;
import org.testng.annotations.Test;

public class SqlExceptionUtilsTest {
    @Test(groups = { "unit" })
    public void testClientErrorsAndWarnings() {
        SQLException e = SqlExceptionUtils.clientError("msg");
        Assert.assertEquals(e.getMessage(), "msg");
        Assert.assertEquals(e.getSQLState(), SqlExceptionUtils.SQL_STATE_CLIENT_ERROR);

        e = SqlExceptionUtils.clientError((Throwable) null);
        Assert.assertEquals(e.getMessage(), "Unknown error");
        e = SqlExceptionUtils.clientError(new SQLException("x"));
        Assert.assertEquals(e.getMessage(), "x");
        e = SqlExceptionUtils.clientError(new RuntimeException("r", new IllegalStateException("c")));
        Assert.assertEquals(e.getMessage(), "r");
        Assert.assertTrue(e.getCause() instanceof IllegalStateException);
        e = SqlExceptionUtils.clientError(new RuntimeException("r2"));
        Assert.assertEquals(e.getMessage(), "r2");
        Assert.assertTrue(e.getCause() instanceof RuntimeException);
        e = SqlExceptionUtils.clientError("m", new RuntimeException("c"));
        Assert.assertTrue(e.getCause() instanceof RuntimeException);

        SQLWarning w = SqlExceptionUtils.clientWarning("wmsg");
        Assert.assertEquals(w.getMessage(), "wmsg");
        Assert.assertEquals(w.getSQLState(), SqlExceptionUtils.SQL_STATE_CLIENT_ERROR);
        w = SqlExceptionUtils.clientWarning((Throwable) null);
        Assert.assertEquals(w.getMessage(), "Unknown error");
        w = SqlExceptionUtils.clientWarning(new SQLWarning("wx"));
        Assert.assertEquals(w.getMessage(), "wx");
        w = SqlExceptionUtils.clientWarning(new RuntimeException("wr", new IllegalStateException("wc")));
        Assert.assertEquals(w.getMessage(), "wr");
        Assert.assertTrue(w.getCause() instanceof IllegalStateException);
        w = SqlExceptionUtils.clientWarning(new RuntimeException("wr2"));
        Assert.assertTrue(w.getCause() instanceof RuntimeException);
        w = SqlExceptionUtils.clientWarning("wm", new RuntimeException("wc"));
        Assert.assertTrue(w.getCause() instanceof RuntimeException);
    }

    @Test(groups = { "unit" })
    public void testHandle() {
        Assert.assertEquals(SqlExceptionUtils.handle((Exception) null).getMessage(), "Unknown error");

        SQLException sql = new SQLException("sql");
        Assert.assertSame(SqlExceptionUtils.handle(sql), sql);
        Assert.assertEquals(SqlExceptionUtils.handle(new ConnectException("down")).getSQLState(),
                SqlExceptionUtils.SQL_STATE_CONNECTION_EXCEPTION);
        Assert.assertEquals(SqlExceptionUtils.handle(new RuntimeException("x", new ConnectException("down")))
                .getSQLState(), SqlExceptionUtils.SQL_STATE_CONNECTION_EXCEPTION);
        Assert.assertEquals(SqlExceptionUtils.handle(new RuntimeException("x")).getSQLState(),
                SqlExceptionUtils.SQL_STATE_SQL_ERROR);

        Assert.assertEquals(SqlExceptionUtils.handle((Throwable) null).getMessage(), "Unknown error");
        SQLException handled = SqlExceptionUtils.handle(new RuntimeException("r"),
                new SQLException("s"), new RuntimeException("r2", new SQLException("s2")),
                new IllegalStateException("r3"), null);
        Assert.assertTrue(handled.getMessage().contains("r"));
        SQLException next = handled.getNextException();
        Assert.assertEquals(next.getMessage(), "s");
        next = next.getNextException();
        Assert.assertEquals(next.getMessage(), "s2");
        next = next.getNextException();
        Assert.assertTrue(next.getMessage().contains("r3"));
        Assert.assertEquals(next.getNextException().getMessage(), "Unknown error");

        SQLException withCauses = SqlExceptionUtils.handle(new RuntimeException("outer",
                new IllegalStateException("inner", new SQLException("root"))));
        Assert.assertEquals(withCauses.getMessage(), "outer");
    }

    @Test(groups = { "unit" })
    public void testBatchUpdate() {
        long[] counts = new long[] { 1L, 2L };
        BatchUpdateException e = SqlExceptionUtils.batchUpdateError(null, counts);
        Assert.assertEquals(e.getSQLState(), SqlExceptionUtils.SQL_STATE_CLIENT_ERROR);
        Assert.assertEquals(e.getLargeUpdateCounts(), counts);

        BatchUpdateException existing = new BatchUpdateException("tmp", new int[0]);
        Assert.assertSame(SqlExceptionUtils.batchUpdateError(existing, counts), existing);

        e = SqlExceptionUtils.batchUpdateError(new SQLException("sql", "state", 7), counts);
        Assert.assertEquals(e.getMessage(), "sql");
        Assert.assertEquals(e.getSQLState(), "state");
        Assert.assertEquals(e.getErrorCode(), 7);
        Assert.assertEquals(e.getLargeUpdateCounts(), counts);

        e = SqlExceptionUtils.batchUpdateError(new RuntimeException("x", new SQLException("cause", "s2", 9)),
                counts);
        Assert.assertEquals(e.getMessage(), "cause");
        Assert.assertEquals(e.getSQLState(), "s2");
        Assert.assertEquals(e.getErrorCode(), 9);

        e = SqlExceptionUtils.batchUpdateError(new RuntimeException("boom"), counts);
        Assert.assertEquals(e.getMessage(), "Unexpected error");
        Assert.assertEquals(e.getSQLState(), SqlExceptionUtils.SQL_STATE_SQL_ERROR);
        Assert.assertTrue(e.getCause() instanceof RuntimeException);

        BatchUpdateException q = SqlExceptionUtils.queryInBatchError(new int[] { 1 });
        Assert.assertEquals(q.getUpdateCounts(), new int[] { 1 });
        q = SqlExceptionUtils.queryInBatchError(new long[] { 2L });
        Assert.assertEquals(q.getLargeUpdateCounts(), new long[] { 2L });
    }

    @Test(groups = { "unit" })
    public void testOtherErrors() {
        Assert.assertNull(SqlExceptionUtils.consolidate(null, null));
        SQLWarning w1 = new SQLWarning("w1");
        SQLWarning w2 = new SQLWarning("w2");
        Assert.assertSame(SqlExceptionUtils.consolidate(w1, null), w1);
        Assert.assertSame(SqlExceptionUtils.consolidate(w1, w2), w1);
        Assert.assertSame(w1.getNextWarning(), w2);
        Assert.assertSame(SqlExceptionUtils.consolidate(null, w2), w2);

        Assert.assertNotNull(SqlExceptionUtils.undeterminedExecutionError());
        Assert.assertNotNull(SqlExceptionUtils.unknownError());
        Assert.assertNotNull(SqlExceptionUtils.unknownWarning());

        SQLException cancel = SqlExceptionUtils.forCancellation(new RuntimeException("cancel"));
        Assert.assertEquals(cancel.getSQLState(), SqlExceptionUtils.SQL_STATE_OPERATION_CANCELLED);
        Assert.assertTrue(cancel.getCause() instanceof RuntimeException);
        cancel = SqlExceptionUtils.forCancellation(new RuntimeException("cancel",
                new IllegalStateException("cause")));
        Assert.assertTrue(cancel.getCause() instanceof IllegalStateException);

        SQLFeatureNotSupportedException unsupported = SqlExceptionUtils.unsupportedError("no");
        Assert.assertEquals(unsupported.getMessage(), "no");
        Assert.assertEquals(unsupported.getSQLState(), SqlExceptionUtils.SQL_STATE_FEATURE_NOT_SUPPORTED);
    }
}
