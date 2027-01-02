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

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.QueryContext;

public class JdbcTransactionScopeTest {
    static Connection conn(JdbcTransactionTest.RecordingConnection recording) {
        return (Connection) Proxy.newProxyInstance(JdbcTransactionScopeTest.class.getClassLoader(),
                new Class<?>[] { Connection.class }, recording);
    }

    @Test(groups = { "unit" })
    public void testCommitOnlyAfterAllRetainsReleased() throws SQLException {
        JdbcTransactionTest.RecordingConnection recording = new JdbcTransactionTest.RecordingConnection();
        AtomicInteger opened = new AtomicInteger();
        JdbcTransactionScope scope = new JdbcTransactionScope(() -> {
            opened.incrementAndGet();
            return conn(recording);
        }, null, 0L, null);

        scope.retain();
        scope.retain();
        scope.getConnection();
        scope.release(true);
        Assert.assertFalse(recording.calls.contains("commit"), "Must wait for remaining result retain");
        scope.release(true);
        Assert.assertEquals(opened.get(), 1);
        Assert.assertTrue(recording.calls.contains("commit"));
        Assert.assertTrue(recording.calls.contains("close"));
        Assert.assertFalse(recording.calls.contains("rollback"));
    }

    @Test(groups = { "unit" })
    public void testFailureRollsBackImmediatelyAndOnlyOnce() throws SQLException {
        JdbcTransactionTest.RecordingConnection recording = new JdbcTransactionTest.RecordingConnection();
        JdbcTransactionScope scope = new JdbcTransactionScope(() -> conn(recording), null, 0L, null);
        scope.retain();
        scope.retain();
        scope.getConnection();
        scope.release(false);
        Assert.assertTrue(recording.calls.contains("rollback"));
        Assert.assertTrue(recording.calls.contains("close"));
        scope.release(true);
        Assert.assertFalse(recording.calls.contains("commit"));
        Assert.assertEquals(recording.calls.stream().filter("rollback"::equals).count(), 1);
    }

    @Test(groups = { "unit" })
    public void testGroupSharesSameTargetAndFailsAllTargetsTogether() throws SQLException {
        JdbcTransactionTest.RecordingConnection rec1 = new JdbcTransactionTest.RecordingConnection();
        JdbcTransactionTest.RecordingConnection rec2 = new JdbcTransactionTest.RecordingConnection();
        QueryContext context = QueryContext.newContext();
        JdbcTransactionScope scope1 = JdbcTransactionGroup.acquire(context, "g1", "db1",
                () -> conn(rec1), null, 0L, null);
        JdbcTransactionScope same = JdbcTransactionGroup.acquire(context, "g1", "db1",
                () -> conn(rec1), null, 0L, null);
        JdbcTransactionScope scope2 = JdbcTransactionGroup.acquire(context, "g1", "db2",
                () -> conn(rec2), null, 0L, null);
        Assert.assertSame(scope1, same);
        Assert.assertNotSame(scope1, scope2);

        scope1.retain();
        scope2.retain();
        scope1.getConnection();
        scope2.getConnection();
        scope1.release(true);
        scope2.release(true);
        JdbcTransactionGroup.finish(context, true);
        Assert.assertTrue(rec1.calls.contains("commit"));
        Assert.assertTrue(rec2.calls.contains("commit"));
        context.close();

        JdbcTransactionTest.RecordingConnection rec3 = new JdbcTransactionTest.RecordingConnection();
        QueryContext context2 = QueryContext.newContext();
        JdbcTransactionScope scope3 = JdbcTransactionGroup.acquire(context2, "g2", "db3",
                () -> conn(rec3), null, 0L, null);
        scope3.retain();
        scope3.getConnection();
        JdbcTransactionGroup.finish(context2, false);
        Assert.assertTrue(rec3.calls.contains("rollback"));
        Assert.assertFalse(rec3.calls.contains("commit"));
        context2.close();
    }

    @Test(groups = { "unit" })
    public void testGroupFinishDoesNotCommitWhileResultRetained() throws SQLException {
        JdbcTransactionTest.RecordingConnection recording = new JdbcTransactionTest.RecordingConnection();
        QueryContext context = QueryContext.newContext();
        JdbcTransactionScope scope = JdbcTransactionGroup.acquire(context, "g", "db",
                () -> conn(recording), null, 0L, null);
        scope.retain();
        scope.retain();
        scope.getConnection();
        scope.release(true);
        JdbcTransactionGroup.finish(context, true);
        Assert.assertFalse(recording.calls.contains("commit"));
        scope.release(true);
        Assert.assertTrue(recording.calls.contains("commit"));
        context.close();
    }
}
