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

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.testng.Assert;
import org.testng.annotations.Test;

public class JdbcTransactionTest {
    static final class ManualScheduler implements JdbcTransaction.TimeoutScheduler {
        Runnable task;
        final AtomicBoolean cancelled = new AtomicBoolean(false);

        @Override
        public JdbcTransaction.Cancellable schedule(Runnable task, long delayMillis) {
            this.task = task;
            return () -> cancelled.set(true);
        }

        void fire() {
            if (!cancelled.get() && task != null) {
                task.run();
            }
        }
    }

    static final class RecordingConnection implements InvocationHandler {
        final List<String> calls = new ArrayList<>();
        boolean failRollback;
        boolean failCommit;
        boolean failAbort;

        Connection proxy() {
            return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { Connection.class },
                    this);
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            String name = method.getName();
            calls.add(name + (args != null && args.length == 1 ? ":" + args[0] : ""));
            switch (name) {
                case "commit":
                    if (failCommit) {
                        throw new SQLException("commit failed");
                    }
                    return null;
                case "rollback":
                    if (failRollback) {
                        throw new SQLException("rollback failed");
                    }
                    return null;
                case "abort":
                    if (failAbort) {
                        throw new SQLException("abort failed");
                    }
                    return null;
                case "isClosed":
                case "isReadOnly":
                case "getAutoCommit":
                    return false;
                case "hashCode":
                    return System.identityHashCode(proxy);
                case "equals":
                    return proxy == args[0];
                case "toString":
                    return "RecordingConnection";
                default:
                    return null;
            }
        }
    }

    static final class RecordingStatement implements InvocationHandler {
        final AtomicInteger cancelCount = new AtomicInteger();

        Statement proxy() {
            return (Statement) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[] { Statement.class }, this);
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            if ("cancel".equals(method.getName())) {
                cancelCount.incrementAndGet();
            } else if ("hashCode".equals(method.getName())) {
                return System.identityHashCode(proxy);
            } else if ("equals".equals(method.getName())) {
                return proxy == args[0];
            } else if ("toString".equals(method.getName())) {
                return "RecordingStatement";
            }
            return null;
        }
    }

    @Test(groups = { "unit" })
    public void testBeginAppliesOnlyExplicitReadOnlyAndCommitsOnce() throws SQLException {
        RecordingConnection recording = new RecordingConnection();
        Connection conn = recording.proxy();
        ManualScheduler scheduler = new ManualScheduler();

        JdbcTransaction tx = JdbcTransaction.begin(conn, true, 0L, scheduler, null);
        Assert.assertTrue(tx.isActive());
        Assert.assertEquals(recording.calls, java.util.Arrays.asList("setReadOnly:true", "setAutoCommit:false"));

        tx.commit();
        Assert.assertFalse(tx.isActive());
        Assert.assertEquals(recording.calls,
                java.util.Arrays.asList("setReadOnly:true", "setAutoCommit:false", "commit", "close"));
        tx.commit();
        tx.rollback();
        tx.close();
        Assert.assertEquals(recording.calls,
                java.util.Arrays.asList("setReadOnly:true", "setAutoCommit:false", "commit", "close"));
    }

    @Test(groups = { "unit" })
    public void testBeginWithoutReadOnlyDoesNotCallSetter() throws SQLException {
        RecordingConnection recording = new RecordingConnection();
        JdbcTransaction tx = JdbcTransaction.begin(recording.proxy(), null, 0L, new ManualScheduler(), null);
        tx.rollback();
        Assert.assertEquals(recording.calls, java.util.Arrays.asList("setAutoCommit:false", "rollback", "close"));
    }

    @Test(groups = { "unit" })
    public void testCloseRollsBackUnfinishedTransaction() throws SQLException {
        RecordingConnection recording = new RecordingConnection();
        JdbcTransaction tx = JdbcTransaction.begin(recording.proxy(), false, 0L, new ManualScheduler(), null);
        tx.close();
        Assert.assertFalse(tx.isActive());
        Assert.assertEquals(recording.calls,
                java.util.Arrays.asList("setReadOnly:false", "setAutoCommit:false", "rollback", "close"));
    }

    @Test(groups = { "unit" })
    public void testTimeoutCancelsStatementAndRollsBackOnce() throws SQLException {
        RecordingConnection recording = new RecordingConnection();
        RecordingStatement statement = new RecordingStatement();
        ManualScheduler scheduler = new ManualScheduler();
        AtomicInteger callbacks = new AtomicInteger();

        JdbcTransaction tx = JdbcTransaction.begin(recording.proxy(), null, 100L, scheduler, callbacks::incrementAndGet);
        tx.register(statement.proxy());
        scheduler.fire();

        Assert.assertTrue(tx.isTimedOut());
        Assert.assertFalse(tx.isActive());
        Assert.assertEquals(statement.cancelCount.get(), 1);
        Assert.assertEquals(recording.calls,
                java.util.Arrays.asList("setAutoCommit:false", "rollback", "close"));
        Assert.assertEquals(callbacks.get(), 1);

        Assert.assertThrows(SQLException.class, tx::commit);
        tx.rollback();
        Assert.assertEquals(recording.calls,
                java.util.Arrays.asList("setAutoCommit:false", "rollback", "close"));
    }

    @Test(groups = { "unit" })
    public void testCompletedTransactionIgnoresLaterTimeout() throws SQLException {
        RecordingConnection recording = new RecordingConnection();
        ManualScheduler scheduler = new ManualScheduler();
        JdbcTransaction tx = JdbcTransaction.begin(recording.proxy(), null, 100L, scheduler, null);
        tx.commit();
        scheduler.fire();
        Assert.assertEquals(recording.calls,
                java.util.Arrays.asList("setAutoCommit:false", "commit", "close"));
        Assert.assertFalse(tx.isTimedOut());
    }

    @Test(groups = { "unit" })
    public void testRollbackFailureDiscardsConnection() throws SQLException {
        RecordingConnection recording = new RecordingConnection();
        recording.failRollback = true;
        JdbcTransaction tx = JdbcTransaction.begin(recording.proxy(), null, 0L, new ManualScheduler(), null);
        tx.rollback();
        Assert.assertTrue(recording.calls.stream().anyMatch(s -> s.startsWith("abort")),
                "Should abort/dispose connection: " + recording.calls);
        Assert.assertFalse(recording.calls.contains("close"),
                "Must not close/return a dirty connection after rollback failure: " + recording.calls);
        Assert.assertFalse(tx.isActive());
    }

    @Test(groups = { "unit" })
    public void testRollbackAndAbortFailureDoesNotCloseConnection() throws SQLException {
        RecordingConnection recording = new RecordingConnection();
        recording.failRollback = true;
        recording.failAbort = true;
        JdbcTransaction tx = JdbcTransaction.begin(recording.proxy(), null, 0L, new ManualScheduler(), null);
        tx.rollback();
        Assert.assertTrue(recording.calls.stream().anyMatch(s -> s.startsWith("abort")),
                "Should try to abort connection: " + recording.calls);
        Assert.assertFalse(recording.calls.contains("close"),
                "Must not return dirty connection to pool: " + recording.calls);
    }

    @Test(groups = { "unit" })
    public void testCommitFailureRollsBackAndCloses() {
        RecordingConnection recording = new RecordingConnection();
        recording.failCommit = true;
        JdbcTransaction tx;
        try {
            tx = JdbcTransaction.begin(recording.proxy(), null, 0L, new ManualScheduler(), null);
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
        Assert.assertThrows(SQLException.class, tx::commit);
        Assert.assertTrue(recording.calls.contains("rollback"), "Should attempt rollback: " + recording.calls);
        Assert.assertTrue(recording.calls.contains("close"), "Should close connection: " + recording.calls);
    }
}
