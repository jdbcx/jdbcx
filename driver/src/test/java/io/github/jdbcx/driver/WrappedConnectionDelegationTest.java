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
package io.github.jdbcx.driver;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Savepoint;
import java.sql.Statement;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.DriverExtension;
import io.github.jdbcx.WrappedDriver;

public class WrappedConnectionDelegationTest {
    interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static void attempt(ThrowingRunnable task) {
        try {
            task.run();
        } catch (Exception expected) {
            // some operations are optional and not supported by SQLite
        }
    }

    private static WrappedConnection newConnection() throws SQLException {
        return (WrappedConnection) new WrappedDriver().connect("jdbcx:sqlite::memory:", new Properties());
    }

    @Test(groups = { "unit" })
    public void testConnectionDelegation() throws Exception {
        try (Connection raw = DriverManager.getConnection("jdbc:sqlite::memory:");
                WrappedConnection wrapped = new WrappedConnection(raw);
                WrappedConnection nested = new WrappedConnection(wrapped)) {
            Assert.assertNotNull(nested.getManager());
            Assert.assertFalse(nested.isClosed());
        }

        final AtomicInteger closed = new AtomicInteger();
        final AutoCloseable resource = closed::incrementAndGet;
        WrappedConnection conn = newConnection();
        Assert.assertSame(conn.add(resource), resource);
        Assert.assertSame(conn.get(AutoCloseable.class), resource);
        Assert.assertSame(conn.get(AutoCloseable.class, r -> r == resource), resource);
        Assert.assertNull(conn.get(java.io.Closeable.class));
        Assert.assertNull(conn.get(null));
        Assert.assertNotNull(conn.getDialect());

        attempt(() -> conn.unwrap(org.sqlite.SQLiteConnection.class));
        attempt(() -> conn.unwrap(Connection.class));
        attempt(() -> conn.isWrapperFor(org.sqlite.SQLiteConnection.class));
        Assert.assertFalse(conn.isWrapperFor(String.class));

        attempt(() -> conn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY).close());
        attempt(() -> conn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY,
                ResultSet.HOLD_CURSORS_OVER_COMMIT).close());
        attempt(() -> conn.prepareStatement("select 1").close());
        attempt(() -> conn.prepareStatement("select 1", ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY).close());
        attempt(() -> conn.prepareStatement("select 1", ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY, ResultSet.HOLD_CURSORS_OVER_COMMIT).close());
        attempt(() -> conn.prepareStatement("select 1", Statement.RETURN_GENERATED_KEYS).close());
        attempt(() -> conn.prepareStatement("select 1", new int[] { 1 }).close());
        attempt(() -> conn.prepareStatement("select 1", new String[] { "id" }).close());
        attempt(() -> conn.prepareCall("select 1").close());
        attempt(() -> conn.prepareCall("select 1", ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY).close());
        attempt(() -> conn.prepareCall("select 1", ResultSet.TYPE_FORWARD_ONLY,
                ResultSet.CONCUR_READ_ONLY, ResultSet.HOLD_CURSORS_OVER_COMMIT).close());
        attempt(() -> Assert.assertNotNull(conn.nativeSQL("select 1")));

        conn.setAutoCommit(false);
        Assert.assertFalse(conn.getAutoCommit());
        conn.commit();
        conn.rollback();
        conn.setAutoCommit(true);
        Assert.assertTrue(conn.getAutoCommit());

        attempt(() -> conn.setReadOnly(true));
        attempt(() -> conn.isReadOnly());
        attempt(() -> conn.setCatalog(conn.getCatalog()));
        attempt(() -> conn.getCatalog());
        attempt(() -> conn.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED));
        attempt(() -> conn.getTransactionIsolation());
        attempt(() -> conn.setHoldability(ResultSet.HOLD_CURSORS_OVER_COMMIT));
        attempt(() -> conn.getHoldability());
        attempt(() -> conn.setTypeMap(Collections.emptyMap()));
        attempt(() -> conn.getTypeMap());
        attempt(() -> conn.setSchema("main"));
        attempt(() -> conn.getSchema());
        attempt(() -> conn.isValid(1));

        attempt(() -> {
            Savepoint sp = conn.setSavepoint();
            conn.rollback(sp);
        });
        attempt(() -> {
            Savepoint sp = conn.setSavepoint("sp");
            conn.releaseSavepoint(sp);
        });
        attempt(() -> conn.createClob());
        attempt(() -> conn.createBlob());
        attempt(() -> conn.createNClob());
        attempt(() -> conn.createSQLXML());
        attempt(() -> conn.createArrayOf("VARCHAR", new Object[] { "a" }));
        attempt(() -> conn.createStruct("T", new Object[] { "a" }));
        attempt(() -> conn.setClientInfo("name", "value"));
        attempt(() -> conn.setClientInfo(new Properties()));
        attempt(() -> conn.getClientInfo("name"));
        attempt(() -> conn.getClientInfo());

        Executor executor = Runnable::run;
        attempt(() -> conn.setNetworkTimeout(executor, 1000));
        attempt(() -> conn.getNetworkTimeout());

        attempt(() -> conn.handleString("select {{unknown_ext(x=1): 1}}"));
        attempt(() -> conn.getWarnings());
        conn.clearWarnings();

        ConnectionManager manager = conn.getManager();
        Assert.assertNotNull(manager.getExtensions());
        Assert.assertNotNull(manager.getSupportedExtensions());
        Assert.assertNotNull(manager.getDefaultExtension());
        Assert.assertNotNull(manager.getMatchedExtensions(null));
        Assert.assertNotNull(manager.getMatchedExtensions("%"));
        Assert.assertNotNull(manager.getMatchedExtensions("s%"));
        attempt(() -> Assert.assertNotNull(manager.getExtension("sql")));
        attempt(() -> Assert.assertNotNull(manager.getExtension("unknown-extension")));
        attempt(() -> Assert.assertNotNull(manager.getMatchedExtensions("sql")));
        Assert.assertNotNull(manager.getMetaData());
        Assert.assertNotNull(manager.getVariableTag());

        final Statement stmt = conn.createStatement();
        stmt.isWrapperFor(Statement.class);
        stmt.close();

        conn.close();
        Assert.assertEquals(closed.get(), 1);
        Assert.assertThrows(IllegalStateException.class, () -> conn.add(resource));
    }

    @Test(groups = { "unit" })
    public void testCopy() throws Exception {
        final int[] values = new int[] { ResultSet.FETCH_REVERSE, 100, 200, 300, 400 };
        final long[] largeMaxRows = new long[] { 500L };
        final boolean[] failLarge = new boolean[] { false };
        Statement from = statementProxy(values, largeMaxRows, failLarge);
        Statement to = statementProxy(new int[5], new long[1], failLarge);
        WrappedConnection.copy(from, to);
        Assert.assertEquals(to.getFetchDirection(), ResultSet.FETCH_REVERSE);
        Assert.assertEquals(to.getFetchSize(), 100);
        Assert.assertEquals(to.getMaxFieldSize(), 200);
        Assert.assertEquals(to.getLargeMaxRows(), 500L);
        Assert.assertEquals(to.getMaxRows(), 0);
        Assert.assertEquals(to.getQueryTimeout(), 400);

        from = statementProxy(new int[] { ResultSet.FETCH_FORWARD, 1, 2, 3, 4 }, new long[] { 5L },
                new boolean[] { true });
        to = statementProxy(new int[5], new long[1], new boolean[] { false });
        WrappedConnection.copy(from, to);
        Assert.assertEquals(to.getFetchDirection(), ResultSet.FETCH_FORWARD);
        Assert.assertEquals(to.getFetchSize(), 1);
        Assert.assertEquals(to.getMaxFieldSize(), 2);
        Assert.assertEquals(to.getMaxRows(), 3);
        Assert.assertEquals(to.getQueryTimeout(), 4);
    }

    private static Statement statementProxy(int[] values, long[] largeMaxRows, boolean[] failLarge) {
        return (Statement) Proxy.newProxyInstance(WrappedConnectionDelegationTest.class.getClassLoader(),
                new Class<?>[] { Statement.class }, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "getFetchDirection":
                            return values[0];
                        case "setFetchDirection":
                            values[0] = (Integer) args[0];
                            return null;
                        case "getFetchSize":
                            return values[1];
                        case "setFetchSize":
                            values[1] = (Integer) args[0];
                            return null;
                        case "getMaxFieldSize":
                            return values[2];
                        case "setMaxFieldSize":
                            values[2] = (Integer) args[0];
                            return null;
                        case "getMaxRows":
                            return values[3];
                        case "setMaxRows":
                            values[3] = (Integer) args[0];
                            return null;
                        case "getQueryTimeout":
                            return values[4];
                        case "setQueryTimeout":
                            values[4] = (Integer) args[0];
                            return null;
                        case "getLargeMaxRows":
                            if (failLarge[0]) {
                                throw new SQLException("not supported");
                            }
                            return largeMaxRows[0];
                        case "setLargeMaxRows":
                            largeMaxRows[0] = (Long) args[0];
                            return null;
                        case "toString":
                            return "proxy-statement";
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                });
    }
}
