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

import java.io.PrintWriter;
import java.io.StringWriter;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.logging.Logger;

import javax.sql.ConnectionEventListener;
import javax.sql.ConnectionPoolDataSource;
import javax.sql.PooledConnection;
import javax.sql.StatementEventListener;
import javax.sql.XAConnection;
import javax.transaction.xa.XAResource;

import org.testng.Assert;
import org.testng.annotations.Test;

public class WrappedDataSourceTest {
    static final class TestListener implements ConnectionEventListener, StatementEventListener {
        int events;

        @Override
        public void connectionClosed(javax.sql.ConnectionEvent event) {
            events++;
        }

        @Override
        public void connectionErrorOccurred(javax.sql.ConnectionEvent event) {
            events++;
        }

        @Override
        public void statementClosed(javax.sql.StatementEvent event) {
            events++;
        }

        @Override
        public void statementErrorOccurred(javax.sql.StatementEvent event) {
            events++;
        }
    }

    static class TestPooledConnection implements PooledConnection {
        int closed;
        int added;
        int removed;

        @Override
        public Connection getConnection() throws SQLException {
            return DriverManager.getConnection("jdbc:sqlite::memory:");
        }

        @Override
        public void close() throws SQLException {
            closed++;
        }

        @Override
        public void addConnectionEventListener(ConnectionEventListener listener) {
            added++;
        }

        @Override
        public void removeConnectionEventListener(ConnectionEventListener listener) {
            removed++;
        }

        @Override
        public void addStatementEventListener(StatementEventListener listener) {
            added++;
        }

        @Override
        public void removeStatementEventListener(StatementEventListener listener) {
            removed++;
        }
    }

    static final class TestXAConnection extends TestPooledConnection implements XAConnection {
        private final XAResource resource;

        TestXAConnection() {
            this.resource = (XAResource) java.lang.reflect.Proxy.newProxyInstance(
                    getClass().getClassLoader(), new Class<?>[] { XAResource.class }, (proxy, method, args) -> {
                        if (method.getReturnType() == boolean.class) {
                            return Boolean.FALSE;
                        } else if (method.getReturnType() == int.class) {
                            return 0;
                        }
                        return null;
                    });
        }

        @Override
        public XAResource getXAResource() {
            return resource;
        }
    }

    static final class TestDataSource implements javax.sql.DataSource {
        PrintWriter writer;
        int timeout;
        final Logger logger = Logger.getLogger("test-datasource");

        @Override
        public Connection getConnection() throws SQLException {
            return DriverManager.getConnection("jdbc:sqlite::memory:");
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return getConnection();
        }

        @Override
        public PrintWriter getLogWriter() {
            return writer;
        }

        @Override
        public void setLogWriter(PrintWriter out) {
            writer = out;
        }

        @Override
        public void setLoginTimeout(int seconds) {
            timeout = seconds;
        }

        @Override
        public int getLoginTimeout() {
            return timeout;
        }

        @Override
        public Logger getParentLogger() {
            return logger;
        }

        @Override
        public <T> T unwrap(Class<T> iface) throws SQLException {
            if (iface.isInstance(this)) {
                return iface.cast(this);
            }
            throw new SQLException("not a wrapper");
        }

        @Override
        public boolean isWrapperFor(Class<?> iface) {
            return iface.isInstance(this);
        }
    }

    static final class TestConnectionPoolDataSource implements ConnectionPoolDataSource {
        PrintWriter writer;
        int timeout;
        final Logger logger = Logger.getLogger("test-pool-datasource");
        boolean xa;
        int calls;

        @Override
        public PooledConnection getPooledConnection() {
            calls++;
            return xa ? new TestXAConnection() : new TestPooledConnection();
        }

        @Override
        public PooledConnection getPooledConnection(String user, String password) {
            calls++;
            return xa ? new TestXAConnection() : new TestPooledConnection();
        }

        @Override
        public PrintWriter getLogWriter() {
            return writer;
        }

        @Override
        public void setLogWriter(PrintWriter out) {
            writer = out;
        }

        @Override
        public void setLoginTimeout(int seconds) {
            timeout = seconds;
        }

        @Override
        public int getLoginTimeout() {
            return timeout;
        }

        @Override
        public Logger getParentLogger() {
            return logger;
        }
    }

    @Test(groups = { "unit" })
    public void testDataSource() throws SQLException {
        Assert.assertThrows(NullPointerException.class, () -> WrappedDataSource.of(null));
        TestDataSource ds = new TestDataSource();
        WrappedDataSource wrapped = WrappedDataSource.of(ds);
        Assert.assertSame(WrappedDataSource.of(wrapped), wrapped);

        try (Connection conn = wrapped.getConnection()) {
            Assert.assertTrue(conn instanceof WrappedConnection);
        }
        try (Connection conn = wrapped.getConnection("user", "pass")) {
            Assert.assertTrue(conn instanceof WrappedConnection);
        }
        PrintWriter writer = new PrintWriter(new StringWriter());
        wrapped.setLogWriter(writer);
        Assert.assertSame(wrapped.getLogWriter(), writer);
        wrapped.setLoginTimeout(9);
        Assert.assertEquals(wrapped.getLoginTimeout(), 9);
        Assert.assertSame(wrapped.getParentLogger(), ds.logger);
        Assert.assertSame(wrapped.unwrap(TestDataSource.class), ds);
        Assert.assertTrue(wrapped.isWrapperFor(TestDataSource.class));
        Assert.assertFalse(wrapped.isWrapperFor(String.class));
        Assert.assertThrows(SQLException.class, () -> wrapped.unwrap(String.class));
    }

    @Test(groups = { "unit" })
    public void testPooledAndXAConnections() throws SQLException {
        TestConnectionPoolDataSource ds = new TestConnectionPoolDataSource();
        WrappedConnectionPoolDataSource wrapped = WrappedConnectionPoolDataSource.of(ds);
        Assert.assertSame(WrappedConnectionPoolDataSource.of(wrapped), wrapped);
        Assert.assertThrows(NullPointerException.class, () -> WrappedConnectionPoolDataSource.of(null));

        PrintWriter writer = new PrintWriter(new StringWriter());
        wrapped.setLogWriter(writer);
        Assert.assertSame(wrapped.getLogWriter(), writer);
        wrapped.setLoginTimeout(3);
        Assert.assertEquals(wrapped.getLoginTimeout(), 3);
        Assert.assertSame(wrapped.getParentLogger(), ds.logger);

        PooledConnection p1 = wrapped.getPooledConnection();
        Assert.assertEquals(p1.getClass(), WrappedPooledConnection.class);
        try (Connection conn = p1.getConnection()) {
            Assert.assertTrue(conn instanceof WrappedConnection);
        }
        TestListener listener = new TestListener();
        p1.addConnectionEventListener(listener);
        p1.removeConnectionEventListener(listener);
        p1.addStatementEventListener(listener);
        p1.removeStatementEventListener(listener);
        p1.close();

        PooledConnection p2 = wrapped.getPooledConnection("u", "p");
        Assert.assertEquals(p2.getClass(), WrappedPooledConnection.class);

        ds.xa = true;
        PooledConnection x1 = wrapped.getPooledConnection();
        Assert.assertEquals(x1.getClass(), WrappedXAConnection.class);
        Assert.assertNotNull(((XAConnection) x1).getXAResource());
        try (Connection conn = x1.getConnection()) {
            Assert.assertTrue(conn instanceof WrappedConnection);
        }
        x1.close();
        Assert.assertEquals(wrapped.getPooledConnection("u", "p").getClass(), WrappedXAConnection.class);
        Assert.assertEquals(ds.calls, 4);
    }
}
