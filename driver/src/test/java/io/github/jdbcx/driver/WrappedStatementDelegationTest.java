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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.WrappedDriver;

public class WrappedStatementDelegationTest {
    @Test(groups = { "unit" })
    public void testDelegation() throws Exception {
        Statement delegate = (Statement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { Statement.class }, (proxy, method, args) -> defaultValue(method.getReturnType()));
        try (WrappedConnection conn = (WrappedConnection) new WrappedDriver().connect("jdbcx:sqlite::memory:",
                new Properties())) {
            WrappedStatement stmt = new WrappedStatement(conn, delegate, false);
            int count = 0;
            for (Method m : WrappedStatement.class.getDeclaredMethods()) {
                if (!Modifier.isPublic(m.getModifiers()) || m.getDeclaringClass() != WrappedStatement.class
                        || "close".equals(m.getName())
                        || (("execute".equals(m.getName()) || "executeUpdate".equals(m.getName())
                                || "executeLargeUpdate".equals(m.getName())) && m.getParameterCount() >= 1)) {
                    continue;
                }
                Class<?>[] types = m.getParameterTypes();
                Object[] args = new Object[types.length];
                for (int i = 0; i < args.length; i++) {
                    Class<?> t = types[i];
                    if (t == int.class) {
                        args[i] = 1;
                    } else if (t == boolean.class) {
                        args[i] = true;
                    } else if (t == long.class) {
                        args[i] = 1L;
                    } else if (t == String.class) {
                        args[i] = "x";
                    } else if (t == int[].class) {
                        args[i] = new int[] { 1 };
                    } else if (t == String[].class) {
                        args[i] = new String[] { "x" };
                    }
                }
                try {
                    m.invoke(stmt, args);
                } catch (InvocationTargetException e) {
                    Throwable cause = e.getCause();
                    if (!(cause instanceof SQLException) && !(cause instanceof UnsupportedOperationException)) {
                        Assert.fail(m.getName() + " failed with " + cause, cause);
                    }
                }
                count++;
            }
            Assert.assertTrue(count > 30, "Expected many statement methods, got " + count);
            stmt.close();
        }
    }

    @Test(groups = { "unit" })
    public void testExecuteCallbackPaths() throws Exception {
        Statement delegate = (Statement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { Statement.class }, (proxy, method, args) -> {
                    String name = method.getName();
                    if ("execute".equals(name)) {
                        return true;
                    } else if ("executeUpdate".equals(name) || "executeLargeUpdate".equals(name)) {
                        return name.equals("executeLargeUpdate") ? 2L : 2;
                    } else if ("getUpdateCount".equals(name)) {
                        return 2;
                    } else if ("getLargeUpdateCount".equals(name)) {
                        return 2L;
                    } else if ("getResultSet".equals(name)) {
                        return null;
                    } else if ("getGeneratedKeys".equals(name)) {
                        return null;
                    } else if ("getResultSetType".equals(name)) {
                        return java.sql.ResultSet.TYPE_FORWARD_ONLY;
                    } else if ("getResultSetConcurrency".equals(name)) {
                        return java.sql.ResultSet.CONCUR_READ_ONLY;
                    } else if ("getResultSetHoldability".equals(name)) {
                        return java.sql.ResultSet.HOLD_CURSORS_OVER_COMMIT;
                    } else if ("getFetchDirection".equals(name)) {
                        return java.sql.ResultSet.FETCH_FORWARD;
                    } else if ("getFetchSize".equals(name)) {
                        return 0;
                    } else if ("getMaxFieldSize".equals(name)) {
                        return 0;
                    } else if ("getMaxRows".equals(name)) {
                        return 0;
                    } else if ("getQueryTimeout".equals(name)) {
                        return 0;
                    }
                    return defaultValue(method.getReturnType());
                });
        try (WrappedConnection conn = (WrappedConnection) new WrappedDriver().connect("jdbcx:sqlite::memory:",
                new Properties())) {
            try (Statement real = conn.getManager().getConnection().createStatement()) {
                real.executeUpdate("create table if not exists t(i int)");
            }
            WrappedStatement stmt = new WrappedStatement(conn, delegate, false);
            stmt.addBatch("insert into t values(1)");
            stmt.clearBatch();
            stmt.executeBatch();
            Assert.assertNotNull(stmt.getGeneratedKeys());
            Assert.assertFalse(stmt.getMoreResults());
            Assert.assertFalse(stmt.getMoreResults(Statement.CLOSE_CURRENT_RESULT));
            Assert.assertNotNull(stmt.getConnection());
            Assert.assertNotNull(stmt.getResultSetConcurrency());
            Assert.assertNotNull(stmt.getResultSetType());
            Assert.assertNotNull(stmt.getResultSetHoldability());
            stmt.isPoolable();
            stmt.setPoolable(true);
            stmt.isPoolable();
            stmt.closeOnCompletion();
            stmt.isCloseOnCompletion();
            stmt.setFetchDirection(java.sql.ResultSet.FETCH_FORWARD);
            stmt.getFetchDirection();
            stmt.setFetchSize(10);
            Assert.assertTrue(stmt.getFetchSize() >= 0);
            stmt.setMaxRows(10);
            stmt.setMaxFieldSize(10);
            stmt.setEscapeProcessing(false);
            stmt.setQueryTimeout(1);
            stmt.clearWarnings();
            stmt.getWarnings();
            stmt.cancel();
            stmt.unwrap(Statement.class);
            Assert.assertNotNull(stmt.getUpdateCount());
        }
    }

    private static Object defaultValue(Class<?> returnType) {
        if (returnType == void.class) {
            return null;
        } else if (returnType == boolean.class) {
            return false;
        } else if (returnType == int.class) {
            return 0;
        } else if (returnType == long.class) {
            return 0L;
        } else if (returnType == float.class) {
            return 0f;
        } else if (returnType == double.class) {
            return 0d;
        } else if (returnType == byte.class) {
            return (byte) 0;
        } else if (returnType == short.class) {
            return (short) 0;
        }
        return null;
    }
}
