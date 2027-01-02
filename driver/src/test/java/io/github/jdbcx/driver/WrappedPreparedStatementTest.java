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

import java.io.ByteArrayInputStream;
import java.io.StringReader;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.net.URL;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.Ref;
import java.sql.RowId;
import java.sql.SQLXML;
import java.sql.Time;
import java.sql.Timestamp;
import java.util.Calendar;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.WrappedDriver;

public class WrappedPreparedStatementTest {
    @Test(groups = { "unit" })
    public void testDelegation() throws Exception {
        final Map<String, Object> values = new LinkedHashMap<>();
        PreparedStatement delegate = (PreparedStatement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { PreparedStatement.class }, (proxy, method, args) -> {
                    if ("getMetaData".equals(method.getName()) || "getParameterMetaData".equals(method.getName())) {
                        return null;
                    } else if ("getResultSet".equals(method.getName()) || "getGeneratedKeys".equals(method.getName())) {
                        return null;
                    }
                    if (method.getParameterCount() >= 1 && args != null && args[0] instanceof Integer) {
                        values.put(method.getName() + ":" + args[0], method.getParameterCount() > 1 ? args[1] : null);
                    }
                    return defaultValue(method.getReturnType());
                });
        try (WrappedConnection conn = (WrappedConnection) new WrappedDriver().connect("jdbcx:sqlite::memory:",
                new Properties())) {
            WrappedPreparedStatement stmt = new WrappedPreparedStatement(conn, "select 1", delegate, false);
            int count = 0;
            for (Method m : WrappedPreparedStatement.class.getDeclaredMethods()) {
                if (!Modifier.isPublic(m.getModifiers()) || m.getDeclaringClass() != WrappedPreparedStatement.class
                        || "close".equals(m.getName())) {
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
                    } else if (t == byte.class) {
                        args[i] = (byte) 1;
                    } else if (t == short.class) {
                        args[i] = (short) 1;
                    } else if (t == long.class) {
                        args[i] = 1L;
                    } else if (t == float.class) {
                        args[i] = 1f;
                    } else if (t == double.class) {
                        args[i] = 1d;
                    } else if (t == String.class) {
                        args[i] = "x";
                    } else if (t == Calendar.class) {
                        args[i] = Calendar.getInstance();
                    } else if (t == BigDecimal.class) {
                        args[i] = BigDecimal.ONE;
                    } else if (t == Date.class) {
                        args[i] = Date.valueOf("2020-01-02");
                    } else if (t == Time.class) {
                        args[i] = Time.valueOf("12:34:56");
                    } else if (t == Timestamp.class) {
                        args[i] = Timestamp.valueOf("2020-01-02 12:34:56");
                    } else if (t == java.io.InputStream.class) {
                        args[i] = new ByteArrayInputStream(new byte[] { 1 });
                    } else if (t == java.io.Reader.class) {
                        args[i] = new StringReader("x");
                    } else if (t == URL.class) {
                        args[i] = new URL("http://example.com");
                    } else if (t == Object.class) {
                        args[i] = "x";
                    } else if (t == int[].class) {
                        args[i] = new int[] { 1 };
                    } else if (t == String[].class) {
                        args[i] = new String[] { "x" };
                    } else if (t == Ref.class || t == Blob.class || t == Clob.class || t == Array.class
                            || t == RowId.class || t == NClob.class || t == SQLXML.class) {
                        args[i] = null;
                    }
                }
                try {
                    m.invoke(stmt, args);
                } catch (InvocationTargetException e) {
                    Assert.fail(m.getName() + " failed with " + e.getCause(), e.getCause());
                }
                count++;
            }
            Assert.assertTrue(count > 40, "Expected many prepared statement methods, got " + count);
            Assert.assertFalse(values.isEmpty());
            stmt.clearParameters();
            stmt.close();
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
