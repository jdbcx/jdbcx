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
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Calendar;
import java.util.Collections;

import org.testng.Assert;
import org.testng.annotations.Test;

public class WrappedResultSetTest {
    @Test(groups = { "unit" })
    public void testDelegation() throws Exception {
        Statement proxyStmt = (Statement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { Statement.class }, (proxy, method, args) -> defaultValue(method.getReturnType()));
        ResultSet proxyRs = (ResultSet) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { ResultSet.class }, (proxy, method, args) -> defaultValue(method.getReturnType()));
        WrappedStatement stmt = new WrappedStatement(null, proxyStmt, false);
        WrappedResultSet rs = new WrappedResultSet(stmt, proxyRs);

        for (Method m : WrappedResultSet.class.getDeclaredMethods()) {
            if (!Modifier.isPublic(m.getModifiers()) || m.getDeclaringClass() != WrappedResultSet.class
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
                } else if (t == java.util.Map.class) {
                    args[i] = Collections.emptyMap();
                }
            }
            try {
                m.invoke(rs, args);
            } catch (InvocationTargetException e) {
                Assert.fail(m.getName() + " should delegate but failed with " + e.getCause());
            } catch (IllegalAccessException e) {
                Assert.fail(m.getName() + " should be accessible", e);
            }
        }
        rs.close();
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
