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
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Option;

public class JdbcQueryOptionsTest {
    @Test(groups = { "unit" })
    public void testUnsetOptions() throws SQLException {
        Properties props = new Properties();
        Assert.assertNull(JdbcQueryOptions.getFetchSize(props));
        Assert.assertNull(JdbcQueryOptions.getReadOnly(props));
        Assert.assertFalse(JdbcQueryOptions.useTransaction(props));
    }

    @Test(groups = { "unit" })
    public void testParseOptions() throws SQLException {
        Properties props = new Properties();
        Option.FETCH_SIZE.setValue(props, "100");
        Option.READ_ONLY.setValue(props, "true");
        Option.TRANSACTION.setValue(props, "true");
        Assert.assertEquals(JdbcQueryOptions.getFetchSize(props), Integer.valueOf(100));
        Assert.assertEquals(JdbcQueryOptions.getReadOnly(props), Boolean.TRUE);
        Assert.assertTrue(JdbcQueryOptions.useTransaction(props));

        Option.READ_ONLY.setValue(props, "false");
        Assert.assertEquals(JdbcQueryOptions.getReadOnly(props), Boolean.FALSE);
    }

    @Test(groups = { "unit" })
    public void testInvalidValues() {
        Properties props = new Properties();
        Option.FETCH_SIZE.setValue(props, "-1");
        Assert.assertThrows(SQLException.class, () -> JdbcQueryOptions.getFetchSize(props));
        Option.FETCH_SIZE.setValue(props, "abc");
        Assert.assertThrows(SQLException.class, () -> JdbcQueryOptions.getFetchSize(props));
        Option.READ_ONLY.setValue(props, "yes");
        Assert.assertThrows(SQLException.class, () -> JdbcQueryOptions.getReadOnly(props));
    }

    @Test(groups = { "unit" })
    public void testApplyFetchSizeOnlyWhenSet() throws SQLException {
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger value = new AtomicInteger(-1);
        Statement stmt = (Statement) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { Statement.class }, (proxy, method, args) -> {
                    if ("setFetchSize".equals(method.getName())) {
                        calls.incrementAndGet();
                        value.set((Integer) args[0]);
                    }
                    return null;
                });
        JdbcQueryOptions.applyFetchSize(stmt, null);
        Assert.assertEquals(calls.get(), 0);
        JdbcQueryOptions.applyFetchSize(stmt, 256);
        Assert.assertEquals(calls.get(), 1);
        Assert.assertEquals(value.get(), 256);
    }
}
