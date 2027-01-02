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
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Version;
import io.github.jdbcx.driver.impl.DefaultConnection;

public class QueryResultAndDriverTest {
    private static ResultSet resultSetProxy() {
        return (ResultSet) Proxy.newProxyInstance(QueryResultAndDriverTest.class.getClassLoader(),
                new Class<?>[] { ResultSet.class }, (proxy, method, args) -> null);
    }

    @Test(groups = { "unit" })
    public void testQueryResult() throws SQLException {
        QueryResult qr = new QueryResult(null);
        Assert.assertNull(qr.getGeneratedKeys());
        Assert.assertNull(qr.getResultSet());
        Assert.assertNull(qr.getUpdateCount());
        Assert.assertNull(qr.getWarnings());
        Assert.assertFalse(qr.hasGeneratedKeys());
        Assert.assertFalse(qr.hasResultSet());
        Assert.assertFalse(qr.hasUpdateCount());
        Assert.assertFalse(qr.hasWarnings());

        ResultSet rs = resultSetProxy();
        qr.setGeneratedKeys(rs);
        Assert.assertTrue(qr.hasGeneratedKeys());
        Assert.assertSame(qr.getGeneratedKeys(), rs);
        qr.setResultSet(rs);
        Assert.assertTrue(qr.hasResultSet());
        qr.setUpdateCount(5L);
        Assert.assertEquals(qr.getUpdateCount(), Long.valueOf(5L));
        Assert.assertTrue(qr.hasUpdateCount());

        SQLWarning w1 = new SQLWarning("w1");
        SQLWarning w2 = new SQLWarning("w2");
        qr.setNextWarning(null);
        qr.setNextWarning(w1);
        qr.setNextWarning(w2);
        Assert.assertSame(qr.getWarnings(), w1);
        Assert.assertSame(w1.getNextWarning(), w2);
        Assert.assertTrue(qr.hasWarnings());
        qr.setWarnings(null);
        Assert.assertFalse(qr.hasWarnings());
        qr.reset();
        qr.close();

        final QueryResult qr2 = new QueryResult(new AtomicReference<>());
        qr2.updateAll(rs, rs, 1L);
        Assert.assertSame(qr2.getGeneratedKeys(), rs);
        Assert.assertSame(qr2.getResultSet(), rs);
        Assert.assertEquals(qr2.getUpdateCount(), Long.valueOf(1L));
        Assert.assertThrows(SQLException.class, () -> qr2.updateAll(null, null, 0L));
        Assert.assertThrows(SQLException.class, () -> qr2.updateKeys(null, 1L));
        Assert.assertThrows(SQLException.class, () -> qr2.updateResult(rs));

        final QueryResult qr3 = new QueryResult(null);
        qr3.updateKeys(rs, 2L);
        Assert.assertThrows(SQLException.class, () -> qr3.updateKeys(rs, 2L));
        Assert.assertThrows(SQLException.class, () -> qr3.updateAll(rs, rs, 2L));

        final QueryResult qr4 = new QueryResult(null);
        qr4.updateResult(rs);
        Assert.assertThrows(SQLException.class, () -> qr4.updateResult(rs));
    }

    @Test(groups = { "unit" })
    public void testDefaultDriver() throws SQLException {
        DriverInfo info = new DriverInfo("jdbcx:help", new Properties());
        DefaultDriver driver = new DefaultDriver(info);
        Assert.assertTrue(driver.acceptsURL("jdbcx:help"));
        Assert.assertFalse(driver.acceptsURL("jdbc:sqlite::memory:"));
        Assert.assertNotNull(driver.getPropertyInfo("jdbcx:help", null));
        Assert.assertEquals(driver.getMajorVersion(), Version.current().getMajorVersion());
        Assert.assertEquals(driver.getMinorVersion(), Version.current().getMinorVersion());
        Assert.assertFalse(driver.jdbcCompliant());
        Assert.assertSame(driver.getParentLogger(), DefaultDriver.parentLogger);
        try (Connection conn = driver.connect("jdbcx:help", new Properties())) {
            Assert.assertEquals(conn.getClass(), DefaultConnection.class);
        }
        driver.deregister();
    }
}
