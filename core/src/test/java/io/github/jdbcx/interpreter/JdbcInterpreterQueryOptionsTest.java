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
package io.github.jdbcx.interpreter;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

import org.testng.Assert;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import io.github.jdbcx.Option;
import io.github.jdbcx.Result;
import io.github.jdbcx.Row;

public class JdbcInterpreterQueryOptionsTest {
    static final class Recorder {
        final List<String> calls = new ArrayList<>();
        final AtomicBoolean queryReturnsResultSet = new AtomicBoolean(true);
        final AtomicInteger fetchSize = new AtomicInteger(-1);
        final AtomicInteger nextRow = new AtomicInteger(0);
    }

    static volatile Recorder recorder = new Recorder();

    static final class FakeDriver implements Driver {
        static final String PREFIX = "jdbc:jdbcx-options-test:";

        @Override
        public Connection connect(String url, Properties info) throws SQLException {
            if (!acceptsURL(url)) {
                return null;
            }
            final Recorder rec = recorder;
            return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { Connection.class },
                    new InvocationHandler() {
                        @Override
                        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                            final String name = method.getName();
                            rec.calls.add(name + (args != null && args.length == 1 ? ":" + args[0] : ""));
                            switch (name) {
                                case "createStatement":
                                    return statement(rec);
                                case "isClosed":
                                    return false;
                                case "getAutoCommit":
                                    return true;
                                case "hashCode":
                                    return System.identityHashCode(proxy);
                                case "equals":
                                    return proxy == args[0];
                                case "toString":
                                    return "FakeConnection";
                                default:
                                    return null;
                            }
                        }
                    });
        }

        static Statement statement(Recorder rec) {
            return (Statement) Proxy.newProxyInstance(FakeDriver.class.getClassLoader(),
                    new Class<?>[] { Statement.class }, new InvocationHandler() {
                        @Override
                        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                            final String name = method.getName();
                            switch (name) {
                                case "setFetchSize":
                                    rec.fetchSize.set((Integer) args[0]);
                                    rec.calls.add("setFetchSize:" + args[0]);
                                    return null;
                                case "execute":
                                    rec.nextRow.set(0);
                                    rec.calls.add("execute:" + args[0]);
                                    return rec.queryReturnsResultSet.get();
                                case "getResultSet":
                                    return resultSet(rec);
                                case "getUpdateCount":
                                    return rec.queryReturnsResultSet.get() ? -1 : 3;
                                case "getLargeUpdateCount":
                                    return rec.queryReturnsResultSet.get() ? -1L : 3L;
                                case "getMoreResults":
                                    return false;
                                case "hashCode":
                                    return System.identityHashCode(proxy);
                                case "equals":
                                    return proxy == args[0];
                                case "toString":
                                    return "FakeStatement";
                                default:
                                    return null;
                            }
                        }
                    });
        }

        static ResultSet resultSet(Recorder rec) {
            return (ResultSet) Proxy.newProxyInstance(FakeDriver.class.getClassLoader(),
                    new Class<?>[] { ResultSet.class }, new InvocationHandler() {
                        @Override
                        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                            switch (method.getName()) {
                                case "getMetaData":
                                    return metaData();
                                case "next":
                                    final int row = rec.nextRow.incrementAndGet();
                                    return row <= 2;
                                case "getObject":
                                case "getInt":
                                case "getLong":
                                case "getString":
                                    return rec.nextRow.get();
                                case "getBigDecimal":
                                    return java.math.BigDecimal.valueOf(rec.nextRow.get());
                                case "wasNull":
                                    return false;
                                case "isClosed":
                                    return false;
                                case "close":
                                    rec.calls.add("rs.close");
                                    return null;
                                case "hashCode":
                                    return System.identityHashCode(proxy);
                                case "equals":
                                    return proxy == args[0];
                                case "toString":
                                    return "FakeResultSet";
                                default:
                                    if (method.getReturnType() == boolean.class) {
                                        return false;
                                    } else if (method.getReturnType() == int.class) {
                                        return 0;
                                    }
                                    return null;
                            }
                        }
                    });
        }

        static java.sql.ResultSetMetaData metaData() {
            return (java.sql.ResultSetMetaData) Proxy.newProxyInstance(FakeDriver.class.getClassLoader(),
                    new Class<?>[] { java.sql.ResultSetMetaData.class }, (proxy, method, args) -> {
                        switch (method.getName()) {
                            case "getColumnCount":
                                return 1;
                            case "getColumnName":
                                return "v";
                            case "getColumnTypeName":
                                return "INTEGER";
                            case "getColumnType":
                                return Types.INTEGER;
                            case "isNullable":
                                return java.sql.ResultSetMetaData.columnNullable;
                            case "getPrecision":
                            case "getColumnDisplaySize":
                                return 10;
                            case "getScale":
                                return 0;
                            case "isSigned":
                                return true;
                            default:
                                return null;
                        }
                    });
        }

        @Override
        public boolean acceptsURL(String url) {
            return url != null && url.startsWith(PREFIX);
        }

        @Override
        public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
            return new DriverPropertyInfo[0];
        }

        @Override
        public int getMajorVersion() {
            return 1;
        }

        @Override
        public int getMinorVersion() {
            return 0;
        }

        @Override
        public boolean jdbcCompliant() {
            return false;
        }

        @Override
        public Logger getParentLogger() throws SQLFeatureNotSupportedException {
            throw new SQLFeatureNotSupportedException();
        }
    }

    @BeforeClass(groups = { "unit" })
    public void registerDriver() throws SQLException {
        DriverManager.registerDriver(new FakeDriver());
    }

    private Properties props() {
        Properties props = new Properties();
        props.setProperty("url", FakeDriver.PREFIX + "test");
        return props;
    }

    private JdbcInterpreter interpreter() {
        return new JdbcInterpreter(null, new Properties(), getClass().getClassLoader());
    }

    @Test(groups = { "unit" })
    public void testUnsetOptionsDoNotCallSetters() throws SQLException {
        recorder = new Recorder();
        recorder.queryReturnsResultSet.set(false);
        Properties props = props();
        try (Result<?> result = interpreter().interpret("update t set a = 1", props)) {
            Assert.assertNotNull(result);
        }
        Assert.assertTrue(recorder.calls.contains("close"), "Non-transaction connection should close");
        Assert.assertTrue(recorder.calls.stream().noneMatch(s -> s.startsWith("setReadOnly")), recorder.calls.toString());
        Assert.assertTrue(recorder.calls.stream().noneMatch(s -> s.startsWith("setAutoCommit")),
                recorder.calls.toString());
        Assert.assertTrue(recorder.calls.stream().noneMatch(s -> s.startsWith("setFetchSize")),
                recorder.calls.toString());
        Assert.assertTrue(recorder.calls.stream().noneMatch(s -> s.startsWith("commit")), recorder.calls.toString());
        Assert.assertTrue(recorder.calls.stream().noneMatch(s -> s.startsWith("rollback")),
                recorder.calls.toString());
    }

    @Test(groups = { "unit" })
    public void testReadOnlyAndFetchSizeAppliedOnceWhenNotTransactional() throws SQLException {
        recorder = new Recorder();
        recorder.queryReturnsResultSet.set(false);
        Properties props = props();
        Option.READ_ONLY.setValue(props, "true");
        Option.FETCH_SIZE.setValue(props, "123");
        try (Result<?> result = interpreter().interpret("update t set a = 1", props)) {
            Assert.assertNotNull(result);
        }
        Assert.assertTrue(recorder.calls.contains("setReadOnly:true"), recorder.calls.toString());
        Assert.assertEquals(recorder.calls.stream().filter("setReadOnly:true"::equals).count(), 1);
        Assert.assertEquals(recorder.fetchSize.get(), 123);
        Assert.assertEquals(recorder.calls.stream().filter(s -> s.startsWith("setFetchSize")).count(), 1);
        Assert.assertTrue(recorder.calls.stream().noneMatch(s -> s.startsWith("setAutoCommit")),
                recorder.calls.toString());
        Assert.assertTrue(recorder.calls.stream().noneMatch(s -> s.startsWith("commit")), recorder.calls.toString());
    }

    @Test(groups = { "unit" })
    public void testTransactionCommitsOnlyAfterResultConsumedAndClosed() throws SQLException {
        recorder = new Recorder();
        Properties props = props();
        Option.TRANSACTION.setValue(props, "true");
        Result<?> result = interpreter().interpret("select v from t", props);
        int rows = 0;
        for (Row row : result.rows()) {
            rows++;
            Assert.assertNotNull(row);
            Assert.assertTrue(recorder.calls.stream().noneMatch(s -> s.startsWith("commit")),
                    "Must not commit before all rows are consumed");
        }
        Assert.assertEquals(rows, 2);
        Assert.assertTrue(recorder.calls.stream().noneMatch(s -> s.startsWith("commit")),
                "Must not commit before result close");
        result.close();
        Assert.assertTrue(recorder.calls.contains("commit"), recorder.calls.toString());
        Assert.assertTrue(recorder.calls.stream().noneMatch(s -> s.startsWith("rollback")));
        Assert.assertEquals(recorder.calls.stream().filter("commit"::equals).count(), 1);
        Assert.assertTrue(recorder.calls.contains("close"));
    }

    @Test(groups = { "unit" })
    public void testTransactionRollsBackOnEarlyClose() throws SQLException {
        recorder = new Recorder();
        Properties props = props();
        Option.TRANSACTION.setValue(props, "true");
        Result<?> result = interpreter().interpret("select v from t", props);
        result.rows().iterator().next();
        result.close();
        Assert.assertTrue(recorder.calls.contains("rollback"), recorder.calls.toString());
        Assert.assertTrue(recorder.calls.stream().noneMatch(s -> s.startsWith("commit")));
        Assert.assertTrue(recorder.calls.contains("close"));
    }

    @Test(groups = { "unit" })
    public void testUpdateInTransactionCommitsAfterExecution() throws SQLException {
        recorder = new Recorder();
        recorder.queryReturnsResultSet.set(false);
        Properties props = props();
        Option.TRANSACTION.setValue(props, "true");
        try (Result<?> result = interpreter().interpret("update t set a = 1", props)) {
            Assert.assertEquals(result.get(), Long.valueOf(3L));
        }
        Assert.assertTrue(recorder.calls.contains("setAutoCommit:false"));
        Assert.assertTrue(recorder.calls.contains("commit"));
        Assert.assertTrue(recorder.calls.stream().noneMatch(s -> s.startsWith("rollback")));
    }
}
