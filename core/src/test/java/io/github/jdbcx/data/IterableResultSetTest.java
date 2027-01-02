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
package io.github.jdbcx.data;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.JDBCType;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Field;
import io.github.jdbcx.Row;

public class IterableResultSetTest {
    @Test(groups = { "unit" })
    public void testIterate() throws SQLException {
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite::memory:");
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("select 1 as a, 'hello' as b, null as c, 1.5 as d")) {
            Iterator<Row> it = new IterableResultSet(rs).iterator();
            Assert.assertTrue(it.hasNext());
            Row row = it.next();
            Assert.assertEquals(row.fields().size(), 4);
            Assert.assertEquals(row.value(0).asInt(), 1);
            Assert.assertEquals(row.value(1).asString(), "hello");
            Assert.assertTrue(row.value(2).isNull());
            Assert.assertEquals(row.value(3).asDouble(), 1.5D);
            Assert.assertFalse(it.hasNext());
            Assert.assertThrows(NoSuchElementException.class, it::next);
        }

        try (Connection conn = DriverManager.getConnection("jdbc:sqlite::memory:");
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("select 7 as a, 'x' as b")) {
            List<Field> fields = Arrays.asList(Field.of("a", JDBCType.INTEGER), Field.of("b", JDBCType.VARCHAR));
            Iterator<Row> it = new IterableResultSet(rs, fields).iterator();
            Row row = it.next();
            Assert.assertEquals(row.field(0), fields.get(0));
            Assert.assertEquals(row.value(0).asInt(), 7);
            Assert.assertEquals(row.value(1).asString(), "x");
            Assert.assertFalse(it.hasNext());
        }

        try (Connection conn = DriverManager.getConnection("jdbc:sqlite::memory:");
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("select 1")) {
            rs.close();
            Assert.assertFalse(new IterableResultSet(rs).iterator().hasNext());
        }
    }

    @Test(groups = { "unit" })
    public void testNullAndErrors() throws SQLException {
        Assert.assertThrows(IllegalArgumentException.class, () -> new IterableResultSet(null));

        final SQLException error = new SQLException("mock failure");
        ResultSet badMeta = (ResultSet) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { ResultSet.class }, (proxy, method, args) -> {
                    if ("isClosed".equals(method.getName())) {
                        throw error;
                    } else if ("getMetaData".equals(method.getName())) {
                        throw error;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        Assert.assertThrows(IllegalArgumentException.class, () -> new IterableResultSet(badMeta).iterator());

        ResultSet badNext = (ResultSet) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { ResultSet.class }, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "isClosed":
                            return false;
                        case "next":
                            throw error;
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                });
        Assert.assertThrows(IllegalStateException.class,
                () -> new IterableResultSet(badNext, Collections.emptyList()).iterator().hasNext());

        ResultSet badValue = (ResultSet) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { ResultSet.class }, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "isClosed":
                            return false;
                        case "next":
                            return true;
                        default:
                            if (method.getName().startsWith("get")) {
                                throw error;
                            }
                            throw new UnsupportedOperationException(method.getName());
                    }
                });
        Iterator<Row> it = new IterableResultSet(badValue, Collections.singletonList(Field.of("a"))).iterator();
        Row row = it.next();
        Assert.assertThrows(IllegalArgumentException.class, () -> row.value(0).asString());
    }
}
