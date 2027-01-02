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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.net.URL;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.JDBCType;
import java.sql.NClob;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLXML;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.List;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Field;
import io.github.jdbcx.Result;
import io.github.jdbcx.Row;

public class AbstractResultSetLabelTest {
    private static final List<Field> FIELDS = Arrays.asList(
            Field.of("a", JDBCType.INTEGER),
            Field.of("b", JDBCType.VARCHAR),
            Field.of("c", JDBCType.DOUBLE),
            Field.of("d", JDBCType.BOOLEAN),
            Field.of("e", JDBCType.DATE),
            Field.of("f", JDBCType.TIME),
            Field.of("g", JDBCType.TIMESTAMP));

    private static ReadOnlyResultSet resultSet() {
        Object[] values = new Object[] { 1, "http://example.com", 1.5d, true, "2020-01-02", "12:34:56",
                "2020-01-02 12:34:56" };
        return new ReadOnlyResultSet(null, Result.of(FIELDS, new Row[] { Row.of(FIELDS, values) }));
    }

    @Test(groups = { "unit" })
    public void testLabelGetters() throws Exception {
        ReadOnlyResultSet rs = resultSet();
        Assert.assertTrue(rs.next());
        Assert.assertEquals(rs.getString("b"), "http://example.com");
        Assert.assertTrue(rs.getBoolean("d"));
        Assert.assertEquals(rs.getByte("a"), (byte) 1);
        Assert.assertEquals(rs.getShort("a"), (short) 1);
        Assert.assertEquals(rs.getInt("a"), 1);
        Assert.assertEquals(rs.getLong("a"), 1L);
        Assert.assertEquals(rs.getFloat("c"), 1.5f);
        Assert.assertEquals(rs.getDouble("c"), 1.5d);
        Assert.assertEquals(rs.getBigDecimal("c", 1), BigDecimal.valueOf(1.5d));
        Assert.assertEquals(rs.getBigDecimal("c"), BigDecimal.valueOf(1.5d));
        Assert.assertEquals(rs.getBytes("b"), "http://example.com".getBytes());
        Assert.assertNotNull(rs.getDate("e"));
        Assert.assertNotNull(rs.getTime("f"));
        Assert.assertNotNull(rs.getTimestamp("g"));
        Assert.assertEquals(rs.getNString("b"), "http://example.com");
        Assert.assertEquals(rs.getObject("b"), "http://example.com");
        Assert.assertEquals(rs.getObject("b", String.class), "http://example.com");
        Assert.assertEquals(rs.getURL("b"), new URL("http://example.com"));

        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getAsciiStream("b"));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getUnicodeStream("b"));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getBinaryStream("b"));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getCharacterStream("b"));
        Assert.assertThrows(UnsupportedOperationException.class,
                () -> rs.getObject("b", Collections.<String, Class<?>>emptyMap()));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getRef("b"));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getBlob("b"));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getClob("b"));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getArray("b"));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getDate("e", Calendar.getInstance()));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getTime("f", Calendar.getInstance()));
        Assert.assertThrows(UnsupportedOperationException.class,
                () -> rs.getTimestamp("g", Calendar.getInstance()));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getRowId("b"));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getNClob("b"));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getSQLXML("b"));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getNCharacterStream("b"));
        Assert.assertEquals(rs.getFetchSize(), 0);
        Assert.assertFalse(rs.isWrapperFor(String.class));
        Assert.assertThrows(SQLException.class, () -> rs.unwrap(String.class));
    }

    @Test(groups = { "unit" })
    public void testLabelUpdates() throws Exception {
        ReadOnlyResultSet rs = resultSet();
        Assert.assertTrue(rs.next());
        int count = 0;
        for (Method m : AbstractResultSet.class.getDeclaredMethods()) {
            if (!Modifier.isPublic(m.getModifiers()) || !m.getName().startsWith("update")
                    || m.getParameterCount() == 0 || m.getParameterTypes()[0] != String.class) {
                continue;
            }
            Object[] args = new Object[m.getParameterCount()];
            args[0] = "b";
            Class<?>[] types = m.getParameterTypes();
            for (int i = 1; i < types.length; i++) {
                Class<?> t = types[i];
                if (t == int.class) {
                    args[i] = 1;
                } else if (t == long.class) {
                    args[i] = 1L;
                } else if (t == boolean.class) {
                    args[i] = true;
                } else if (t == byte.class) {
                    args[i] = (byte) 1;
                } else if (t == short.class) {
                    args[i] = (short) 1;
                } else if (t == float.class) {
                    args[i] = 1f;
                } else if (t == double.class) {
                    args[i] = 1d;
                } else if (t == String.class) {
                    args[i] = "b";
                } else if (t == BigDecimal.class) {
                    args[i] = BigDecimal.ONE;
                }
            }
            try {
                m.invoke(rs, args);
                Assert.fail("Should not support " + m.getName());
            } catch (InvocationTargetException e) {
                Assert.assertTrue(e.getCause() instanceof SQLException,
                        m.getName() + " should throw SQLException but got " + e.getCause());
            }
            count++;
        }
        Assert.assertTrue(count > 20, "Expected label-based update methods");
    }
}
