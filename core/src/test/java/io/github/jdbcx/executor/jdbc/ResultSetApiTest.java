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
import java.sql.JDBCType;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Field;
import io.github.jdbcx.Result;
import io.github.jdbcx.Row;

public class ResultSetApiTest {
    private static final List<Field> FIELDS = Arrays.asList(
            Field.of("a", JDBCType.INTEGER),
            Field.of("b", JDBCType.VARCHAR),
            Field.of("c", JDBCType.DOUBLE),
            Field.of("d", JDBCType.BOOLEAN),
            Field.of("e", JDBCType.DATE),
            Field.of("f", JDBCType.TIME),
            Field.of("g", JDBCType.TIMESTAMP));

    private static ReadOnlyResultSet resultSet(Object[] row) {
        return new ReadOnlyResultSet(null, Result.of(FIELDS, new Row[] { Row.of(FIELDS, row) }));
    }

    @Test(groups = { "unit" })
    public void testCombinedResultSetGetters() throws Exception {
        ReadOnlyResultSet r1 = resultSet(new Object[] { 1, "http://example.com", 1.5d, true, "2020-01-02",
                "12:34:56", "2020-01-02 12:34:56" });
        ReadOnlyResultSet r2 = resultSet(new Object[] { 2, null, 2.5d, false, "2021-02-03", "01:02:03",
                "2021-02-03 01:02:03" });
        CombinedResultSet rs = new CombinedResultSet(r1, r2);
        Assert.assertFalse(rs.isEmpty());
        Assert.assertTrue(rs.isBeforeFirst());
        Assert.assertFalse(rs.isFirst());
        Assert.assertFalse(rs.isLast());
        Assert.assertFalse(rs.isAfterLast());

        Assert.assertTrue(rs.next());
        Assert.assertTrue(rs.isFirst());
        Assert.assertFalse(rs.isLast());
        Assert.assertEquals(rs.getRow(), 1);
        Assert.assertEquals(rs.getString(1), "1");
        Assert.assertEquals(rs.getString("b"), "http://example.com");
        Assert.assertEquals(rs.getBoolean(1), true);
        Assert.assertEquals(rs.getBoolean("d"), true);
        Assert.assertEquals(rs.getByte(1), (byte) 1);
        Assert.assertEquals(rs.getShort(1), (short) 1);
        Assert.assertEquals(rs.getInt(1), 1);
        Assert.assertEquals(rs.getLong(1), 1L);
        Assert.assertEquals(rs.getFloat(3), 1.5f);
        Assert.assertEquals(rs.getDouble("c"), 1.5d);
        Assert.assertEquals(rs.getBigDecimal(1), BigDecimal.ONE);
        Assert.assertEquals(rs.getBigDecimal(1, 0), BigDecimal.ONE);
        Assert.assertEquals(rs.getBigDecimal("c"), new BigDecimal("1.5"));
        Assert.assertEquals(rs.getBytes(1), "1".getBytes());
        Assert.assertNotNull(rs.getDate(5));
        Assert.assertNotNull(rs.getDate("e"));
        Assert.assertNotNull(rs.getTime(6));
        Assert.assertNotNull(rs.getTime("f"));
        Assert.assertNotNull(rs.getTimestamp(7));
        Assert.assertNotNull(rs.getTimestamp("g"));
        Assert.assertEquals(rs.getNString(2), "http://example.com");
        Assert.assertEquals(rs.getNString("b"), "http://example.com");
        Assert.assertNotNull(rs.getObject(1));
        Assert.assertNotNull(rs.getObject("b"));
        Assert.assertEquals(rs.getObject(2, String.class), "http://example.com");
        Assert.assertEquals(rs.getObject("b", String.class), "http://example.com");
        Assert.assertEquals(rs.getURL(2), new URL("http://example.com"));
        Assert.assertEquals(rs.getURL("b"), new URL("http://example.com"));
        Assert.assertEquals(rs.findColumn("c"), 3);
        Assert.assertThrows(SQLException.class, () -> rs.findColumn("unknown"));
        Assert.assertNotNull(rs.getMetaData());
        Assert.assertNotNull(rs.getMetaData().toString());
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getCursorName());
        Assert.assertFalse(rs.wasNull());
        rs.setFetchSize(10);
        Assert.assertTrue(rs.getFetchSize() >= 0);
        Assert.assertFalse(rs.rowDeleted());
        Assert.assertFalse(rs.rowInserted());
        Assert.assertFalse(rs.rowUpdated());
        Assert.assertNull(rs.getStatement());
        Assert.assertEquals(rs.getConcurrency(), ResultSet.CONCUR_READ_ONLY);
        Assert.assertEquals(rs.getFetchDirection(), ResultSet.FETCH_FORWARD);
        Assert.assertEquals(rs.getHoldability(), ResultSet.HOLD_CURSORS_OVER_COMMIT);
        Assert.assertEquals(rs.getType(), ResultSet.TYPE_FORWARD_ONLY);
        Assert.assertNull(rs.getWarnings());
        rs.clearWarnings();

        Assert.assertTrue(rs.next());
        Assert.assertFalse(rs.isFirst());
        Assert.assertTrue(rs.isLast());
        Assert.assertEquals(rs.getRow(), 2);
        Assert.assertEquals(rs.getInt(1), 2);
        Assert.assertFalse(rs.wasNull());
        Assert.assertEquals(rs.getString("b"), "");
        Assert.assertTrue(rs.wasNull());
        Assert.assertFalse(rs.next());
        Assert.assertFalse(rs.isBeforeFirst());
        Assert.assertFalse(rs.isLast());
        Assert.assertTrue(rs.isAfterLast());

        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getAsciiStream(1));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getUnicodeStream(1));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getBinaryStream(1));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getCharacterStream(1));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getObject(1, Collections.emptyMap()));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getRef(1));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getBlob(1));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getClob(1));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getArray(1));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getDate(1, Calendar.getInstance()));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getTime(1, Calendar.getInstance()));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getTimestamp(1, Calendar.getInstance()));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getRowId(1));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getNClob(1));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getSQLXML(1));
        Assert.assertThrows(UnsupportedOperationException.class, () -> rs.getNCharacterStream(1));

        rs.close();
        Assert.assertTrue(rs.isClosed());
        Assert.assertThrows(SQLException.class, () -> rs.getString(1));
        Assert.assertFalse(rs.next());
    }

    @Test(groups = { "unit" })
    public void testEmptyCombinedResultSet() throws Exception {
        CombinedResultSet rs = new CombinedResultSet((ResultSet) null);
        Assert.assertTrue(rs.isEmpty());
        Assert.assertFalse(rs.next());
        Assert.assertThrows(SQLException.class, () -> rs.getString(1));
        CombinedResultSet rs2 = new CombinedResultSet(Arrays.asList(null, null));
        Assert.assertTrue(rs2.isEmpty());
        Assert.assertFalse(rs2.next());
        rs.close();
        rs2.close();
    }

    @Test(groups = { "unit" })
    public void testUnsupportedMethods() throws Exception {
        ReadOnlyResultSet rs = resultSet(new Object[] { 1, "b", 1.5d, true, "2020-01-02", "12:34:56",
                "2020-01-02 12:34:56" });
        Assert.assertTrue(rs.next());

        Assert.assertThrows(SQLException.class, () -> rs.absolute(1));
        Assert.assertThrows(SQLException.class, () -> rs.afterLast());
        Assert.assertThrows(SQLException.class, () -> rs.beforeFirst());
        Assert.assertThrows(SQLException.class, () -> rs.cancelRowUpdates());
        Assert.assertThrows(SQLException.class, () -> rs.deleteRow());
        Assert.assertThrows(SQLException.class, () -> rs.first());
        Assert.assertThrows(SQLException.class, () -> rs.last());
        Assert.assertThrows(SQLException.class, () -> rs.moveToCurrentRow());
        Assert.assertThrows(SQLException.class, () -> rs.moveToInsertRow());
        Assert.assertThrows(SQLException.class, () -> rs.previous());
        Assert.assertThrows(SQLException.class, () -> rs.refreshRow());
        Assert.assertThrows(SQLException.class, () -> rs.relative(1));
        Assert.assertThrows(SQLException.class, () -> rs.insertRow());
        Assert.assertThrows(SQLException.class, () -> rs.setFetchDirection(ResultSet.FETCH_REVERSE));

        for (Method m : AbstractResultSet.class.getDeclaredMethods()) {
            if (!Modifier.isPublic(m.getModifiers()) || !m.getName().startsWith("update")) {
                continue;
            }
            Object[] args = new Object[m.getParameterCount()];
            Class<?>[] types = m.getParameterTypes();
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
                    args[i] = "b";
                }
            }
            try {
                m.invoke(rs, args);
                Assert.fail("Should not support " + m.getName());
            } catch (InvocationTargetException e) {
                Assert.assertTrue(e.getCause() instanceof SQLException,
                        m.getName() + " should throw SQLException but got " + e.getCause());
            }
        }
    }
}
