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

import java.sql.JDBCType;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.Arrays;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Field;

public class SimpleResultSetMetaDataTest {
    @Test(groups = { "unit" })
    public void testMetaData() throws SQLException {
        SimpleResultSetMetaData md = new SimpleResultSetMetaData("cat", "sch", "tbl",
                Arrays.asList(Field.of("a", JDBCType.INTEGER), Field.of("b", JDBCType.VARCHAR)));
        Assert.assertEquals(md.getColumnCount(), 2);
        Assert.assertFalse(md.isWrapperFor(String.class));
        Assert.assertNull(md.unwrap(String.class));
        Assert.assertFalse(md.isAutoIncrement(1));
        Assert.assertTrue(md.isCaseSensitive(1));
        Assert.assertTrue(md.isSearchable(1));
        Assert.assertFalse(md.isCurrency(1));
        Assert.assertEquals(md.isNullable(1), ResultSetMetaData.columnNullable);
        Assert.assertFalse(md.isSigned(1));
        Assert.assertEquals(md.getColumnDisplaySize(1), 20);
        Assert.assertEquals(md.getColumnLabel(1), "a");
        Assert.assertEquals(md.getColumnName(2), "b");
        Assert.assertEquals(md.getSchemaName(1), "sch");
        Assert.assertEquals(md.getPrecision(1), 0);
        Assert.assertEquals(md.getScale(1), 0);
        Assert.assertEquals(md.getTableName(1), "tbl");
        Assert.assertEquals(md.getCatalogName(1), "cat");
        Assert.assertEquals(md.getColumnType(1), JDBCType.INTEGER.getVendorTypeNumber());
        Assert.assertEquals(md.getColumnTypeName(2), JDBCType.VARCHAR.name());
        Assert.assertTrue(md.isReadOnly(1));
        Assert.assertFalse(md.isWritable(1));
        Assert.assertFalse(md.isDefinitelyWritable(1));
        Assert.assertEquals(md.getColumnClassName(1), String.class.getName());
        Assert.assertThrows(SQLException.class, () -> md.getColumnLabel(3));
    }
}
