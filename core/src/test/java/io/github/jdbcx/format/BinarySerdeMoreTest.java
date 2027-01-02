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
package io.github.jdbcx.format;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.StringReader;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Properties;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Result;

public class BinarySerdeMoreTest {
    private static byte[] serialize(BinarySerde serde, Result<?> result) throws IOException {
        try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            serde.serialize(result, out);
            return out.toByteArray();
        }
    }

    @Test(groups = { "unit" })
    public void testAllSources() throws IOException {
        BinarySerde serde = new BinarySerde(new Properties());

        Assert.assertEquals(serialize(serde, Result.of((String) null)), new byte[0]);
        Assert.assertEquals(serialize(serde, Result.of(new ByteArrayInputStream(new byte[] { 1, 2 }), null)),
                new byte[] { 1, 2 });
        Assert.assertEquals(serialize(serde, Result.of("abc")), "abc".getBytes(StandardCharsets.UTF_8));
        Assert.assertEquals(serialize(serde, Result.of(new StringReader("reader"), null)),
                "reader".getBytes(StandardCharsets.UTF_8));
        Assert.assertThrows(UnsupportedOperationException.class,
                () -> serialize(serde, Result.of(new Object[] { "unsupported" })));
    }

    @Test(groups = { "unit" })
    public void testResultSetError() throws IOException {
        BinarySerde serde = new BinarySerde(new Properties());
        java.sql.ResultSetMetaData md = (java.sql.ResultSetMetaData) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[] { java.sql.ResultSetMetaData.class },
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "getColumnCount":
                            return 1;
                        case "getPrecision":
                            return 0;
                        case "getColumnDisplaySize":
                            return 10;
                        case "getColumnName":
                        case "getColumnTypeName":
                            return "c";
                        case "getColumnType":
                            return java.sql.Types.VARCHAR;
                        case "isNullable":
                            return java.sql.ResultSetMetaData.columnNullable;
                        case "getScale":
                            return 0;
                        case "isSigned":
                            return false;
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                });
        ResultSet rs = (ResultSet) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { ResultSet.class }, (proxy, method, args) -> {
                    if ("getMetaData".equals(method.getName())) {
                        return md;
                    } else if ("next".equals(method.getName())) {
                        throw new SQLException("mock");
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        Assert.assertThrows(IOException.class, () -> serialize(serde, Result.of(rs)));
    }
}
