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
package io.github.jdbcx.driver.impl;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Properties;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.WrappedDriver;

public class DefaultDatabaseMetaDataTest {
    @Test(groups = { "unit" })
    public void testMetaData() throws Exception {
        WrappedDriver driver = new WrappedDriver();
        Properties props = new Properties();
        try (Connection conn = driver.connect("jdbcx:", props)) {
            DatabaseMetaData md = conn.getMetaData();
            Assert.assertNotNull(md);
            Assert.assertTrue(md.isWrapperFor(DatabaseMetaData.class));
            Assert.assertEquals(md.unwrap(DatabaseMetaData.class), md);
            Assert.assertThrows(SQLException.class, () -> md.unwrap(null));

            for (Method m : DatabaseMetaData.class.getMethods()) {
                if (m.getDeclaringClass() != DatabaseMetaData.class || "unwrap".equals(m.getName())
                        || "isWrapperFor".equals(m.getName())) {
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
                    } else if (t == long.class) {
                        args[i] = 1L;
                    } else if (t == String.class) {
                        args[i] = "table";
                    }
                }
                try {
                    Object result = m.invoke(md, args);
                    if (result instanceof ResultSet) {
                        ((ResultSet) result).close();
                    }
                } catch (InvocationTargetException e) {
                    Throwable cause = e.getCause();
                    if (!(cause instanceof SQLException) && !(cause instanceof UnsupportedOperationException)) {
                        Assert.fail(m.getName() + " failed with " + cause, cause);
                    }
                }
            }
        }
    }
}
