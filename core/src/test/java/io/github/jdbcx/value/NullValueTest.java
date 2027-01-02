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
package io.github.jdbcx.value;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Constants;
import io.github.jdbcx.Value;
import io.github.jdbcx.ValueFactory;

public class NullValueTest {
    @Test(groups = { "unit" })
    public void testNullValue() throws Exception {
        Assert.assertSame(NullValue.of(null), NullValue.INSTANCE);
        Value v = NullValue.of(ValueFactory.getInstance());
        Assert.assertNotSame(v, NullValue.INSTANCE);
        Assert.assertTrue(v.isNull());
        Assert.assertEquals(v.toJsonExpression(), Constants.NULL_STR);
        Assert.assertEquals(v.toSqlExpression(), Constants.NULL_EXPR);
        Assert.assertNull(v.asObject());
        Assert.assertEquals(v.asString(), "");
        Assert.assertSame(v.resetToDefault(), v);
        Assert.assertSame(v.resetToNull(), v);

        try (Connection conn = DriverManager.getConnection("jdbc:sqlite::memory:");
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("select 1")) {
            Assert.assertTrue(rs.next());
            Assert.assertSame(v.updateFrom(rs, 1), v);
        }
    }
}
