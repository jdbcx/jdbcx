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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Format;
import io.github.jdbcx.Value;
import io.github.jdbcx.ValueFactory;

public class WrappedValueTest {
    @Test(groups = { "unit" })
    public void testDelegation() {
        final ValueFactory factory = ValueFactory.getInstance();
        final WrappedValue numeric = new WrappedValue(StringValue.of(factory, true, 0, "1"));
        Assert.assertEquals(numeric.getFactory(), factory);
        Assert.assertFalse(numeric.isUpdated());
        Assert.assertFalse(numeric.isNull());
        Assert.assertTrue(numeric.isUpdated());
        Assert.assertFalse(numeric.isNaN());
        Assert.assertFalse(numeric.isInfinity());
        Assert.assertEquals(numeric.asBinary(), new byte[] { '1' });
        Assert.assertEquals(numeric.asBinary(StandardCharsets.UTF_8), new byte[] { '1' });
        Assert.assertTrue(numeric.asBoolean());
        Assert.assertEquals(numeric.asChar(), '\1');
        Assert.assertEquals(numeric.asByte(), (byte) 1);
        Assert.assertEquals(numeric.asShort(), (short) 1);
        Assert.assertEquals(numeric.asInt(), 1);
        Assert.assertEquals(numeric.asLong(), 1L);
        Assert.assertEquals(numeric.asFloat(), 1F);
        Assert.assertEquals(numeric.asDouble(), 1D);
        Assert.assertEquals(numeric.asBigInteger(), BigInteger.ONE);
        Assert.assertEquals(numeric.asBigDecimal(), BigDecimal.ONE);
        Assert.assertEquals(numeric.asBigDecimal(2), new BigDecimal("0.01"));
        Assert.assertEquals(numeric.asEnum(Format.class), Format.TSV);
        Assert.assertEquals(numeric.asObject(), "1");
        Assert.assertEquals(numeric.asObject(String.class), "1");
        Assert.assertEquals(numeric.asString(), "1");
        Assert.assertEquals(numeric.asString(StandardCharsets.UTF_8), "1");
        Assert.assertEquals(numeric.asAsciiString(), "1");
        Assert.assertEquals(numeric.asUnicodeString(), "1");
        Assert.assertEquals(numeric.toJsonExpression(), "\"1\"");
        Assert.assertEquals(numeric.toSqlExpression(), "'1'");

        final LocalDate date = LocalDate.of(2024, 2, 11);
        final WrappedValue d = new WrappedValue(DateValue.of(factory, true, date));
        Assert.assertEquals(d.asDate(), date);
        Assert.assertEquals(d.asSqlDate().toLocalDate(), date);

        final LocalTime time = LocalTime.of(8, 54, 50, 123456789);
        final WrappedValue t = new WrappedValue(TimeValue.of(factory, true, 9, time));
        Assert.assertEquals(t.asTime(), time);
        Assert.assertEquals(t.asTime(3), LocalTime.of(8, 54, 50, 123000000));
        Assert.assertEquals(t.asTime(9), time);
        Assert.assertEquals(t.asSqlTime().toLocalTime(), LocalTime.of(8, 54, 50));

        final LocalDateTime timestamp = LocalDateTime.of(2024, 2, 11, 8, 54, 50, 123456789);
        final WrappedValue ts = new WrappedValue(DateTimeValue.of(factory, true, 9, timestamp));
        Assert.assertEquals(ts.asDateTime(), timestamp);
        Assert.assertEquals(ts.asDateTime(3), LocalDateTime.of(2024, 2, 11, 8, 54, 50, 123000000));
        Assert.assertEquals(ts.asSqlTimestamp().toLocalDateTime(), timestamp);
        try {
            Assert.assertNotNull(ts.asInstant());
        } catch (RuntimeException expected) {
            Assert.assertNotNull(expected.getMessage());
        }
        try {
            Assert.assertNotNull(ts.asInstant(3));
        } catch (RuntimeException expected) {
            Assert.assertNotNull(expected.getMessage());
        }
        Assert.assertNotNull(ts.asOffsetDateTime());
        Assert.assertNotNull(ts.asOffsetDateTime(3));
        Assert.assertNotNull(ts.asZonedDateTime());
        Assert.assertNotNull(ts.asZonedDateTime(3));
    }

    @Test(groups = { "unit" })
    public void testResetAndUpdate() throws Exception {
        final ValueFactory factory = ValueFactory.getInstance();
        final WrappedValue v = new WrappedValue(IntValue.of(factory, true, true, 42));
        Assert.assertFalse(v.isUpdated());
        Assert.assertEquals(v.asInt(), 42);
        Assert.assertTrue(v.isUpdated());

        Assert.assertSame(v.resetToDefault(), v);
        Assert.assertFalse(v.isUpdated());
        Assert.assertEquals(v.asInt(), factory.getDefaultInt());
        Assert.assertSame(v.resetToNull(), v);
        Assert.assertFalse(v.isUpdated());
        Assert.assertTrue(v.isNull());
        Assert.assertSame(v.resetToDefault(), v);
        Assert.assertFalse(v.isNull());

        try (Connection conn = DriverManager.getConnection("jdbc:sqlite::memory:");
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("select 321")) {
            Assert.assertTrue(rs.next());
            Assert.assertSame(v.updateFrom(rs, 1), v);
            Assert.assertTrue(v.isUpdated());
            Assert.assertEquals(v.asInt(), 321);
        }
    }
}
