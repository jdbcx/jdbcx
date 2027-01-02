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
package io.github.jdbcx;

import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;

import org.testng.Assert;
import org.testng.annotations.Test;

public class ValuesExtraTest {
    @Test(groups = { "unit" })
    public void testPrimitiveValues() {
        Assert.assertTrue(Values.of(true).asBoolean());
        Assert.assertEquals(Values.of((byte) 1).asByte(), (byte) 1);
        Assert.assertEquals(Values.of((short) 2).asShort(), (short) 2);
        Assert.assertEquals(Values.of(3).asInt(), 3);
        Assert.assertEquals(Values.of(4L).asLong(), 4L);
        Assert.assertEquals(Values.of(1.5f).asFloat(), 1.5f);
        Assert.assertEquals(Values.of(2.5d).asDouble(), 2.5d);
        Assert.assertEquals(Values.of(BigInteger.TEN).asBigInteger(), BigInteger.TEN);
        Assert.assertEquals(Values.of(BigDecimal.ONE).asBigDecimal(), BigDecimal.ONE);
        LocalDate date = LocalDate.of(2024, 1, 2);
        LocalTime time = LocalTime.of(3, 4, 5);
        LocalDateTime ts = LocalDateTime.of(date, time);
        Assert.assertEquals(Values.of(date).asDate(), date);
        Assert.assertEquals(Values.of(time).asTime(), time);
        Assert.assertEquals(Values.of(ts).asDateTime(), ts);
        Assert.assertEquals(Values.of("abc").asString(), "abc");
        Assert.assertEquals(Values.of((String) null).asString(), "");
        Assert.assertEquals(Values.of(new byte[] { 1 }).asBinary(), new byte[] { 1 });
        Assert.assertEquals(Values.of("abc").getClass(), io.github.jdbcx.value.StringValue.class);
    }

    @Test(groups = { "unit" })
    public void testObjectValues() {
        Assert.assertFalse(Values.of((Object) null).isNull() == false);
        Assert.assertEquals(Values.of((Object) "x").asString(), "x");
        Assert.assertEquals(Values.of((Object) new byte[] { 1 }).asBinary(), new byte[] { 1 });
        Assert.assertEquals(Values.of((Object) new char[] { 'a', 'b' }).asString(), "ab");
        Assert.assertEquals(Values.of((Object) (byte) 1).asByte(), (byte) 1);
        Assert.assertEquals(Values.of((Object) (short) 2).asShort(), (short) 2);
        Assert.assertEquals(Values.of((Object) 3).asInt(), 3);
        Assert.assertEquals(Values.of((Object) 4L).asLong(), 4L);
        Assert.assertEquals(Values.of((Object) 1.5f).asFloat(), 1.5f);
        Assert.assertEquals(Values.of((Object) 2.5d).asDouble(), 2.5d);
        Assert.assertEquals(Values.of((Object) BigInteger.TEN).asBigInteger(), BigInteger.TEN);
        Assert.assertEquals(Values.of((Object) BigDecimal.ONE).asBigDecimal(), BigDecimal.ONE);
        Assert.assertTrue(Values.of((Object) true).asBoolean());
        LocalDate date = LocalDate.of(2024, 1, 2);
        LocalTime time = LocalTime.of(3, 4, 5);
        LocalDateTime ts = LocalDateTime.of(date, time);
        Assert.assertEquals(Values.of((Object) date).asDate(), date);
        Assert.assertEquals(Values.of((Object) time).asTime(), time);
        Assert.assertEquals(Values.of((Object) ts).asDateTime(), ts);
        Assert.assertNotNull(Values.of((Object) new java.io.ByteArrayInputStream(new byte[0])).asBinary());
        Assert.assertEquals(Values.of((Object) new StringReader("read")).asString(), "read");
        Assert.assertThrows(UncheckedIOException.class,
                () -> Values.of((Object) new Reader() {
                    @Override
                    public int read(char[] cbuf, int off, int len) throws IOException {
                        throw new IOException("mock");
                    }

                    @Override
                    public void close() {
                    }
                }));
    }

    @Test(groups = { "unit" })
    public void testFactoryValues() {
        ValueFactory factory = ValueFactory.getInstance();
        Assert.assertNotNull(Values.ofBinary(factory, true, null));
        Assert.assertNotNull(Values.ofBoolean(factory, true, true));
        Assert.assertNotNull(Values.ofByte(factory, true, true, (byte) 1));
        Assert.assertNotNull(Values.ofChar(factory, true, 3, "a"));
        Assert.assertNotNull(Values.ofShort(factory, true, true, (short) 1));
        Assert.assertNotNull(Values.ofInt(factory, true, true, 1));
        Assert.assertNotNull(Values.ofLong(factory, true, true, 1L));
        Assert.assertNotNull(Values.ofFloat(factory, true, 1f));
        Assert.assertNotNull(Values.ofDouble(factory, true, 1d));
        Assert.assertNotNull(Values.ofBigInteger(factory, true, BigInteger.ONE));
        Assert.assertNotNull(Values.ofBigDecimal(factory, true, 2, BigDecimal.ONE));
        Assert.assertNotNull(Values.ofString(factory, true, 0, "s"));
        Assert.assertTrue(Values.ofNull(factory).isNull());
        Assert.assertNotNull(Values.ofDate(factory, true, LocalDate.now()));
        Assert.assertNotNull(Values.ofTime(factory, true, 3, LocalTime.now()));
        Assert.assertNotNull(Values.ofTimestamp(factory, true, 3, LocalDateTime.now()));
        Assert.assertNotNull(Values.of(factory, io.github.jdbcx.value.StringValue.class));
        Assert.assertThrows(IllegalArgumentException.class,
                () -> Values.of(factory, io.github.jdbcx.value.IntValue.class));
    }
}
