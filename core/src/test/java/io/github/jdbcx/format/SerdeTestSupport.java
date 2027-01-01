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

import java.math.BigDecimal;
import java.sql.JDBCType;
import java.util.Arrays;
import java.util.List;

import io.github.jdbcx.Field;
import io.github.jdbcx.Result;

final class SerdeTestSupport {
    private SerdeTestSupport() {
    }

    static List<Field> allTypeFields() {
        return Arrays.asList(
                Field.of("bool", JDBCType.BOOLEAN),
                Field.of("bit1", JDBCType.BIT),
                Field.of("bit8", "", JDBCType.BIT, true, 8, 0, false),
                Field.of("bin", JDBCType.BINARY),
                Field.of("tiny", JDBCType.TINYINT),
                Field.of("small", JDBCType.SMALLINT),
                Field.of("int", JDBCType.INTEGER),
                Field.of("big", JDBCType.BIGINT),
                Field.of("real", JDBCType.REAL),
                Field.of("float", JDBCType.FLOAT),
                Field.of("double", JDBCType.DOUBLE),
                Field.of("dec", "", JDBCType.DECIMAL, true, 10, 2, true),
                Field.of("date", JDBCType.DATE),
                Field.of("time0", "", JDBCType.TIME, true, 9, 0, false),
                Field.of("time3", "", JDBCType.TIME, true, 12, 0, false),
                Field.of("time6", "", JDBCType.TIME, true, 15, 0, false),
                Field.of("time9", "", JDBCType.TIME, true, 18, 0, false),
                Field.of("ts0", "", JDBCType.TIMESTAMP, true, 20, 0, false),
                Field.of("ts3", "", JDBCType.TIMESTAMP, true, 23, 0, false),
                Field.of("ts6", "", JDBCType.TIMESTAMP, true, 26, 0, false),
                Field.of("ts9", "", JDBCType.TIMESTAMP, true, 29, 0, false),
                Field.of("char", JDBCType.CHAR),
                Field.of("varchar", JDBCType.VARCHAR),
                Field.of("utiny", "", JDBCType.TINYINT, true, 3, 0, false),
                Field.of("usmall", "", JDBCType.SMALLINT, true, 5, 0, false),
                Field.of("uint", "", JDBCType.INTEGER, true, 10, 0, false),
                Field.of("ubig", "", JDBCType.BIGINT, true, 19, 0, false));
    }

    static Result<?> allTypesResult() {
        final List<Field> fields = allTypeFields();
        return Result.of(fields, new Object[][] {
                { true, true, new byte[] { 1 }, new byte[] { 1, 2, 3 }, (byte) 1, (short) 2, 3, 4L, 1.5f, 2.5f,
                        3.5d, new BigDecimal("123.45"), "2020-01-02", "12:34:56", "12:34:56.123",
                        "12:34:56.123456", "12:34:56.123456789", "2020-01-02 12:34:56",
                        "2020-01-02 12:34:56.123", "2020-01-02 12:34:56.123456",
                        "2020-01-02 12:34:56.123456789", "c", "hello", "100", "30000", "123",
                        "123456789" },
                new Object[fields.size()],
                { false, false, new byte[] { 2 }, new byte[] { 4, 5 }, (byte) 6, (short) 7, 8, 9L, 10.5f, 11.5f,
                        12.5d, new BigDecimal("67.89"), "2021-02-03", "01:02:03", "01:02:03.004",
                        "01:02:03.004005", "01:02:03.004005006", "2021-02-03 01:02:03",
                        "2021-02-03 01:02:03.004", "2021-02-03 01:02:03.004005",
                        "2021-02-03 01:02:03.004005006", "d", "world", "50", "15000", "123", "456" }
        });
    }
}
