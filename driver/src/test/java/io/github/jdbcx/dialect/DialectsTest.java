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
package io.github.jdbcx.dialect;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Format;

public class DialectsTest {
    @Test(groups = { "unit" })
    public void testDialects() {
        Assert.assertNotNull(DefaultDialect.getInstance().getMapper());
        Assert.assertNotNull(DefaultDialect.getInstance().getPreferredFormat());
        Assert.assertFalse(DefaultDialect.getInstance().supportMultipleResultSetsPerStatement());
        Assert.assertTrue(DefaultDialect.getInstance().supports(Format.CSV));

        ClickHouseDialect ch = new ClickHouseDialect();
        Assert.assertNotNull(ch.getMapper());
        Assert.assertEquals(ch.getPreferredFormat(), Format.ARROW_STREAM);
        Assert.assertTrue(ch.supportMultipleResultSetsPerStatement());
        for (Format f : Format.values()) {
            boolean expected = f != Format.AVRO_BINARY && f != Format.AVRO_JSON;
            Assert.assertEquals(ch.supports(f), expected, f.name());
        }
        Assert.assertFalse(ch.supports((Format) null));

        DuckDBDialect duck = new DuckDBDialect();
        Assert.assertNotNull(duck.getMapper());
        Assert.assertEquals(duck.getPreferredFormat(), Format.CSV);
        for (Format f : Format.values()) {
            boolean expected = f == Format.CSV || f == Format.JSONL || f == Format.NDJSON
                    || f == Format.PARQUET || f == Format.VALUES;
            Assert.assertEquals(duck.supports(f), expected, f.name());
        }
    }
}
