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
package io.github.jdbcx.executor;

import org.testng.Assert;
import org.testng.annotations.Test;

public class JdbcQueryRequestTest {
    @Test(groups = { "unit" })
    public void testRequestAndBuilder() {
        JdbcQueryRequest request = new JdbcQueryRequest("select 1", "csv", 30, 2);
        Assert.assertEquals(request.query, "select 1");
        Assert.assertEquals(request.resultType, "csv");
        Assert.assertEquals(request.queryTimeoutSec, 30);
        Assert.assertEquals(request.parallelism, 2);
        Assert.assertEquals(request.stats, new long[] { 0L, 0L, 0L });

        JdbcQueryRequest updated = request.update().query("select 2").resultType("json").queryTimeoutSec(5)
                .parallelism(4).build();
        Assert.assertEquals(updated.query, "select 2");
        Assert.assertEquals(updated.resultType, "json");
        Assert.assertEquals(updated.queryTimeoutSec, 5);
        Assert.assertEquals(updated.parallelism, 4);
        Assert.assertEquals(updated.stats, new long[] { 0L, 0L, 0L });

        long[] stats = new long[] { 1L, 2L, 3L };
        JdbcQueryRequest withStats = request.update().stats(stats).build();
        Assert.assertSame(withStats.stats, stats);
        Assert.assertEquals(withStats.stats, new long[] { 1L, 2L, 3L });
    }
}
