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

import java.sql.ResultSet;

import org.testng.Assert;
import org.testng.annotations.Test;

public class DefaultStatementTest {
    @Test(groups = { "unit" })
    public void testNullConnection() {
        IllegalArgumentException exp = Assert.expectThrows(IllegalArgumentException.class,
                () -> new DefaultStatement(null, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY,
                        ResultSet.HOLD_CURSORS_OVER_COMMIT));
        Assert.assertEquals(exp.getMessage(), "Non-null conn is required");
    }
}
