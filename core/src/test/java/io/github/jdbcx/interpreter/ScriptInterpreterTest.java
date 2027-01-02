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
package io.github.jdbcx.interpreter;

import java.util.Properties;
import java.util.concurrent.CompletionException;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Constants;
import io.github.jdbcx.Option;
import io.github.jdbcx.QueryContext;
import io.github.jdbcx.Result;

public class ScriptInterpreterTest {
    @Test(groups = { "unit" })
    public void testInterpretResultTypes() {
        Properties config = new Properties();
        config.setProperty("language", "Groovy");
        try (QueryContext context = QueryContext.newContext()) {
            ScriptInterpreter interpreter = new ScriptInterpreter(context, config, getClass().getClassLoader());
            Properties props = new Properties();

            Result<?> result = interpreter.interpret("io.github.jdbcx.Result.of('result')", props);
            Assert.assertEquals(result.get(String.class), "result");

            result = interpreter.interpret("new java.io.ByteArrayInputStream('stream'.getBytes())", props);
            Assert.assertEquals(result.get(String.class), "stream");

            result = interpreter.interpret("new java.io.StringReader('reader')", props);
            Assert.assertEquals(result.get(String.class), "reader");

            result = interpreter
                    .interpret("java.sql.DriverManager.getConnection('jdbc:sqlite::memory:')"
                            + ".createStatement().executeQuery('select 7')", props);
            int count = 0;
            for (io.github.jdbcx.Row row : result.rows()) {
                count++;
            }
            Assert.assertEquals(count, 1);

            result = interpreter.interpret("[1, 2]", props);
            StringBuilder sb = new StringBuilder();
            for (io.github.jdbcx.Row row : result.rows()) {
                sb.append(row.value(0).asInt());
            }
            Assert.assertEquals(sb.toString(), "12");

            result = interpreter.interpret("new Object[] { 'a', 'b' }", props);
            count = 0;
            for (io.github.jdbcx.Row row : result.rows()) {
                count++;
            }
            Assert.assertEquals(count, 2);

            result = interpreter.interpret("1 + 1", props);
            Assert.assertEquals(result.get(String.class), "2");

            result = interpreter.interpret("null", props);
            Assert.assertEquals(result.get(String.class), "");

            result = interpreter.interpret("null", props);
            Assert.assertEquals(result.get(), "");

            Properties timeoutProps = new Properties();
            Option.EXEC_TIMEOUT.setValue(timeoutProps, "1");
            Assert.assertThrows(CompletionException.class,
                    () -> interpreter.interpret("Thread.sleep(200)", timeoutProps));

            props = new Properties();
            Option.EXEC_DRYRUN.setValue(props, Constants.TRUE_EXPR);
            result = interpreter.interpret("1 + 2", props);
            Assert.assertTrue(result.get(String.class).contains("Groovy"));
        }
    }

    @Test(groups = { "unit" })
    public void testConstructor() {
        Properties config = new Properties();
        config.setProperty("language", "Groovy");
        PrqlInterpreter.OPTION_TIMEOUT.getValue(config);
        ScriptInterpreter.OPTION_VAR_CONTEXT.setValue(config, "ctx");
        ScriptInterpreter.OPTION_VAR_HELPER.setValue(config, "hlp");
        try (QueryContext context = QueryContext.newContext()) {
            ScriptInterpreter interpreter = new ScriptInterpreter(context, config, getClass().getClassLoader());
            Assert.assertNotNull(interpreter);
            Assert.assertNotNull(ScriptInterpreter.OPTIONS);
        }
        Properties invalid = new Properties();
        invalid.setProperty("language", "unknown-language");
        Assert.assertThrows(IllegalArgumentException.class,
                () -> new ScriptInterpreter(QueryContext.newContext(), invalid, getClass().getClassLoader()));
    }
}
