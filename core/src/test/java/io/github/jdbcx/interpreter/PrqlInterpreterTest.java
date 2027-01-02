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

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Constants;
import io.github.jdbcx.Option;
import io.github.jdbcx.QueryContext;
import io.github.jdbcx.Result;
import io.github.jdbcx.executor.CommandLineExecutor;

public class PrqlInterpreterTest {
    @Test(groups = { "unit" })
    public void testInterpret() {
        Properties config = new Properties();
        CommandLineExecutor.OPTION_CLI_PATH.setValue(config, Constants.IS_WINDOWS ? "cmd /c echo" : "echo");
        CommandLineExecutor.OPTION_CLI_TEST_ARGS.setValue(config, "ok");
        PrqlInterpreter.OPTION_COMPILE_TARGET.setValue(config, "clickhouse");
        PrqlInterpreter.OPTION_COMPILE_OPTIONS.setValue(config, "--no-format");

        try (QueryContext context = QueryContext.newContext()) {
            PrqlInterpreter interpreter = new PrqlInterpreter(context, config);

            Properties props = new Properties();
            Option.EXEC_DRYRUN.setValue(props, Constants.TRUE_EXPR);
            PrqlInterpreter.OPTION_COMPILE_OPTIONS.setValue(props, "--no-format, --compact");
            Result<?> result = interpreter.interpret("from tbl", props);
            String dryRun = result.get(String.class);
            Assert.assertTrue(dryRun.contains("compile"));
            Assert.assertTrue(dryRun.contains("-t"));
            Assert.assertTrue(dryRun.contains("sql.clickhouse"));
            Assert.assertTrue(dryRun.contains("--no-format"));
            Assert.assertTrue(dryRun.contains("--compact"));
            Assert.assertTrue(dryRun.contains("from tbl"));

            PrqlInterpreter.OPTION_COMPILE_TARGET.setValue(props, "");
            PrqlInterpreter.OPTION_COMPILE_OPTIONS.setValue(props, "");
            result = interpreter.interpret("from tbl2", props);
            Assert.assertFalse(result.get(String.class).contains("-t"));

            props = new Properties();
            Option.EXEC_PARALLELISM.setValue(props, "1");
            result = interpreter.interpret("from tbl3", props);
            Assert.assertNotNull(result);
            Assert.assertNotNull(result.get());
        }

        Properties anyConfig = new Properties();
        CommandLineExecutor.OPTION_CLI_PATH.setValue(anyConfig, Constants.IS_WINDOWS ? "cmd /c echo" : "echo");
        CommandLineExecutor.OPTION_CLI_TEST_ARGS.setValue(anyConfig, "ok");
        PrqlInterpreter.OPTION_COMPILE_TARGET.setValue(anyConfig, "any");
        try (QueryContext context = QueryContext.newContext()) {
            PrqlInterpreter interpreter = new PrqlInterpreter(context, anyConfig);
            Properties props = new Properties();
            Option.EXEC_DRYRUN.setValue(props, Constants.TRUE_EXPR);
            Assert.assertNotNull(interpreter.interpret("from tbl", props));
        }

        Properties invalidConfig = new Properties();
        CommandLineExecutor.OPTION_CLI_PATH.setValue(invalidConfig, "non-existing-prqlc-command");
        Assert.assertThrows(IllegalArgumentException.class, () -> new PrqlInterpreter(null, invalidConfig));
    }
}
