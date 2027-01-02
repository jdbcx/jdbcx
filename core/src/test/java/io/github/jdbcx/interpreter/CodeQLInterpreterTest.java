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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletionException;

import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.Test;

import io.github.jdbcx.Constants;
import io.github.jdbcx.Option;
import io.github.jdbcx.QueryContext;
import io.github.jdbcx.Result;
import io.github.jdbcx.executor.CommandLineExecutor;

public class CodeQLInterpreterTest {
    private static Path createMockCodeQL() throws IOException {
        Path dir = Files.createTempDirectory("jdbcx-codeql-");
        dir.toFile().deleteOnExit();
        Path script = dir.resolve("codeql");
        String content = "#!/bin/sh\n"
                + "out=\"\"\n"
                + "prev=\"\"\n"
                + "for a in \"$@\"; do\n"
                + "  if [ \"$prev\" = \"-o\" ]; then out=\"$a\"; fi\n"
                + "  prev=\"$a\"\n"
                + "done\n"
                + "case \"$1\" in\n"
                + "  -V) echo \"CodeQL test\";;\n"
                + "  resolve) printf 'pack.one (1.0.0)\\npack.two (2.0.0)\\n';;\n"
                + "  query) if [ -n \"$out\" ]; then printf 'bqrs-data' > \"$out\"; fi; echo \"query output\";;\n"
                + "  bqrs) echo \"decoded output\";;\n"
                + "  *) echo \"ok\";;\n"
                + "esac\n";
        Files.write(script, content.getBytes(StandardCharsets.UTF_8));
        Assert.assertTrue(script.toFile().setExecutable(true));
        script.toFile().deleteOnExit();
        return script;
    }

    private static Properties mockConfig(Path script, Path workDir) {
        Properties props = new Properties();
        Option.WORK_DIRECTORY.setValue(props, workDir.toAbsolutePath().toString());
        CommandLineExecutor.OPTION_CLI_PATH.setValue(props, script.toAbsolutePath().toString());
        CommandLineExecutor.OPTION_CLI_TEST_ARGS.setValue(props, "-V");
        return props;
    }

    @Test(groups = { "unit" })
    public void testGetAllQlPacks() throws IOException {
        if (Constants.IS_WINDOWS) {
            throw new SkipException("Shell script based test is skipped on Windows");
        }
        Path script = createMockCodeQL();
        Path workDir = Files.createTempDirectory("jdbcx-codeql-work-");
        workDir.toFile().deleteOnExit();

        Properties props = mockConfig(script, workDir);
        List<String> packs = CodeQLInterpreter.getAllQlPacks(props);
        Assert.assertEquals(packs, java.util.Arrays.asList("pack.one", "pack.two"));

        props.setProperty(CommandLineExecutor.OPTION_CLI_PATH.getName(), "non-existing-codeql-command");
        Assert.assertEquals(CodeQLInterpreter.getAllQlPacks(props), Collections.emptyList());
        Assert.assertThrows(IllegalArgumentException.class, () -> new CodeQLInterpreter(null, props));
    }

    @Test(groups = { "unit" })
    public void testInterpret() throws Exception {
        if (Constants.IS_WINDOWS) {
            throw new SkipException("Shell script based test is skipped on Windows");
        }
        Path script = createMockCodeQL();
        Path workDir = Files.createTempDirectory("jdbcx-codeql-work-");
        Files.write(workDir.resolve("qlpack.yml"), "name: test\n".getBytes(StandardCharsets.UTF_8));

        Properties config = mockConfig(script, workDir);
        QueryContext context = QueryContext.newContext();
        CodeQLInterpreter interpreter = new CodeQLInterpreter(context, config);

        Properties missingConfig = mockConfig(script, Files.createTempDirectory("jdbcx-codeql-empty-"));
        CompletionException error = Assert.expectThrows(CompletionException.class,
                () -> new CodeQLInterpreter(context, config).interpret("select 1", missingConfig));
        Assert.assertNotNull(error);

        Properties props = new Properties();
        CodeQLInterpreter.OPTION_FORMAT.setValue(props, "text");
        Result<?> result = interpreter.interpret("select 1", props);
        Assert.assertNotNull(result);
        Assert.assertEquals(result.get(String.class).trim(), "query output");

        props = new Properties();
        Option.EXEC_DRYRUN.setValue(props, Constants.TRUE_EXPR);
        CodeQLInterpreter.OPTION_QUERY_ARGS.setValue(props, "--foo  bar");
        CodeQLInterpreter.OPTION_SEARCH_PATH.setValue(props, ".");
        CodeQLInterpreter.OPTION_DATABASE.setValue(props, "db");
        result = interpreter.interpret("select 2", props);
        Assert.assertTrue(result.get(String.class).contains("query run"));

        Path input = Files.createTempFile("jdbcx-codeql-query-", ".ql");
        input.toFile().deleteOnExit();
        props = new Properties();
        Option.INPUT_FILE.setValue(props, input.toAbsolutePath().toString());
        CodeQLInterpreter.OPTION_FORMAT.setValue(props, "text");
        result = interpreter.interpret("select 3", props);
        Assert.assertNotNull(result);

        props = new Properties();
        CodeQLInterpreter.OPTION_FORMAT.setValue(props, "bqrs");
        result = interpreter.interpret("select 4", props);
        Assert.assertEquals(result.get(String.class), "bqrs-data");

        props = new Properties();
        CodeQLInterpreter.OPTION_FORMAT.setValue(props, "json");
        CodeQLInterpreter.OPTION_DECODE_ARGS.setValue(props, "--verbose  --compact");
        result = interpreter.interpret("select 5", props);
        Assert.assertEquals(result.get(String.class).trim(), "decoded output");

        Properties missing = mockConfig(script, Files.createTempDirectory("jdbcx-codeql-empty2-"));
        Option.EXEC_ERROR.setValue(missing, Option.ERROR_HANDLING_RETURN);
        result = new CodeQLInterpreter(context, config).interpret("select 6", missing);
        Assert.assertTrue(result.get(String.class).contains("qlpack.yml"));

        CodeQLInterpreter.deleteFile(null);
        CodeQLInterpreter.deleteFile(workDir.resolve("missing-file").toFile());
    }
}
