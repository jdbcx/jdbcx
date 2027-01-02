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
import java.io.InputStream;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import org.testng.Assert;
import org.testng.annotations.Test;

public class ErrorHandlerTest {
    @Test(groups = { "unit" })
    public void testHandle() throws IOException {
        RuntimeException error = new RuntimeException("boom");
        Assert.assertThrows(CompletionException.class, () -> new ErrorHandler("query").handle(error));

        Properties props = new Properties();
        Option.EXEC_ERROR.setValue(props, Option.ERROR_HANDLING_IGNORE);
        ErrorHandler handler = new ErrorHandler(null, props);
        Assert.assertEquals(handler.handle(error), "");

        Option.EXEC_ERROR.setValue(props, Option.ERROR_HANDLING_RETURN);
        Assert.assertEquals(handler.handle(error), "boom");
        Assert.assertEquals(handler.handle(new RuntimeException()), null);

        try (InputStream in = handler.handle(error, StandardCharsets.UTF_8.name())) {
            Assert.assertEquals(Stream.readAllAsString(in, StandardCharsets.UTF_8), "boom");
        }

        Option.EXEC_ERROR.setValue(props, Option.ERROR_HANDLING_WARN);
        CompletionException warn = Assert.expectThrows(CompletionException.class, () -> handler.handle(error));
        Assert.assertEquals(warn.getMessage(), "boom");
        Assert.assertNull(warn.getCause());
        Assert.assertThrows(CompletionException.class, () -> handler.handle(new SocketException("socket")));
        Assert.assertThrows(CompletionException.class, () -> handler.handle(new TimeoutException("timeout")));
        Assert.assertThrows(CompletionException.class, () -> handler.handle(error).getBytes());

        final AtomicInteger closed = new AtomicInteger();
        AutoCloseable resource = closed::incrementAndGet;
        AutoCloseable failing = () -> {
            closed.incrementAndGet();
            throw new IllegalStateException("close failed");
        };
        Assert.assertSame(handler.attach((AutoCloseable[]) null), handler);
        Assert.assertSame(handler.attach(null, resource, resource, failing), handler);
        Option.EXEC_ERROR.setValue(props, Option.ERROR_HANDLING_IGNORE);
        Assert.assertEquals(handler.handle(error), "");
        Assert.assertEquals(closed.get(), 2);
    }
}
