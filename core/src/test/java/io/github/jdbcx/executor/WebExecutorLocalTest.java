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

import java.io.IOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import org.testng.Assert;
import org.testng.annotations.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import io.github.jdbcx.Option;
import io.github.jdbcx.Stream;

public class WebExecutorLocalTest {
    static final class TestHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            final String path = exchange.getRequestURI().getPath();
            final byte[] body = Stream.readAllBytes(exchange.getRequestBody());
            String response;
            int code = 200;
            if ("/error".equals(path)) {
                code = 500;
                response = "boom";
            } else if ("/error-empty".equals(path)) {
                code = 500;
                response = "";
            } else if ("/redirect".equals(path)) {
                code = 302;
                exchange.getResponseHeaders().add("Location", "/echo");
                response = "redirect";
            } else if ("/auth".equals(path)) {
                String auth = exchange.getRequestHeaders().getFirst("Authorization");
                if (auth == null || !auth.startsWith("Basic ")) {
                    code = 401;
                    response = "unauthorized";
                } else {
                    response = "auth:" + auth;
                }
            } else {
                response = new StringBuilder().append(exchange.getRequestMethod()).append('|')
                        .append(String.valueOf(exchange.getRequestURI().getQuery())).append('|')
                        .append(String.valueOf(exchange.getRequestHeaders().getFirst("Authorization"))).append('|')
                        .append(String.valueOf(exchange.getRequestHeaders().getFirst("User-Agent"))).append('|')
                        .append(String.valueOf(exchange.getRequestHeaders().getFirst("X-Test"))).append('|')
                        .append(new String(body, StandardCharsets.UTF_8)).toString();
            }
            final byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(code, code == 500 && bytes.length == 0 ? -1 : bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }
    }

    @Test(groups = { "unit" })
    public void testLocalHttp() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", new TestHandler());
        server.start();
        try {
            final int port = server.getAddress().getPort();
            final String base = "http://127.0.0.1:" + port;
            final WebExecutor executor = new WebExecutor(null, null);
            final Properties props = new Properties();

            URL echo = new URL(base + "/echo?q=1");
            Map<String, Object> headers = new HashMap<>();
            headers.put("X-Test", "abc");
            headers.put("X-Empty", "");
            headers.put("X-Ignore", null);
            Assert.assertEquals(Stream.readAllAsString(executor.get(echo, props, headers)),
                    "GET|q=1|null|" + WebExecutor.DEFAULT_USER_AGENT + "|abc|");
            Assert.assertEquals(Stream.readAllAsString(executor.get(echo, props, new HashMap<>())),
                    "GET|q=1|null|" + WebExecutor.DEFAULT_USER_AGENT + "|null|");

            Map<String, Object> customUa = Collections.singletonMap(WebExecutor.HEADER_USER_AGENT, "test-agent");
            Assert.assertEquals(Stream.readAllAsString(executor.get(echo, props, customUa)),
                    "GET|q=1|null|test-agent|null|");

            Assert.assertEquals(
                    Stream.readAllAsString(executor.get(new URL("http://user:pass@127.0.0.1:" + port + "/auth"), props,
                            null)),
                    "auth:Basic dXNlcjpwYXNz");
            Assert.assertEquals(
                    Stream.readAllAsString(executor.get(new URL("http://dXNlcg@127.0.0.1:" + port + "/auth"), props,
                            null)),
                    "auth:Basic ZFhObGNnOg==");
            Assert.assertThrows(IOException.class,
                    () -> executor.get(new URL("http://127.0.0.1:" + port + "/auth"), props, null));

            Assert.assertEquals(Stream.readAllAsString(executor.post(echo, "payload", props, new HashMap<>())),
                    "POST|q=1|null|" + WebExecutor.DEFAULT_USER_AGENT + "|null|payload");
            Assert.assertEquals(Stream.readAllAsString(executor.post(echo, null, props, new HashMap<>())),
                    "POST|q=1|null|" + WebExecutor.DEFAULT_USER_AGENT + "|null|");
            Assert.assertEquals(Stream.readAllAsString(executor.execute(echo, null, props, new HashMap<>())),
                    "GET|q=1|null|" + WebExecutor.DEFAULT_USER_AGENT + "|null|");
            Assert.assertEquals(Stream.readAllAsString(executor.execute(echo, "body", props, new HashMap<>())),
                    "POST|q=1|null|" + WebExecutor.DEFAULT_USER_AGENT + "|null|body");

            Properties inputFileProps = new Properties();
            Option.INPUT_FILE.setValue(inputFileProps, "pom.xml");
            Assert.assertTrue(Stream.readAllBytes(
                    executor.execute(new URL(base + "/echo"), null, inputFileProps, null)).length > 0);
            Option.INPUT_FILE.setValue(inputFileProps, "non-existing-file");
            Assert.assertThrows(IllegalArgumentException.class,
                    () -> executor.execute(new URL(base + "/echo"), null, inputFileProps, null));

            Properties dryRun = new Properties();
            Option.EXEC_DRYRUN.setValue(dryRun, "true");
            String dry = Stream.readAllAsString(executor.execute(echo, "req", dryRun, headers));
            Assert.assertTrue(dry.contains("url=" + echo));
            Assert.assertTrue(dry.contains("request=req"));
            Assert.assertTrue(dry.contains("connect_timeout_ms="));

            try {
                executor.get(new URL(base + "/error"), props, null);
                Assert.fail("Should fail for error response");
            } catch (IOException e) {
                Assert.assertEquals(e.getMessage(), "boom");
            }
            Assert.assertThrows(IOException.class,
                    () -> executor.get(new URL(base + "/error-empty"), props, null));

            Properties noRedirect = new Properties();
            WebExecutor.OPTION_FOLLOW_REDIRECT.setValue(noRedirect, "false");
            Assert.assertThrows(IOException.class,
                    () -> executor.get(new URL(base + "/redirect"), noRedirect, null));
            Assert.assertEquals(Stream.readAllAsString(executor.get(new URL(base + "/redirect"), props, new HashMap<>())),
                    "GET|null|null|" + WebExecutor.DEFAULT_USER_AGENT + "|null|");

            Properties badProxy = new Properties();
            Option.PROXY.setValue(badProxy, "ftp://localhost");
            Assert.assertThrows(UnknownHostException.class,
                    () -> executor.openConnection(echo, badProxy, null));
            Option.PROXY.setValue(badProxy, "http://[bad");
            Assert.assertThrows(UnknownHostException.class,
                    () -> executor.openConnection(echo, badProxy, null));

            Properties timeoutProps = new Properties();
            timeoutProps.setProperty(Option.EXEC_TIMEOUT.getName(), "100");
            WebExecutor.OPTION_SOCKET_TIMEOUT.setValue(timeoutProps, "30000");
            Assert.assertEquals(executor.getConnectTimeout(timeoutProps), 100);
            Assert.assertEquals(executor.getSocketTimeout(timeoutProps), 100);
            HttpURLConnection conn = executor.openConnection(echo, timeoutProps, null);
            Assert.assertNotNull(conn);
            conn.disconnect();
        } finally {
            server.stop(0);
        }
    }
}
