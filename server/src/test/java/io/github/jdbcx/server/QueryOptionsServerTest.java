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
package io.github.jdbcx.server;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Properties;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Option;
import io.github.jdbcx.Stream;
import io.github.jdbcx.Utils;
import io.github.jdbcx.server.impl.JdkHttpServer;

public class QueryOptionsServerTest {
    private static final class Response {
        final int code;
        final String body;

        Response(int code, String body) {
            this.code = code;
            this.body = body;
        }
    }

    private static final class TestServer implements AutoCloseable {
        final JdkHttpServer server;
        final String baseUrl;
        final Path dir;

        TestServer(long requestTimeout, long queryTimeout) throws IOException {
            dir = Files.createTempDirectory("jdbcx-query-options-");
            final Path db = dir.resolve("test.db");
            final Path datasource = dir.resolve("datasource.properties");
            Files.write(datasource, ("jdbcUrl=jdbcx:sqlite:" + db.toAbsolutePath() + "\n").getBytes(StandardCharsets.UTF_8));
            final int port;
            try (ServerSocket socket = new ServerSocket(0)) {
                port = socket.getLocalPort();
            }
            final String context = "/bridge/";
            final Properties props = new Properties();
            Option.CONFIG_PATH.setJdbcxValue(props, "target/test-classes/test-config.properties");
            Option.SERVER_PORT.setJdbcxValue(props, String.valueOf(port));
            Option.SERVER_CONTEXT.setJdbcxValue(props, context);
            Option.SERVER_URL.setJdbcxValue(props, "http://127.0.0.1:" + port + context);
            BridgeServer.OPTION_REQUEST_TIMEOUT.setJdbcxValue(props, String.valueOf(requestTimeout));
            BridgeServer.OPTION_QUERY_TIMEOUT.setJdbcxValue(props, String.valueOf(queryTimeout));
            BridgeServer.OPTION_DATASOURCE_CONFIG.setJdbcxValue(props, datasource.toString());
            BridgeServer.OPTION_THREADS.setJdbcxValue(props, "2");
            server = new JdkHttpServer(props);
            server.start();
            baseUrl = "http://127.0.0.1:" + port + context;
        }

        Response request(String method, String path, String body, String... headerPairs) throws IOException {
            final HttpURLConnection conn = (HttpURLConnection) new URL(baseUrl + path).openConnection();
            conn.setInstanceFollowRedirects(false);
            conn.setConnectTimeout(5000);
            conn.setReadTimeout(15000);
            conn.setRequestMethod(method);
            for (int i = 0; i < headerPairs.length; i += 2) {
                conn.setRequestProperty(headerPairs[i], headerPairs[i + 1]);
            }
            if (body != null) {
                conn.setDoOutput(true);
                try (OutputStream out = conn.getOutputStream()) {
                    out.write(body.getBytes(StandardCharsets.UTF_8));
                }
            }
            final int code = conn.getResponseCode();
            InputStream in = code >= 400 ? conn.getErrorStream() : conn.getInputStream();
            final String responseBody;
            if (in != null) {
                try (InputStream input = in) {
                    responseBody = new String(Stream.readAllBytes(input), StandardCharsets.UTF_8);
                }
            } else {
                responseBody = "";
            }
            conn.disconnect();
            return new Response(code, responseBody);
        }

        String query(String sql, String... headers) throws IOException {
            final Response r = request("GET", "query?q=" + Utils.encode(sql), null, headers);
            Assert.assertEquals(r.code, HttpURLConnection.HTTP_OK, r.body);
            return r.body;
        }

        long count(String table) throws IOException {
            final Response r = request("GET", "query?f=jsonl&q=" + Utils.encode("select count(*) c from " + table), null);
            Assert.assertEquals(r.code, HttpURLConnection.HTTP_OK, r.body);
            final String body = r.body.trim();
            final int index = body.indexOf(':');
            Assert.assertTrue(index > 0, body);
            return Long.parseLong(body.substring(index + 1, body.length() - 1));
        }

        void createTable(String table) throws IOException {
            query("create table " + table + "(v integer)");
        }

        @Override
        public void close() throws IOException {
            server.stop();
            if (dir != null) {
                try (java.util.stream.Stream<Path> paths = Files.walk(dir)) {
                    paths.sorted(Comparator.reverseOrder()).forEach(p -> {
                        try {
                            Files.deleteIfExists(p);
                        } catch (IOException e) {
                            // ignore cleanup failure
                        }
                    });
                }
            }
        }
    }

    @Test(groups = { "unit" })
    public void testSyncTransactionCommitAndPoolReuse() throws IOException {
        try (TestServer server = new TestServer(5000, 5000)) {
            server.createTable("t");
            final Response insert = server.request("GET",
                    "query?q=" + Utils.encode("insert into t(v) values(1)"), null, "x-query-transaction", "true",
                    "x-query-fetch-size", "10");
            Assert.assertEquals(insert.code, HttpURLConnection.HTTP_OK, insert.body);
            Assert.assertEquals(server.count("t"), 1L, "Committed row should be visible");

            // the connection returned to the pool must still be usable
            final Response select = server.request("GET", "query?q=" + Utils.encode("select count(*) c from t"), null);
            Assert.assertEquals(select.code, HttpURLConnection.HTTP_OK, select.body);
            Assert.assertEquals(server.count("t"), 1L);
        }
    }

    @Test(groups = { "unit" })
    public void testUnclaimedAsyncRollsBackOnRequestTimeout() throws Exception {
        try (TestServer server = new TestServer(300, 5000)) {
            server.createTable("t");
            final Response submit = server.request("GET",
                    "async/job.csv?q=" + Utils.encode("insert into t(v) values(2)"), null, "x-query-transaction",
                    "true");
            Assert.assertEquals(submit.code, HttpURLConnection.HTTP_OK, submit.body);
            final String path = submit.body.substring(server.baseUrl.length());

            Thread.sleep(2000L);
            final Response late = server.request("GET", path, null);
            Assert.assertEquals(late.code, HttpURLConnection.HTTP_NOT_FOUND, late.body);
            Assert.assertEquals(server.count("t"), 0L, "Unclaimed transaction must be rolled back");
        }
    }

    @Test(groups = { "unit" })
    public void testUnclaimedAsyncRollsBackOnQueryTimeout() throws Exception {
        try (TestServer server = new TestServer(10000, 300)) {
            server.createTable("t");
            final Response submit = server.request("GET",
                    "async/qtimeout.csv?q=" + Utils.encode("insert into t(v) values(3)"), null,
                    "x-query-transaction", "true");
            Assert.assertEquals(submit.code, HttpURLConnection.HTTP_OK, submit.body);
            final String path = submit.body.substring(server.baseUrl.length());

            Thread.sleep(2000L);
            final Response late = server.request("GET", path, null);
            Assert.assertEquals(late.code, HttpURLConnection.HTTP_NOT_FOUND, late.body);
            Assert.assertEquals(server.count("t"), 0L, "Query timeout must roll back unclaimed transaction");
        }
    }

    @Test(groups = { "unit" })
    public void testRejectAsyncTransactionWhenAllTimeoutsDisabled() throws IOException {
        try (TestServer server = new TestServer(0, 0)) {
            final Response submit = server.request("GET",
                    "async/notimeout.csv?q=" + Utils.encode("select 1"), null, "x-query-transaction", "true");
            Assert.assertEquals(submit.code, HttpURLConnection.HTTP_BAD_REQUEST);
            Assert.assertTrue(submit.body.contains("timeout"), submit.body);
        }
    }

    @Test(groups = { "unit" })
    public void testClaimedAsyncStreamSurvivesRequestTimeoutAndCommits() throws Exception {
        try (TestServer server = new TestServer(400, 15000)) {
            server.createTable("t");
            final String sql = "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x<100) "
                    + "INSERT INTO t(v) SELECT a.x FROM cnt a, cnt b, cnt c RETURNING v";
            final Response submit = server.request("GET", "async/stream.csv?q=" + Utils.encode(sql), null,
                    "x-query-transaction", "true");
            Assert.assertEquals(submit.code, HttpURLConnection.HTTP_OK, submit.body);
            Assert.assertFalse(submit.body.contains("q="), "Async result URL must not repeat the query");
            final String path = submit.body.substring(server.baseUrl.length());

            final HttpURLConnection conn = (HttpURLConnection) new URL(submit.body).openConnection();
            conn.setConnectTimeout(5000);
            conn.setReadTimeout(20000);
            final int code;
            long bytes = 0L;
            try {
                code = conn.getResponseCode();
                Assert.assertEquals(code, HttpURLConnection.HTTP_OK);
                try (InputStream in = conn.getInputStream()) {
                    final byte[] buf = new byte[256];
                    int n = in.read(buf);
                    Assert.assertTrue(n > 0, "Should start streaming");
                    bytes += n;
                    Thread.sleep(1000L); // longer than the request-cache timeout
                    while ((n = in.read(buf)) != -1) {
                        bytes += n;
                    }
                }
            } finally {
                conn.disconnect();
            }
            Assert.assertTrue(bytes > 100000L, "Expected a large streamed response, got " + bytes);
            Assert.assertEquals(server.count("t"), 1000000L, "Claimed transaction should commit after stream ends");
            final Response again = server.request("GET", path, null);
            Assert.assertEquals(again.code, HttpURLConnection.HTTP_NOT_FOUND,
                    "A consumed async result must not execute the query again");
        }
    }
}
