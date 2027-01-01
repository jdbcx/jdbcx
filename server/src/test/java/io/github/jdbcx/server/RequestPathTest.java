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

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.URL;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import io.github.jdbcx.ConfigManager;
import io.github.jdbcx.Option;
import io.github.jdbcx.Stream;
import io.github.jdbcx.Utils;
import io.github.jdbcx.ValueFactory;
import io.github.jdbcx.server.impl.JdkHttpServer;

public class RequestPathTest {
    private static final String CONTEXT = "/bridge/";

    private JdkHttpServer server;
    private String baseUrl;

    @BeforeClass(groups = { "unit" })
    public void startServer() throws IOException {
        final int port = freePort();

        Properties props = new Properties();
        Option.CONFIG_PATH.setJdbcxValue(props, "target/test-classes/test-config.properties");
        Option.SERVER_PORT.setJdbcxValue(props, String.valueOf(port));
        Option.SERVER_CONTEXT.setJdbcxValue(props, CONTEXT);
        Option.SERVER_URL.setJdbcxValue(props, "http://127.0.0.1:" + port + CONTEXT);
        JdkHttpServer.OPTION_DATASOURCE_CONFIG.setJdbcxValue(props, "target/test-classes/test-datasource.properties");
        server = new JdkHttpServer(props);
        server.start();
        baseUrl = "http://127.0.0.1:" + port + CONTEXT;
    }

    @AfterClass(groups = { "unit" })
    public void stopServer() {
        if (server != null) {
            server.stop();
        }
    }

    @Test(groups = { "unit" })
    public void testFixedRoutes() throws Exception {
        Response response = request("GET", "metrics", null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertTrue(response.header("Content-Type").startsWith("text/plain"),
                "Metrics should be plain text");
        Assert.assertTrue(response.body.startsWith("# HELP"), "Should contain metrics");
        Assert.assertTrue(response.body.contains("cache_evictions_total{"), "Should contain cache metrics");

        response = request("GET", "config", null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertTrue(response.header("Content-Type").startsWith("text/plain"),
                "Server configuration should be plain text");
        Properties config = new Properties();
        config.load(new java.io.StringReader(response.body));
        Assert.assertEquals(config, server.getConfig(), "Should return server configuration");

        response = request("GET", "config/db", null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(response.header("Content-Type"), "application/json");
        Assert.assertTrue(response.body.contains("{\"id\":\"my-duckdb\",\"description\":"));
        Assert.assertTrue(response.body.contains("{\"id\":\"my-sqlite\",\"description\":"));
        Assert.assertEquals(request("GET", "config/script", null).body, "[]");
        Assert.assertEquals(request("GET", "config/notsupported", null).body, "[]");

        response = request("GET", "config/db/my-sqlite", null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertTrue(response.body.startsWith(
                "{\"type\":\"db\",\"id\":\"my-sqlite\",\"aliases\":[\"local-sqlite\",\"private-sqlite\"]"));
        Assert.assertEquals(request("GET", "config/db/nonexist", null).body, "{\"type\":\"db\"}");
        Assert.assertEquals(request("GET", "config/db/nonexist/nonexist", null).body, "{\"type\":\"db\"}");

        response = request("GET", "llms.txt", null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(response.header("Content-Type"), "text/markdown");
        Assert.assertTrue(response.body.startsWith("# JDBCX Bridge Server"));
    }

    @Test(groups = { "unit" })
    public void testRouteFallthroughAndNotFound() throws Exception {
        // config paths with more than three segments fall through to query handling
        Assert.assertEquals(request("GET", "config/a/b/c/d", null).code, HttpURLConnection.HTTP_NOT_FOUND);

        Assert.assertEquals(request("GET", "unknown", null).code, HttpURLConnection.HTTP_NOT_FOUND);
        Assert.assertEquals(request("GET", "query", null).code, HttpURLConnection.HTTP_NOT_FOUND);
        Assert.assertEquals(request("GET", "error/missing", null).code, HttpURLConnection.HTTP_NOT_FOUND);
    }

    @Test(groups = { "unit" })
    public void testQueryModesAndFormats() throws Exception {
        Response response = request("GET", "?q=" + Utils.encode("select 1 a"), null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertTrue(response.body.startsWith(baseUrl), "Submit response should be a URL");
        Assert.assertNull(response.header("Content-Type"), "Submit response should not have content type");
        Assert.assertNull(response.header("Content-Encoding"), "Submit response should not have content encoding");

        response = request("GET", "query?q=" + Utils.encode("select 1 a"), null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(response.header("Content-Type"), "text/csv");
        Assert.assertEquals(response.body, "a\n1");

        response = request("GET", "query?f=jsonl&q=" + Utils.encode("select 1 a"), null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(response.header("Content-Type"), "application/jsonl");
        Assert.assertEquals(response.body, "{\"a\":1}");

        response = request("GET", "my.csv?q=" + Utils.encode("select 1"), null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(response.header("Content-Type"), "text/csv");
        Assert.assertEquals(response.body, "1\n1");

        response = request("GET", "query/my.csv.gz?q=" + Utils.encode("select 1"), null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(response.header("Content-Type"), "text/csv");
        Assert.assertEquals(response.header("Content-Encoding"), "gzip");
        Assert.assertTrue(response.bodyBytes.length > 0);
    }

    @Test(groups = { "unit" })
    public void testModePrecedence() throws Exception {
        // query parameter overrides path
        Response response = request("GET", "query?m=r&q=" + Utils.encode("select 1"), null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_MOVED_TEMP);
        Assert.assertNotNull(response.header("Location"));
        Assert.assertEquals(response.body, response.header("Location"));

        // header overrides path
        response = request("GET", "redirect?q=" + Utils.encode("select 1"), null, "x-query-mode", "query");
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(response.header("Content-Type"), "text/csv");
        Assert.assertEquals(response.body, "1\n1");
    }

    @Test(groups = { "unit" })
    public void testMethodAndRequestBody() throws Exception {
        Response response = request("POST", "query", "select 1 a", "Accept", "application/jsonl");
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(response.header("Content-Type"), "application/jsonl");
        Assert.assertEquals(response.body, "{\"a\":1}");

        response = request("HEAD", "query?q=" + Utils.encode("select 1"), null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(response.body, "");
    }

    @Test(groups = { "unit" })
    public void testAsyncBatchAndMutation() throws Exception {
        Response response = request("GET", "async/job1.csv?q=" + Utils.encode("select 1"), null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertTrue(response.body.contains(baseUrl + "job1.csv"), "Async response should contain a URL");

        Response asyncResult = request("GET", "job1.csv", null);
        Assert.assertEquals(asyncResult.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(asyncResult.body, "1\n1");

        response = request("POST", "batch", "--;; g1\nselect 1\n--;; g2\nselect 2", "Accept", "text/csv");
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(response.header("Content-Type"), "text/csv");
        Assert.assertEquals(response.body, "2\n2");

        response = request("POST", "mutate?q=" + Utils.encode("select 1"), "select 2");
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(response.body, "1\n1");
        Assert.assertEquals(request("POST", "mutate", "select 1").code, HttpURLConnection.HTTP_NOT_FOUND);
    }

    @Test(groups = { "unit" })
    public void testQueryErrors() throws Exception {
        Response response = request("GET", "query?q=" + Utils.encode("select * from missing_table"), null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_INTERNAL_ERROR);
        Assert.assertTrue(response.body.length() > 0, "Query error should be returned");

        response = request("GET", "async?q=" + Utils.encode("select * from missing_table"), null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_INTERNAL_ERROR);

        response = request("GET", "async/fail-job.csv?q=" + Utils.encode("select * from missing_table"), null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_INTERNAL_ERROR);
        response = request("GET", "error/fail-job", null);
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(response.header("Content-Type"), "text/plain");
        Assert.assertTrue(response.body.contains("missing_table"), "Should return the cached query error");
    }

    @Test(groups = { "unit" })
    public void testSecretRoutes() throws Exception {
        Response response = request("POST", "encrypt", "{\"a\":\"123\"}");
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_BAD_REQUEST);

        response = request("POST", "encrypt", "{\"a\":\"123\"}", "x-tenant-id", "tenant1");
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(response.header("Content-Type"), "application/json");
        Map<String, String> encrypted = ValueFactory.flatMapFromJson(response.body);
        Assert.assertEquals(encrypted.size(), 1);
        Assert.assertNotNull(encrypted.get("a.encrypted"));

        response = request("POST", "register", response.body, "x-tenant-id", "tenant1");
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        Assert.assertEquals(response.header("Content-Type"), "application/json");
        Assert.assertEquals(response.body, "");

        response = request("POST", "register", "{}");
        Assert.assertEquals(response.code, HttpURLConnection.HTTP_BAD_REQUEST);
    }

    @Test(groups = { "unit" })
    public void testOverload() throws Exception {
        final int permits = server.querySemaphore.availablePermits();
        Assert.assertTrue(permits > 0);
        server.querySemaphore.acquire(permits);
        try {
            Response response = request("GET", "query?q=" + Utils.encode("select 1"), null);
            Assert.assertEquals(response.code, BridgeServer.TOO_MANY_REQUESTS);
            Assert.assertEquals(response.body, BridgeServer.OVERLOAD_MSG);
        } finally {
            server.querySemaphore.release(permits);
        }
    }

    @Test(groups = { "unit" })
    public void testAuthAndAuthorization() throws Exception {
        final int port = freePort();
        final String authBaseUrl = "http://127.0.0.1:" + port + CONTEXT;

        Properties props = new Properties();
        Option.CONFIG_PATH.setJdbcxValue(props, "target/test-classes/test-auth-config.properties");
        Option.SERVER_PORT.setJdbcxValue(props, String.valueOf(port));
        Option.SERVER_CONTEXT.setJdbcxValue(props, CONTEXT);
        Option.SERVER_URL.setJdbcxValue(props, authBaseUrl);
        Option.SERVER_AUTH.setJdbcxValue(props, "true");
        JdkHttpServer.OPTION_DATASOURCE_CONFIG.setJdbcxValue(props, "target/test-classes/test-datasource.properties");

        Properties authConfig = new Properties();
        try (InputStream in = new FileInputStream("target/test-classes/test-auth-config.properties")) {
            authConfig.load(in);
        }
        String token = ConfigManager.newInstance(authConfig).generateToken(authBaseUrl, "test", null, 5, null);

        JdkHttpServer authServer = new JdkHttpServer(props);
        authServer.start();
        try {
            String queryPath = "query?q=" + Utils.encode("select 1");
            Assert.assertEquals(requestTo(authBaseUrl, "GET", queryPath, null).code,
                    HttpURLConnection.HTTP_FORBIDDEN);
            Assert.assertEquals(requestTo(authBaseUrl, "GET", queryPath, null, "Authorization", "Bearer invalid").code,
                    HttpURLConnection.HTTP_FORBIDDEN);

            Response response = requestTo(authBaseUrl, "GET", queryPath, null, "Authorization", "Bearer " + token);
            Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
            Assert.assertEquals(response.body, "1\n1");

            response = requestTo(authBaseUrl, "POST", "encrypt", "{\"a\":\"123\"}", "Authorization",
                    "Bearer " + token);
            Assert.assertEquals(response.code, HttpURLConnection.HTTP_BAD_REQUEST);

            response = requestTo(authBaseUrl, "POST", "encrypt", "{\"a\":\"123\"}", "x-tenant-id", "tenant1");
            Assert.assertEquals(response.code, HttpURLConnection.HTTP_FORBIDDEN);

            response = requestTo(authBaseUrl, "POST", "encrypt", "{\"a\":\"123\"}", "Authorization",
                    "Bearer " + token, "x-tenant-id", "tenant1");
            Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
            Map<String, String> encrypted = ValueFactory.flatMapFromJson(response.body);
            Assert.assertNotNull(encrypted.get("a.encrypted"));

            response = requestTo(authBaseUrl, "POST", "register", response.body, "Authorization", "Bearer " + token,
                    "x-tenant-id", "tenant1");
            Assert.assertEquals(response.code, HttpURLConnection.HTTP_OK);
        } finally {
            authServer.stop();
        }
    }

    private static final class Response {
        final int code;
        final Map<String, String> headers;
        final byte[] bodyBytes;
        final String body;

        Response(int code, Map<String, String> headers, byte[] bodyBytes) {
            this.code = code;
            this.headers = headers;
            this.bodyBytes = bodyBytes;
            this.body = new String(bodyBytes, io.github.jdbcx.Constants.DEFAULT_CHARSET);
        }

        String header(String name) {
            return headers.get(name.toLowerCase(java.util.Locale.ROOT));
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private Response request(String method, String path, String body, String... headerPairs) throws IOException {
        return requestTo(baseUrl, method, path, body, headerPairs);
    }

    private Response requestTo(String targetBaseUrl, String method, String path, String body, String... headerPairs)
            throws IOException {
        HttpURLConnection conn = (HttpURLConnection) new URL(targetBaseUrl + path).openConnection();
        conn.setInstanceFollowRedirects(false);
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(10000);
        conn.setRequestMethod(method);
        for (int i = 0; i < headerPairs.length; i += 2) {
            conn.setRequestProperty(headerPairs[i], headerPairs[i + 1]);
        }
        if (body != null) {
            conn.setDoOutput(true);
            try (OutputStream out = conn.getOutputStream()) {
                out.write(body.getBytes(io.github.jdbcx.Constants.DEFAULT_CHARSET));
            }
        }

        final int code = conn.getResponseCode();
        Map<String, String> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (Map.Entry<String, java.util.List<String>> entry : conn.getHeaderFields().entrySet()) {
            if (entry.getKey() != null && entry.getValue() != null && !entry.getValue().isEmpty()) {
                headers.put(entry.getKey(), entry.getValue().get(entry.getValue().size() - 1));
            }
        }
        InputStream input = code >= 400 ? conn.getErrorStream() : conn.getInputStream();
        byte[] bytes;
        if (input != null) {
            try (InputStream in = input) {
                bytes = Stream.readAllBytes(in);
            }
        } else {
            bytes = new byte[0];
        }
        conn.disconnect();
        return new Response(code, headers, bytes);
    }
}
