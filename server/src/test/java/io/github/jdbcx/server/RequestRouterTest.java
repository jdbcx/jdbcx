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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import org.testng.Assert;
import org.testng.annotations.Test;

public class RequestRouterTest {
    @Test(groups = { "unit" })
    public void testExactPrefixAndFallbackRoutes() throws IOException {
        RequestRouter router = new RequestRouter()
                .addExact(null, "config", (request, response) -> response.send(200, "exact"))
                .addPrefix(null, "config", (request, response) -> response.send(200, "prefix:" + request.getPath()))
                .setFallback((request, response) -> response.send(200, "fallback:" + request.getPath()));

        FakeResponse response = new FakeResponse();
        Assert.assertEquals(router.handle(newRequest("GET", "config"), response), 200);
        Assert.assertEquals(response.body, "exact");

        response = new FakeResponse();
        router.handle(newRequest("GET", "config/db"), response);
        Assert.assertEquals(response.body, "prefix:config/db");

        response = new FakeResponse();
        router.handle(newRequest("GET", "unknown"), response);
        Assert.assertEquals(response.body, "fallback:unknown");
    }

    @Test(groups = { "unit" })
    public void testMethodSpecificRouteTakesPrecedence() throws IOException {
        RequestRouter router = new RequestRouter()
                .addPrefix(null, "config", (request, response) -> response.send(200, "any"))
                .addExact("post", "config/db", (request, response) -> response.send(200, "post"));

        FakeResponse response = new FakeResponse();
        router.handle(newRequest("POST", "config/db"), response);
        Assert.assertEquals(response.body, "post");

        response = new FakeResponse();
        router.handle(newRequest("GET", "config/db"), response);
        Assert.assertEquals(response.body, "any");
    }

    @Test(groups = { "unit" })
    public void testNotHandledFallsThrough() throws IOException {
        RequestRouter router = new RequestRouter()
                .addPrefix(null, "config", (request, response) -> RequestHandler.NOT_HANDLED)
                .setFallback((request, response) -> response.send(200, "fallback"));

        FakeResponse response = new FakeResponse();
        Assert.assertEquals(router.handle(newRequest("GET", "config/a/b/c/d"), response), 200);
        Assert.assertEquals(response.body, "fallback");
    }

    @Test(groups = { "unit" })
    public void testUnmatchedRouteWithoutFallback() throws IOException {
        RequestRouter router = new RequestRouter();
        FakeResponse response = new FakeResponse();
        Assert.assertEquals(router.handle(newRequest("GET", "missing"), response), 404);
        Assert.assertEquals(response.code, 404);
        Assert.assertEquals(response.body, "");
    }

    @Test(groups = { "unit" })
    public void testNullArguments() {
        RequestRouter router = new RequestRouter();
        RequestHandler handler = (request, response) -> 200;
        Assert.assertEquals(
                Assert.expectThrows(IllegalArgumentException.class, () -> router.addExact("GET", null, handler))
                        .getMessage(),
                "Non-null exactPath is required");
        Assert.assertEquals(
                Assert.expectThrows(IllegalArgumentException.class, () -> router.addPrefix("GET", null, handler))
                        .getMessage(),
                "Non-null pathPrefix is required");
        Assert.assertEquals(
                Assert.expectThrows(IllegalArgumentException.class, () -> router.addExact("GET", "x", null))
                        .getMessage(),
                "Non-null handler is required");
        Assert.assertEquals(
                Assert.expectThrows(IllegalArgumentException.class, () -> router.setFallback(null)).getMessage(),
                "Non-null fallback is required");
    }

    private static ServerRequest newRequest(String method, String path) {
        return new ServerRequest(method, path, "", Collections.<String, String>emptyMap(), null, null, null);
    }

    private static final class FakeResponse implements ServerResponse {
        int code;
        final Map<String, String> headers = new LinkedHashMap<>();
        String body = "";

        @Override
        public void setHeader(String name, String value) {
            headers.put(name, value);
        }

        @Override
        public int send(int statusCode) {
            code = statusCode;
            body = "";
            return code;
        }

        @Override
        public int send(int statusCode, String message) {
            code = statusCode;
            body = message != null ? message : "";
            return code;
        }

        @Override
        public OutputStream stream(int statusCode) {
            code = statusCode;
            return new ByteArrayOutputStream();
        }
    }
}
