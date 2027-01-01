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
package io.github.jdbcx.server.impl;

import java.io.IOException;
import java.io.OutputStream;

import com.sun.net.httpserver.HttpExchange;

import io.github.jdbcx.Checker;
import io.github.jdbcx.Constants;
import io.github.jdbcx.server.ServerResponse;

final class JdkHttpResponse implements ServerResponse {
    private final HttpExchange exchange;

    JdkHttpResponse(HttpExchange exchange) {
        this.exchange = exchange;
    }

    @Override
    public void setHeader(String name, String value) {
        exchange.getResponseHeaders().set(name, value);
    }

    @Override
    public int send(int statusCode) throws IOException {
        exchange.sendResponseHeaders(statusCode, -1L);
        return statusCode;
    }

    @Override
    public int send(int statusCode, String message) throws IOException {
        if (Checker.isNullOrEmpty(message)) {
            return send(statusCode);
        }
        byte[] bytes = message.getBytes(Constants.DEFAULT_CHARSET);
        exchange.sendResponseHeaders(statusCode, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
        return statusCode;
    }

    @Override
    public OutputStream stream(int statusCode) throws IOException {
        exchange.sendResponseHeaders(statusCode, 0L);
        return exchange.getResponseBody();
    }
}
