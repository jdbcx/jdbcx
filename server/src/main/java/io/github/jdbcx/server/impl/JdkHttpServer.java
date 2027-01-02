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
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Properties;
import java.util.concurrent.ExecutorService;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import com.zaxxer.hikari.HikariDataSource;

import io.github.jdbcx.Checker;
import io.github.jdbcx.ConfigManager;
import io.github.jdbcx.Constants;
import io.github.jdbcx.Logger;
import io.github.jdbcx.LoggerFactory;
import io.github.jdbcx.Option;
import io.github.jdbcx.QueryContext;
import io.github.jdbcx.Threads;
import io.github.jdbcx.Utils;
import io.github.jdbcx.Version;
import io.github.jdbcx.executor.WebExecutor;
import io.github.jdbcx.server.BridgeServer;
import io.github.jdbcx.server.ServerRequest;

public final class JdkHttpServer extends BridgeServer implements HttpHandler {
    private static final Logger log = LoggerFactory.getLogger(JdkHttpServer.class);

    private final HttpServer server;

    final HikariDataSource getDatasource() {
        return datasource;
    }

    final ExecutorService getPool() {
        return fastPool;
    }

    public JdkHttpServer() {
        this(ConfigManager.loadConfig(Option.CONFIG_PATH.getJdbcxValue(System.getProperties()), null,
                System.getProperties()));
    }

    public JdkHttpServer(Properties props) {
        super(props);

        try {
            server = HttpServer.create(new InetSocketAddress(Checker.isNullOrEmpty(host) ? "0.0.0.0" : host, port),
                    backlog);
        } catch (NumberFormatException | IOException e) {
            throw new IllegalArgumentException(Utils.format("Failed to initialize server(%s)", baseUrl), e);
        }
        server.createContext(context, this);

        final String desc;
        if (threads <= 0) {
            desc = "unlimited";
            server.setExecutor(Threads.newCachedPool(THREAD_PREFIX, Duration.ofSeconds(60L).toMillis()));
        } else {
            desc = String.valueOf(threads);
            server.setExecutor(fastPool);
        }
        log.info("HttpServer instantiated - backlog (%d), threads (%s)", backlog, desc);
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        final String method;
        final URI requestUri;
        final Map<String, String> headers;

        try (QueryContext currentContext = QueryContext.getCurrentContext()) {
            method = exchange.getRequestMethod();
            requestUri = exchange.getRequestURI();
            headers = new HashMap<>();
            String encodedToken = null;
            for (Entry<String, List<String>> entry : exchange.getRequestHeaders().entrySet()) {
                List<String> value = entry.getValue();
                String key = entry.getKey().toLowerCase(Locale.ROOT);
                if (HEADER_AUTHORIZATION.equals(key)) {
                    if (auth) {
                        encodedToken = value.get(value.size() - 1);
                        if (!Checker.isNullOrEmpty(encodedToken)
                                && encodedToken.startsWith(WebExecutor.AUTH_SCHEME_BEARER)) {
                            encodedToken = encodedToken.substring(WebExecutor.AUTH_SCHEME_BEARER.length());
                        }
                    }
                } else {
                    headers.put(key, value.get(value.size() - 1));
                }
            }

            final InetSocketAddress clientAddress = exchange.getRemoteAddress();

            log.debug("Handling request[%s, from=%s, url=%s, headers=%s]", method, clientAddress, requestUri, headers);

            dispatch(new ServerRequest(method, requestUri.getPath(), requestUri.getRawQuery(), headers, clientAddress,
                    encodedToken, exchange.getRequestBody()), new JdkHttpResponse(exchange));
        } catch (Throwable e) { // NOSONAR
            log.error("Failed to handle request", e);
            try {
                exchange.sendResponseHeaders(500, -1L);
            } catch (IOException ex) {
                // ignore
            }
        } finally {
            try {
                exchange.close();
            } catch (Throwable e) { // NOSONAR
                // ignore
            }
        }
    }

    @Override
    public void start() {
        server.start();
        log.info("%s bridge server %s started at %s", Constants.PRODUCT_NAME, Version.current().toCompactString(),
                baseUrl);
    }

    @Override
    public void stop() {
        log.info("Shutting down server...");
        server.stop(0);
        if (fastPool != null) {
            fastPool.shutdown();
        }
        log.info("Server is shutdown");

        super.stop();
    }
}
