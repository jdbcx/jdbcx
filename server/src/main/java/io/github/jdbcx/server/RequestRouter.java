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
import java.net.HttpURLConnection;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.function.Predicate;

public final class RequestRouter {
    private static final class Route {
        final String method;
        final Predicate<String> pathMatcher;
        final RequestHandler handler;

        Route(String method, Predicate<String> pathMatcher, RequestHandler handler) {
            this.method = method != null ? method.toUpperCase(Locale.ROOT) : null;
            this.pathMatcher = pathMatcher;
            this.handler = handler;
        }

        boolean matches(ServerRequest request) {
            return (method == null || method.equalsIgnoreCase(request.getMethod()))
                    && pathMatcher.test(request.getPath());
        }
    }

    private final List<Route> methodRoutes = new ArrayList<>();
    private final List<Route> anyMethodRoutes = new ArrayList<>();
    private RequestHandler fallback;

    public RequestRouter addExact(String method, String exactPath, RequestHandler handler) {
        Objects.requireNonNull(exactPath, "exactPath");
        return add(method, path -> path.equals(exactPath), handler);
    }

    public RequestRouter addPrefix(String method, String pathPrefix, RequestHandler handler) {
        Objects.requireNonNull(pathPrefix, "pathPrefix");
        return add(method, path -> path.startsWith(pathPrefix), handler);
    }

    private RequestRouter add(String method, Predicate<String> pathMatcher, RequestHandler handler) {
        Objects.requireNonNull(pathMatcher, "pathMatcher");
        Objects.requireNonNull(handler, "handler");
        Route route = new Route(method, pathMatcher, handler);
        if (route.method != null) {
            methodRoutes.add(route);
        } else {
            anyMethodRoutes.add(route);
        }
        return this;
    }

    public RequestRouter setFallback(RequestHandler fallback) {
        this.fallback = Objects.requireNonNull(fallback, "fallback");
        return this;
    }

    public int handle(ServerRequest request, ServerResponse response) throws IOException {
        for (Route route : methodRoutes) {
            if (route.matches(request)) {
                int code = route.handler.handle(request, response);
                if (code != RequestHandler.NOT_HANDLED) {
                    return code;
                }
            }
        }
        for (Route route : anyMethodRoutes) {
            if (route.matches(request)) {
                int code = route.handler.handle(request, response);
                if (code != RequestHandler.NOT_HANDLED) {
                    return code;
                }
            }
        }
        if (fallback != null) {
            int code = fallback.handle(request, response);
            if (code != RequestHandler.NOT_HANDLED) {
                return code;
            }
        }
        return response.send(HttpURLConnection.HTTP_NOT_FOUND);
    }
}
