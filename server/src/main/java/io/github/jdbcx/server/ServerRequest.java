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

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

import io.github.jdbcx.Constants;

public final class ServerRequest {
    private final String method;
    private final String path;
    private final String rawQuery;
    private final Map<String, String> headers;
    private final InetSocketAddress clientAddress;
    private final String accessToken;
    private final InputStream body;

    public ServerRequest(String method, String path, String rawQuery, Map<String, String> headers,
            InetSocketAddress clientAddress, String accessToken, InputStream body) {
        this.method = method != null ? method : Constants.EMPTY_STRING;
        this.path = path != null ? path : Constants.EMPTY_STRING;
        this.rawQuery = rawQuery != null ? rawQuery : Constants.EMPTY_STRING;
        Map<String, String> map = new LinkedHashMap<>();
        if (headers != null) {
            for (Map.Entry<String, String> entry : headers.entrySet()) {
                if (entry.getKey() != null) {
                    map.put(entry.getKey().toLowerCase(Locale.ROOT), entry.getValue());
                }
            }
        }
        this.headers = Collections.unmodifiableMap(map);
        this.clientAddress = clientAddress;
        this.accessToken = accessToken;
        this.body = body != null ? body : new ByteArrayInputStream(new byte[0]);
    }

    private ServerRequest(ServerRequest other, String path) {
        this.method = other.method;
        this.path = path;
        this.rawQuery = other.rawQuery;
        this.headers = other.headers;
        this.clientAddress = other.clientAddress;
        this.accessToken = other.accessToken;
        this.body = other.body;
    }

    public ServerRequest withPath(String path) {
        return new ServerRequest(this, path != null ? path : Constants.EMPTY_STRING);
    }

    public String getMethod() {
        return method;
    }

    public String getPath() {
        return path;
    }

    public String getRawQuery() {
        return rawQuery;
    }

    public Map<String, String> getHeaders() {
        return headers;
    }

    public String getHeader(String name) {
        return name != null ? headers.get(name.toLowerCase(Locale.ROOT)) : null;
    }

    public InetSocketAddress getClientAddress() {
        return clientAddress;
    }

    public String getAccessToken() {
        return accessToken;
    }

    public InputStream getBody() {
        return body;
    }
}
