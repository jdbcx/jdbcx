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
import java.io.OutputStream;

public interface ServerResponse {
    void setHeader(String name, String value);

    default void setHeaders(String... headers) throws IOException {
        final int len = headers != null ? headers.length : 0;
        if (len % 2 != 0) {
            throw new IllegalArgumentException("Even number of headers required but we got " + len);
        }
        for (int i = 0; i < len; i += 2) {
            setHeader(headers[i], headers[i + 1]);
        }
    }

    int send(int statusCode) throws IOException;

    int send(int statusCode, String message) throws IOException;

    default int send(int statusCode, String message, String... headers) throws IOException {
        setHeaders(headers);
        return send(statusCode, message);
    }

    OutputStream stream(int statusCode) throws IOException;

    default OutputStream stream(int statusCode, String... headers) throws IOException {
        setHeaders(headers);
        return stream(statusCode);
    }
}
