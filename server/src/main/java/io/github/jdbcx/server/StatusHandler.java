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

import com.github.benmanes.caffeine.cache.Cache;

import io.github.jdbcx.Checker;
import io.github.jdbcx.Format;
import io.github.jdbcx.Logger;
import io.github.jdbcx.LoggerFactory;
import io.github.jdbcx.Stream;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

final class StatusHandler {
    private static final Logger log = LoggerFactory.getLogger(StatusHandler.class);

    private final PrometheusMeterRegistry promRegistry;
    private final Cache<String, String> errors;

    StatusHandler(PrometheusMeterRegistry promRegistry, Cache<String, String> errors) {
        this.promRegistry = promRegistry;
        this.errors = errors;
    }

    int handleMetrics(ServerRequest request, ServerResponse response) throws IOException {
        log.debug("Sending server metrics to %s", request.getClientAddress());
        try (OutputStream out = response.stream(HttpURLConnection.HTTP_OK, BridgeServer.HEADER_CONTENT_TYPE,
                Format.TXT.mimeType())) {
            promRegistry.scrape(out);
        }
        return HttpURLConnection.HTTP_OK;
    }

    int handleLlmsTxt(ServerRequest request, ServerResponse response) throws IOException {
        log.debug("Sending llms.txt to %s", request.getClientAddress());
        try (InputStream in = BridgeServer.class.getResourceAsStream("/llms.txt")) {
            if (in == null) {
                return HttpURLConnection.HTTP_NOT_FOUND;
            }
            try (OutputStream out = response.stream(HttpURLConnection.HTTP_OK, BridgeServer.HEADER_CONTENT_TYPE,
                    Format.MARKDOWN.mimeType())) {
                Stream.pipe(in, out);
            }
        }
        return HttpURLConnection.HTTP_OK;
    }

    int handleError(ServerRequest request, ServerResponse response) throws IOException {
        log.debug("Sending query error to %s", request.getClientAddress());
        final int responseCode;
        String errorMsg = errors.getIfPresent(request.getPath().substring(BridgeServer.PATH_ERROR.length()));
        if (Checker.isNullOrEmpty(errorMsg)) {
            responseCode = HttpURLConnection.HTTP_NOT_FOUND;
            response.send(responseCode, null, BridgeServer.HEADER_CONTENT_TYPE, Format.TXT.mimeType());
        } else {
            responseCode = HttpURLConnection.HTTP_OK;
            response.send(responseCode, errorMsg, BridgeServer.HEADER_CONTENT_TYPE, Format.TXT.mimeType());
        }
        return responseCode;
    }
}
