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
package io.github.jdbcx;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Reader;
import java.io.StringReader;
import java.io.Writer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletionException;

import org.testng.Assert;
import org.testng.annotations.Test;

public class StreamTest {
    @Test(groups = "unit")
    public void testPipeBinary() throws IOException {
        String str = "test\1\2\3";
        Charset charset = StandardCharsets.US_ASCII;
        try (ByteArrayInputStream in = new ByteArrayInputStream(str.getBytes(charset));
                ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            Assert.assertEquals(Stream.pipe(in, out), 7L);
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }

        try (ByteArrayInputStream in = new ByteArrayInputStream(str.getBytes(charset));
                ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[1];
            Assert.assertEquals(Stream.pipe(in, out, buffer, true), 7L);
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }

        try (ByteArrayInputStream in = new ByteArrayInputStream(str.getBytes(charset));
                ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[2];
            Assert.assertEquals(Stream.pipe(in, out, buffer, false), 7L);
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }
    }

    @Test(groups = "unit")
    public void testPipeText() throws IOException {
        String str = "test\t123\r456\n!";
        Charset charset = StandardCharsets.UTF_8;
        try (Reader reader = new InputStreamReader(new ByteArrayInputStream(str.getBytes(charset)), charset);
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                Writer writer = new OutputStreamWriter(out, charset)) {
            Assert.assertEquals(Stream.pipe(reader, writer), str.toCharArray().length);
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }

        try (Reader reader = new InputStreamReader(new ByteArrayInputStream(str.getBytes(charset)), charset);
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                Writer writer = new OutputStreamWriter(out, charset)) {
            char[] buffer = new char[1];
            Assert.assertEquals(Stream.pipe(reader, writer, buffer, true), str.toCharArray().length);
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }

        try (Reader reader = new InputStreamReader(new ByteArrayInputStream(str.getBytes(charset)), charset);
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                Writer writer = new OutputStreamWriter(out, charset)) {
            char[] buffer = new char[2];
            Assert.assertEquals(Stream.pipe(reader, writer, buffer, false), str.toCharArray().length);
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }
    }

    @Test(groups = "unit")
    public void testReadAllBytes() throws IOException {
        byte[] bytes = new byte[0];
        Assert.assertEquals(Stream.readAllBytes(null), bytes);
        try (InputStream in = new ByteArrayInputStream(bytes = new byte[] { 3, 2, 1, -1, -2, -3 })) {
            Assert.assertEquals(Stream.readAllBytes(in), bytes);
        }
    }

    @Test(groups = "unit")
    public void testReadAllAsBase64() throws IOException {
        Assert.assertEquals(Stream.readAllAsBase64(null), "");
        try (InputStream in = new ByteArrayInputStream(new byte[] { 3, 2, 1, -1, -2, -3 })) {
            Assert.assertEquals(Stream.readAllAsBase64(in), "AwIB//79");
        }
    }

    @Test(groups = "unit")
    public void testPipeAsyncAndText() throws IOException {
        Charset charset = StandardCharsets.UTF_8;
        String str = "async text";
        try (InputStream in = new ByteArrayInputStream(str.getBytes(charset));
                ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            Assert.assertEquals(Stream.pipeAsync(in, out), str.length());
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }
        try (InputStream in = new ByteArrayInputStream(str.getBytes(charset));
                ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            Assert.assertEquals(Stream.pipeAsync(in, out, true), str.length());
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }
        try (InputStream in = new ByteArrayInputStream(str.getBytes(charset));
                ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            Assert.assertEquals(Stream.pipeAsync(in, out, new byte[2], false), str.length());
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }
        try (Reader reader = new StringReader(str);
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                Writer writer = new OutputStreamWriter(out, charset)) {
            Assert.assertEquals(Stream.pipeAsync(reader, writer), str.length());
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }
        try (Reader reader = new StringReader(str);
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                Writer writer = new OutputStreamWriter(out, charset)) {
            Assert.assertEquals(Stream.pipeAsync(reader, writer, true), str.length());
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }
        try (Reader reader = new StringReader(str);
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                Writer writer = new OutputStreamWriter(out, charset)) {
            Assert.assertEquals(Stream.pipeAsync(reader, writer, new char[2], false), str.length());
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }
        Assert.assertEquals(Stream.pipe(null, new OutputStreamWriter(new ByteArrayOutputStream())), 0L);
        Assert.assertEquals(Stream.pipeAsync((InputStream) null, new ByteArrayOutputStream(), new byte[0], false), 0L);
        Assert.assertThrows(CompletionException.class, () -> Stream.pipeAsync(new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("fail");
            }
        }, new ByteArrayOutputStream(), null, false));
    }

    @Test(groups = "unit")
    public void testReadAllAsStringAndWriteAll() throws IOException {
        Assert.assertEquals(Stream.readAllAsString((InputStream) null), "");
        Assert.assertEquals(Stream.readAllAsString((Reader) null), "");
        Charset charset = StandardCharsets.UTF_8;
        String str = "hello 世界";
        try (InputStream in = new ByteArrayInputStream(str.getBytes(charset))) {
            Assert.assertEquals(Stream.readAllAsString(in), str);
        }
        try (InputStream in = new ByteArrayInputStream(str.getBytes(charset))) {
            Assert.assertEquals(Stream.readAllAsString(in, charset), str);
        }

        try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            Stream.writeAll(out, new ByteArrayInputStream(str.getBytes(charset)));
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }
        try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            Stream.writeAll(out, new StringReader(str));
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }
        try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            Stream.writeAll(out, str);
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }
        try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            Stream.writeAll(out, null);
            Assert.assertEquals(out.size(), 0);
        }
        File file = new File("target/stream-test.tmp");
        file.getParentFile().mkdirs();
        try (FileOutputStream out = new FileOutputStream(file)) {
            out.write(str.getBytes(charset));
        }
        try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            Stream.writeAll(out, file);
            Assert.assertEquals(new String(out.toByteArray(), charset), str);
        }
        Assert.assertTrue(file.delete());
    }
}
