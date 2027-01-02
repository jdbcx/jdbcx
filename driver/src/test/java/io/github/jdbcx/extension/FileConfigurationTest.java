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
package io.github.jdbcx.extension;

import java.util.Properties;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Compression;
import io.github.jdbcx.Format;
import io.github.jdbcx.Option;

public class FileConfigurationTest {
    @Test(groups = { "unit" })
    public void testOfOutputFile() {
        Properties props = new Properties();
        Option.OUTPUT_FILE.setValue(props, "out.csv");
        FileConfiguration c = FileConfiguration.ofOutputFile(props);
        Assert.assertEquals(c.name, "out.csv");
        Assert.assertTrue(c.skipFileExistenceCheck);
        Assert.assertEquals(c.format, Format.CSV);
        Assert.assertNull(c.compressionAlg);
        Assert.assertEquals(c.compressionLevel, -1);
        Assert.assertEquals(c.compressionBuffer, 0);

        props = new Properties();
        Option.OUTPUT_FILE.setValue(props, "out.csv");
        Option.OUTPUT_FILE_OVERWRITABLE.setValue(props, "false");
        Assert.assertFalse(FileConfiguration.ofOutputFile(props).skipFileExistenceCheck);

        props = new Properties();
        Option.OUTPUT_FILE.setValue(props, "out.json.gz");
        Option.OUTPUT_FILE_OVERWRITABLE.setValue(props, "true");
        Option.OUTPUT_FILE_COMPRESS_LEVEL.setValue(props, "5");
        Option.OUTPUT_FILE_COMPRESS_BUFFER.setValue(props, "1024");
        c = FileConfiguration.ofOutputFile(props);
        Assert.assertTrue(c.skipFileExistenceCheck);
        Assert.assertEquals(c.format, Format.JSON);
        Assert.assertEquals(c.compressionAlg, Compression.GZIP);
        Assert.assertEquals(c.compressionLevel, 5);
        Assert.assertEquals(c.compressionBuffer, 1024);

        props = new Properties();
        Option.OUTPUT_FILE.setValue(props, "out");
        Option.OUTPUT_FILE_FORMAT.setValue(props, "tsv");
        Option.OUTPUT_FILE_COMPRESS_ALGORITHM.setValue(props, "lz4");
        c = FileConfiguration.ofOutputFile(props);
        Assert.assertEquals(c.format, Format.TSV);
        Assert.assertEquals(c.compressionAlg, Compression.LZ4);

        props = new Properties();
        Option.OUTPUT_FILE.setValue(props, "out.parquet.zst");
        c = FileConfiguration.ofOutputFile(props);
        Assert.assertEquals(c.format, Format.PARQUET);
        Assert.assertEquals(c.compressionAlg, Compression.ZSTD);

        Properties overrides = new Properties();
        Option.OUTPUT_FILE_OVERWRITABLE.setValue(overrides, "true");
        FileConfiguration merged = FileConfiguration.ofOutputFile(overrides, c);
        Assert.assertEquals(merged.name, c.name);
        Assert.assertTrue(merged.skipFileExistenceCheck);
        Assert.assertEquals(merged.format, c.format);
        Assert.assertEquals(merged.compressionAlg, c.compressionAlg);
        Assert.assertEquals(merged.compressionLevel, c.compressionLevel);
        Assert.assertEquals(merged.compressionBuffer, c.compressionBuffer);

        overrides = new Properties();
        Option.OUTPUT_FILE.setValue(overrides, "new.txt.bz2");
        Option.OUTPUT_FILE_FORMAT.setValue(overrides, "csv");
        Option.OUTPUT_FILE_COMPRESS_ALGORITHM.setValue(overrides, "gzip");
        Option.OUTPUT_FILE_COMPRESS_LEVEL.setValue(overrides, "2");
        Option.OUTPUT_FILE_COMPRESS_BUFFER.setValue(overrides, "128");
        merged = FileConfiguration.ofOutputFile(overrides, c);
        Assert.assertEquals(merged.name, "new.txt.bz2");
        Assert.assertEquals(merged.format, Format.CSV);
        Assert.assertEquals(merged.compressionAlg, Compression.GZIP);
        Assert.assertEquals(merged.compressionLevel, 2);
        Assert.assertEquals(merged.compressionBuffer, 128);
    }

    @Test(groups = { "unit" })
    public void testConstructorFromName() {
        Properties props = new Properties();
        FileConfiguration c = new FileConfiguration("file.json.gz", false, props);
        Assert.assertNull(c.format);
        Assert.assertEquals(c.compressionAlg, Compression.GZIP);
        Assert.assertEquals(c.compressionLevel, -1);
        Assert.assertEquals(c.compressionBuffer, 0);

        c = new FileConfiguration("file.csv", false, new Properties());
        Assert.assertEquals(c.format, Format.CSV);
        Assert.assertNull(c.compressionAlg);

        props = new Properties();
        Option.OUTPUT_FILE_FORMAT.setValue(props, "csv");
        Option.OUTPUT_FILE_COMPRESS_ALGORITHM.setValue(props, "none");
        Option.OUTPUT_FILE_COMPRESS_LEVEL.setValue(props, "1");
        Option.OUTPUT_FILE_COMPRESS_BUFFER.setValue(props, "2");
        c = new FileConfiguration("file.json.gz", true, props);
        Assert.assertEquals(c.format, Format.CSV);
        Assert.assertEquals(c.compressionAlg, Compression.NONE);
        Assert.assertEquals(c.compressionLevel, 1);
        Assert.assertEquals(c.compressionBuffer, 2);
    }
}
