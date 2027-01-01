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
package io.github.jdbcx.security;

import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.Optional;
import java.util.Properties;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;

import org.testng.Assert;
import org.testng.annotations.Test;

import io.github.jdbcx.Option;

public class SslContextProviderTest {
    @Test(groups = { "unit" })
    public void testGetAlgorithm() {
        Assert.assertEquals(SslContextProvider.getAlgorithm("", "RSA"), "RSA");
        Assert.assertEquals(SslContextProvider.getAlgorithm("---BEGIN EC PRIVATE KEY---", "RSA"), "EC");
        Assert.assertEquals(SslContextProvider.getAlgorithm("no marker", "RSA"), "RSA");
        Assert.assertEquals(SslContextProvider.getAlgorithm("---BEGIN PRIVATE KEY", "RSA"), "RSA");
    }

    @Test(groups = { "unit" })
    public void testGetPrivateKey() throws Exception {
        PrivateKey key = SslContextProvider.getPrivateKey("ssl/client-key.pem", null);
        Assert.assertEquals(key.getAlgorithm(), "RSA");
        Assert.assertThrows(Exception.class,
                () -> SslContextProvider.getPrivateKey("ssl/client-key.pem", "EC"));
        Assert.assertThrows(Exception.class,
                () -> SslContextProvider.getPrivateKey("ssl/missing.pem", null));
    }

    @Test(groups = { "unit" })
    public void testGetProvider() {
        SslContextProvider provider = SslContextProvider.getProvider();
        Assert.assertNotNull(provider);
        Assert.assertSame(provider, SslContextProvider.getProvider());
    }

    @Test(groups = { "unit" })
    public void testGetSslContext() throws Exception {
        SslContextProvider provider = SslContextProvider.getProvider();
        Assert.assertFalse(provider.getSslContext(String.class, new Properties()).isPresent());

        Properties props = new Properties();
        Option.SSL_MODE.setValue(props, "none");
        Optional<SSLContext> none = provider.getSslContext(SSLContext.class, props);
        Assert.assertTrue(none.isPresent());
        Assert.assertNotNull(none.get().getSocketFactory());

        props = new Properties();
        Option.SSL_MODE.setValue(props, "strict");
        Option.SSL_ROOT_CERT.setValue(props, "ssl/client-cert.pem");
        Optional<SSLContext> strict = provider.getSslContext(SSLContext.class, props);
        Assert.assertTrue(strict.isPresent());
        Assert.assertNotNull(strict.get().getSocketFactory());

        props = new Properties();
        Option.SSL_MODE.setValue(props, "strict");
        Option.SSL_CERT.setValue(props, "ssl/client-cert.pem");
        Option.SSL_KEY.setValue(props, "ssl/client-key.pem");
        Option.SSL_ROOT_CERT.setValue(props, "ssl/client-cert.pem");
        Optional<SSLContext> mutual = provider.getSslContext(SSLContext.class, props);
        Assert.assertTrue(mutual.isPresent());
        Assert.assertNotNull(mutual.get().getSocketFactory());

        final Properties missingProps = new Properties();
        Option.SSL_MODE.setValue(missingProps, "strict");
        Option.SSL_CERT.setValue(missingProps, "ssl/client-cert.pem");
        Option.SSL_ROOT_CERT.setValue(missingProps, "ssl/missing.pem");
        Assert.assertThrows(SSLException.class, () -> provider.getSslContext(SSLContext.class, missingProps));
    }

    @Test(groups = { "unit" })
    public void testNonValidatingTrustManager() throws Exception {
        SslContextProvider.NonValidatingTrustManager tm = new SslContextProvider.NonValidatingTrustManager();
        Assert.assertEquals(tm.getAcceptedIssuers().length, 0);
        tm.checkClientTrusted(new X509Certificate[0], "RSA");
        tm.checkServerTrusted(new X509Certificate[0], "RSA");
    }
}
