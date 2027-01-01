/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.facebook.presto.tvf;

import com.facebook.presto.common.type.TestingTypeManager;
import com.facebook.presto.spi.Node;
import com.facebook.presto.spi.NodeManager;
import com.facebook.presto.spi.tvf.TVFProvider;
import com.facebook.presto.spi.tvf.TVFProviderContext;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.testng.annotations.Test;

import java.util.Set;

import static com.facebook.presto.common.AuthClientConfigs.defaultAuthClientConfigs;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.expectThrows;

// The tests share the static HttpClientHolder, so they must not run in parallel.
@Test(singleThreaded = true)
public class TestNativeTVFProviderFactory
{
    @Test
    public void testWorkerHttpClientIsConfigurableAndClosed()
            throws Exception
    {
        TVFProvider provider = new NativeTVFProviderFactory().createTVFProvider(
                ImmutableMap.of("worker.http-client.request-timeout", "5s"),
                context());

        assertNotNull(HttpClientHolder.getHttpClient());
        ((AutoCloseable) provider).close();

        // The client is released together with the provider.
        assertNull(HttpClientHolder.getHttpClient());
    }

    @Test
    public void testClosingProviderKeepsNewerHttpClient()
            throws Exception
    {
        // Each server creates its own provider and the holder keeps the latest client.
        NativeTVFProviderFactory factory = new NativeTVFProviderFactory();
        TVFProvider first = factory.createTVFProvider(ImmutableMap.of(), context());
        TVFProvider second = factory.createTVFProvider(ImmutableMap.of(), context());
        assertNotNull(HttpClientHolder.getHttpClient());

        ((AutoCloseable) first).close();
        assertNotNull(HttpClientHolder.getHttpClient());

        ((AutoCloseable) second).close();
        assertNull(HttpClientHolder.getHttpClient());
    }

    @Test
    public void testUnknownConfigurationIsRejected()
    {
        // A misspelled property must not be ignored.
        RuntimeException exception = expectThrows(
                RuntimeException.class,
                () -> new NativeTVFProviderFactory().createTVFProvider(
                        ImmutableMap.of("worker.http-client.not-a-property", "1"),
                        context()));
    }

    private static TVFProviderContext context()
    {
        NodeManager nodeManager = new NodeManager()
        {
            @Override
            public Set<Node> getAllNodes()
            {
                return ImmutableSet.of();
            }

            @Override
            public Set<Node> getWorkerNodes()
            {
                return ImmutableSet.of();
            }

            @Override
            public Node getCurrentNode()
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public Node getSidecarNode()
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public String getEnvironment()
            {
                return "test";
            }
        };
        return new TVFProviderContext(nodeManager, new TestingTypeManager(), defaultAuthClientConfigs("test-node"));
    }
}
