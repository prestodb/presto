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

import com.facebook.airlift.http.client.HttpStatus;
import com.facebook.airlift.http.client.testing.TestingHttpClient;
import com.facebook.airlift.http.client.testing.TestingResponse;
import com.facebook.presto.common.type.TestingTypeManager;
import com.facebook.presto.spi.HostAddress;
import com.facebook.presto.spi.Node;
import com.facebook.presto.spi.NodeManager;
import com.facebook.presto.spi.NodePoolType;
import com.facebook.presto.spi.PrestoException;
import com.facebook.presto.spi.function.table.ConnectorTableFunction;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.net.MediaType;
import org.testng.annotations.Test;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static com.facebook.presto.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static com.facebook.presto.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static com.facebook.presto.spi.StandardErrorCode.NO_CPP_SIDECARS;
import static com.facebook.presto.spi.StandardErrorCode.NO_NODES_AVAILABLE;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class TestNativeTVFProvider
{
    private static final String WORKER_RESPONSE = "{\"foo\":{" +
            "\"functionName\":\"system.builtin.foo\"," +
            "\"arguments\":[{\"@type\":\"scalar\",\"name\":\"x\",\"type\":\"bigint\",\"required\":true}]," +
            "\"returnTypeSpecification\":{\"@type\":\"generic_table\",\"returnType\":\"GENERIC\"}}}";

    @Test
    public void testLoadsTableFunctionsFromWorker()
    {
        List<URI> requestedUris = new ArrayList<>();
        NativeTVFProvider provider = provider(
                new TestingNodeManager(ImmutableList.of(worker())),
                request -> {
                    requestedUris.add(request.getUri());
                    return TestingResponse.mockResponse(HttpStatus.OK, MediaType.JSON_UTF_8, WORKER_RESPONSE);
                });

        List<ConnectorTableFunction> functions = provider.getTableFunctions();

        assertEquals(functions.size(), 1);
        assertEquals(functions.get(0).getSchema(), "builtin");
        assertEquals(functions.get(0).getName(), "foo");
        assertEquals(requestedUris, ImmutableList.of(URI.create("http://worker:8080/v1/functions/tvf")));
    }

    @Test
    public void testWorkerWithoutEndpoint()
    {
        // An older worker during a rolling upgrade does not have the endpoint.
        NativeTVFProvider provider = provider(
                new TestingNodeManager(ImmutableList.of(worker())),
                request -> TestingResponse.mockResponse(HttpStatus.NOT_FOUND, MediaType.PLAIN_TEXT_UTF_8, "not found"));

        PrestoException exception = expectThrows(PrestoException.class, provider::getTableFunctions);
        assertEquals(exception.getMessage(), "Failed to get table functions from endpoint.");
        // A missing endpoint is not an error of the user.
        assertEquals(exception.getErrorCode(), GENERIC_INTERNAL_ERROR.toErrorCode());
    }

    @Test
    public void testNoWorkerRegistered()
    {
        TestingNodeManager nodeManager = new TestingNodeManager(ImmutableList.of());
        NativeTVFProvider provider = provider(
                nodeManager,
                request -> {
                    throw new AssertionError("no request expected without a worker");
                });

        PrestoException exception = expectThrows(PrestoException.class, provider::getTableFunctions);
        assertEquals(exception.getMessage(), "Failed to get table functions from endpoint.");
        assertTrue(exception.getCause().getMessage().contains("Failed to get worker node"));
        assertEquals(((PrestoException) exception.getCause()).getErrorCode(), NO_NODES_AVAILABLE.toErrorCode());
        // Every attempt looked for a worker before giving up.
        assertEquals(nodeManager.getWorkerNodesCalls(), 3);
    }

    @Test
    public void testWorkerRegistersAfterStart()
    {
        // The coordinator loads the functions at startup, possibly before any worker registered.
        TestingNodeManager nodeManager = new TestingNodeManager(ImmutableList.of(worker()), 2);
        NativeTVFProvider provider = provider(
                nodeManager,
                request -> TestingResponse.mockResponse(HttpStatus.OK, MediaType.JSON_UTF_8, WORKER_RESPONSE));

        assertEquals(provider.getTableFunctions().size(), 1);
        assertEquals(nodeManager.getWorkerNodesCalls(), 3);
    }

    @Test
    public void testFunctionsAreFetchedFromSidecar()
    {
        List<URI> requestedUris = new ArrayList<>();
        TestingNodeManager nodeManager = new TestingNodeManager(
                ImmutableList.of(worker("worker1", "http://worker1:8080")),
                0,
                Optional.of(worker("sidecar", "http://sidecar:8080")));
        NativeTVFProvider provider = provider(nodeManager, request -> {
            requestedUris.add(request.getUri());
            return TestingResponse.mockResponse(HttpStatus.OK, MediaType.JSON_UTF_8, WORKER_RESPONSE);
        });

        provider.getTableFunctions();

        assertEquals(requestedUris, ImmutableList.of(URI.create("http://sidecar:8080/v1/functions/tvf")));
    }

    @Test
    public void testFunctionsAreFetchedFromSameWorkerWithoutSidecar()
    {
        // Without a sidecar the answer does not depend on which worker is picked.
        List<URI> requestedUris = new ArrayList<>();
        TestingNodeManager nodeManager = new TestingNodeManager(
                ImmutableList.of(worker("b", "http://workerB:8080"), worker("c", "http://workerC:8080"), worker("a", "http://workerA:8080")),
                0,
                Optional.empty());
        NativeTVFProvider provider = provider(nodeManager, request -> {
            requestedUris.add(request.getUri());
            return TestingResponse.mockResponse(HttpStatus.OK, MediaType.JSON_UTF_8, WORKER_RESPONSE);
        });

        for (int i = 0; i < 10; i++) {
            provider.getTableFunctions();
        }

        assertEquals(requestedUris.size(), 10);
        assertEquals(ImmutableSet.copyOf(requestedUris), ImmutableSet.of(URI.create("http://workerA:8080/v1/functions/tvf")));
    }

    @Test
    public void testFunctionsAreNotCached()
    {
        AtomicInteger requests = new AtomicInteger();
        NativeTVFProvider provider = provider(
                new TestingNodeManager(ImmutableList.of(worker())),
                request -> {
                    requests.incrementAndGet();
                    return TestingResponse.mockResponse(HttpStatus.OK, MediaType.JSON_UTF_8, WORKER_RESPONSE);
                });

        provider.getTableFunctions();
        provider.getTableFunctions();

        assertEquals(requests.get(), 2);
    }

    @Test
    public void testWorkerFailureErrorCodes()
    {
        // The worker rejects an invalid request, such as invalid arguments of a table function, with 400.
        PrestoException userError = NativeTVFProvider.workerFailure(INVALID_ARGUMENTS, 400, "Error Source: USER\nReason: Step must be positive");
        assertEquals(userError.getErrorCode(), INVALID_ARGUMENTS.toErrorCode());
        assertEquals(userError.getMessage(), "Step must be positive");

        // Anything else is not caused by the user: a crashed worker, or a worker without the endpoint.
        for (int status : new int[] {500, 503, 404}) {
            PrestoException error = NativeTVFProvider.workerFailure(INVALID_ARGUMENTS, status, "Reason: boom");
            assertEquals(error.getErrorCode(), GENERIC_INTERNAL_ERROR.toErrorCode());
            assertTrue(error.getMessage().contains("status " + status));
            assertTrue(error.getMessage().contains("boom"));
        }
    }

    @Test
    public void testCloseRunsCloseAction()
    {
        NativeTVFProvider provider = provider(new TestingNodeManager(ImmutableList.of(worker())), request -> {
            throw new AssertionError("no request expected");
        });
        AtomicInteger closes = new AtomicInteger();
        provider.setCloseAction(closes::incrementAndGet);

        provider.close();

        assertEquals(closes.get(), 1);
    }

    private static NativeTVFProvider provider(NodeManager nodeManager, TestingHttpClient.Processor processor)
    {
        // Three attempts with a short delay, instead of ten attempts a minute apart.
        return new NativeTVFProvider(nodeManager, new TestingHttpClient(processor), new TestingTypeManager(), 3, 1);
    }

    private static Node worker()
    {
        return worker("worker", "http://worker:8080");
    }

    private static Node worker(String nodeIdentifier, String httpUri)
    {
        return new TestingNode(nodeIdentifier, URI.create(httpUri));
    }

    private static class TestingNodeManager
            implements NodeManager
    {
        private final List<Node> workers;
        private final int emptyAnswers;
        private final Optional<Node> sidecar;
        private final AtomicInteger workerNodesCalls = new AtomicInteger();

        private TestingNodeManager(List<Node> workers)
        {
            this(workers, 0);
        }

        // Answers that there are no workers for the first 'emptyAnswers' calls.
        private TestingNodeManager(List<Node> workers, int emptyAnswers)
        {
            this(workers, emptyAnswers, Optional.empty());
        }

        private TestingNodeManager(List<Node> workers, int emptyAnswers, Optional<Node> sidecar)
        {
            this.workers = workers;
            this.emptyAnswers = emptyAnswers;
            this.sidecar = sidecar;
        }

        private int getWorkerNodesCalls()
        {
            return workerNodesCalls.get();
        }

        @Override
        public Set<Node> getAllNodes()
        {
            return ImmutableSet.copyOf(workers);
        }

        @Override
        public Set<Node> getWorkerNodes()
        {
            int call = workerNodesCalls.incrementAndGet();
            if (workers.isEmpty() || call <= emptyAnswers) {
                return ImmutableSet.of();
            }
            return ImmutableSet.copyOf(workers);
        }

        @Override
        public Node getCurrentNode()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Node getSidecarNode()
        {
            return sidecar.orElseThrow(() -> new PrestoException(NO_CPP_SIDECARS, "Expected exactly one coordinator sidecar, but found none"));
        }

        @Override
        public String getEnvironment()
        {
            return "test";
        }
    }

    private static class TestingNode
            implements Node
    {
        private final String nodeIdentifier;
        private final URI httpUri;

        private TestingNode(String nodeIdentifier, URI httpUri)
        {
            this.nodeIdentifier = nodeIdentifier;
            this.httpUri = httpUri;
        }

        @Override
        public String getHost()
        {
            return httpUri.getHost();
        }

        @Override
        public HostAddress getHostAndPort()
        {
            return HostAddress.fromUri(httpUri);
        }

        @Override
        public URI getHttpUri()
        {
            return httpUri;
        }

        @Override
        public String getNodeIdentifier()
        {
            return nodeIdentifier;
        }

        @Override
        public String getVersion()
        {
            return "test";
        }

        @Override
        public boolean isCoordinator()
        {
            return false;
        }

        @Override
        public boolean isResourceManager()
        {
            return false;
        }

        @Override
        public boolean isCatalogServer()
        {
            return false;
        }

        @Override
        public boolean isCoordinatorSidecar()
        {
            return false;
        }

        @Override
        public NodePoolType getPoolType()
        {
            return NodePoolType.DEFAULT;
        }
    }
}
