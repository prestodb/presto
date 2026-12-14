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

import com.facebook.airlift.http.client.HttpClient;
import com.facebook.airlift.http.client.HttpUriBuilder;
import com.facebook.airlift.http.client.Request;
import com.facebook.airlift.json.JsonCodec;
import com.facebook.airlift.json.JsonCodecFactory;
import com.facebook.airlift.json.JsonObjectMapperProvider;
import com.facebook.airlift.log.Logger;
import com.facebook.presto.common.type.Type;
import com.facebook.presto.common.type.TypeManager;
import com.facebook.presto.spi.ErrorCodeSupplier;
import com.facebook.presto.spi.Node;
import com.facebook.presto.spi.NodeManager;
import com.facebook.presto.spi.PrestoException;
import com.facebook.presto.spi.function.table.ConnectorTableFunction;
import com.facebook.presto.spi.tvf.TVFProvider;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.deser.std.FromStringDeserializer;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;

import javax.inject.Inject;

import java.net.URI;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.function.Supplier;

import static com.facebook.airlift.http.client.JsonResponseHandler.createJsonResponseHandler;
import static com.facebook.airlift.http.client.Request.Builder.prepareGet;
import static com.facebook.presto.common.type.TypeSignature.parseTypeSignature;
import static com.facebook.presto.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static com.facebook.presto.spi.StandardErrorCode.NO_CPP_SIDECARS;
import static com.facebook.presto.spi.StandardErrorCode.NO_NODES_AVAILABLE;
import static java.util.Objects.requireNonNull;

/**
 * Native implementation of TVF provider.
 */
public final class NativeTVFProvider
        implements TVFProvider, AutoCloseable
{
    private static final int HTTP_BAD_REQUEST = 400;
    private static final int MAX_RETRIES = 10;
    private static final long RETRY_DELAY_MS =
            Duration.ofMinutes(1).toMillis();
    private static final Logger LOG =
            Logger.get(NativeTVFProvider.class);
    private static final String TABLE_FUNCTIONS_ENDPOINT =
            "/v1/functions/tvf";

    private final NodeManager nodeManager;
    private final TypeManager typeManager;
    private final HttpClient httpClient;
    private final int maxRetries;
    private final long retryDelayMs;
    private final JsonCodec<Map<String, JsonBasedTableFunctionMetadata>>
            connectorTableFunctionListJsonCodec;
    private volatile Runnable closeAction = () -> {};

    /**
     * Constructs a native TVF provider.
     *
     * @param nodeManager the node manager
     * @param httpClient the HTTP client
     * @param typeManager the type manager
     */
    @Inject
    public NativeTVFProvider(
            final NodeManager nodeManager,
            @ForWorkerInfo final HttpClient httpClient,
            final TypeManager typeManager)
    {
        this(nodeManager, httpClient, typeManager, MAX_RETRIES, RETRY_DELAY_MS);
    }

    /**
     * Constructs a native TVF provider with a custom wait for the first worker to register.
     *
     * @param nodeManager the node manager
     * @param httpClient the HTTP client
     * @param typeManager the type manager
     * @param maxRetries the number of attempts to find a worker
     * @param retryDelayMs the delay between attempts in milliseconds
     */
    @VisibleForTesting
    NativeTVFProvider(
            final NodeManager nodeManager,
            final HttpClient httpClient,
            final TypeManager typeManager,
            final int maxRetries,
            final long retryDelayMs)
    {
        this.maxRetries = maxRetries;
        this.retryDelayMs = retryDelayMs;
        this.nodeManager = requireNonNull(nodeManager,
                "nodeManager is null");
        this.typeManager = requireNonNull(typeManager,
                "typeManager is null");
        this.httpClient = requireNonNull(httpClient,
                "httpClient is null");

        JsonObjectMapperProvider provider =
                new JsonObjectMapperProvider();
        provider.setJsonDeserializers(ImmutableMap.of(
                Type.class, new TypeDeserializer(typeManager)));
        JsonCodecFactory codecFactory = new JsonCodecFactory(provider);
        this.connectorTableFunctionListJsonCodec =
                codecFactory.mapJsonCodec(String.class,
                        JsonBasedTableFunctionMetadata.class);
    }

    /**
     * Gets the table functions from a worker.
     * The result is not cached, because the caller registers it once. It is
     * read from the sidecar when there is one, so that the function set does
     * not depend on which worker answered, for example an older build during
     * a rolling upgrade.
     *
     * @return the list of connector table functions
     */
    @Override
    public List<ConnectorTableFunction> getTableFunctions()
    {
        return loadConnectorTableFunctions();
    }

    /**
     * Sets what {@link #close()} does. The factory uses it to stop the
     * lifecycle that owns the HTTP client.
     *
     * @param closeAction the action to run on close
     */
    void setCloseAction(final Runnable closeAction)
    {
        this.closeAction = requireNonNull(closeAction, "closeAction is null");
    }

    /**
     * Releases the resources of this provider, such as its HTTP client.
     */
    @Override
    public void close()
    {
        closeAction.run();
    }

    /**
     * Gets the worker location for the given endpoint.
     *
     * @param nodeManager the node manager
     * @param endpoint the endpoint path
     * @return the worker URI
     */
    public static URI getWorkerLocation(
            final NodeManager nodeManager,
            final String endpoint)
    {
        return getWorkerLocation(nodeManager, endpoint, MAX_RETRIES, RETRY_DELAY_MS);
    }

    /**
     * Gets the worker location for the given endpoint, waiting for a worker to register.
     *
     * @param nodeManager the node manager
     * @param endpoint the endpoint path
     * @param maxRetries the number of attempts to find a worker
     * @param retryDelayMs the delay between attempts in milliseconds
     * @return the worker URI
     */
    @VisibleForTesting
    static URI getWorkerLocation(
            final NodeManager nodeManager,
            final String endpoint,
            final int maxRetries,
            final long retryDelayMs)
    {
        return getNodeLocation(
                endpoint,
                maxRetries,
                retryDelayMs,
                () -> {
                    Set<Node> workerNodes = nodeManager.getWorkerNodes();
                    if (workerNodes.isEmpty()) {
                        return Optional.empty();
                    }
                    return Optional.of(Iterables.get(workerNodes,
                            new Random().nextInt(workerNodes.size())));
                });
    }

    /**
     * Gets the location of the node that serves the function metadata.
     * This is the sidecar when there is one, and otherwise the worker with the
     * smallest node identifier, so that the answer does not change between calls.
     */
    private static URI getMetadataLocation(
            final NodeManager nodeManager,
            final String endpoint,
            final int maxRetries,
            final long retryDelayMs)
    {
        return getNodeLocation(
                endpoint,
                maxRetries,
                retryDelayMs,
                () -> {
                    try {
                        return Optional.of(nodeManager.getSidecarNode());
                    }
                    catch (PrestoException e) {
                        if (e.getErrorCode().getCode() != NO_CPP_SIDECARS.toErrorCode().getCode()) {
                            throw e;
                        }
                    }
                    return nodeManager.getWorkerNodes().stream()
                            .min(Comparator.comparing(Node::getNodeIdentifier));
                });
    }

    private static URI getNodeLocation(
            final String endpoint,
            final int maxRetries,
            final long retryDelayMs,
            final Supplier<Optional<Node>> nodeSupplier)
    {
        Node workerNode = null;
        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            Optional<Node> node = nodeSupplier.get();
            if (node.isPresent()) {
                workerNode = node.get();
                break;
            }
            LOG.warn("No worker nodes available yet (attempt "
                    + attempt + ")");
            if (attempt < maxRetries) {
                try {
                    Thread.sleep(retryDelayMs);
                }
                catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(
                            "Retry fetching table function registry "
                                    + "interrupted",
                            ie);
                }
            }
        }

        if (workerNode == null) {
            throw new PrestoException(NO_NODES_AVAILABLE, "Failed to get worker node");
        }
        URI workerHttpUri = workerNode.getHttpUri();
        return HttpUriBuilder.uriBuilder()
                .scheme(workerHttpUri.getScheme())
                .host(workerHttpUri.getHost())
                .port(workerHttpUri.getPort())
                .appendPath(endpoint)
                .build();
    }

    /**
     * Creates the exception for a failed worker request.
     * The worker answers 400 when the request is invalid, such as invalid arguments
     * to a table function, and that is reported as an error of the user.
     * Any other failure, such as a missing endpoint or a crashed worker,
     * is not caused by the user.
     *
     * @param userErrorCode the error code for a request that the worker rejects as invalid
     * @param statusCode the HTTP status code of the response
     * @param body the response body
     * @return the exception to throw
     */
    static PrestoException workerFailure(
            final ErrorCodeSupplier userErrorCode,
            final int statusCode,
            final String body)
    {
        String reason = extractReasonFromVeloxError(body);
        if (statusCode == HTTP_BAD_REQUEST) {
            return new PrestoException(userErrorCode, reason);
        }
        return new PrestoException(GENERIC_INTERNAL_ERROR,
                "Native worker failed with status " + statusCode + ": " + reason);
    }

    /**
     * Extracts the reason from a Velox error message.
     *
     * @param errorMessage the error message
     * @return the extracted reason or full message if not found
     */
    public static String extractReasonFromVeloxError(
            final String errorMessage)
    {
        String[] lines = errorMessage.split("\n");
        for (String line : lines) {
            String trimmed = line.trim();
            if (trimmed.startsWith("Reason:")) {
                return trimmed.substring("Reason:".length()).trim();
            }
        }
        return errorMessage;
    }

    /**
     * Gets the HTTP client.
     *
     * @return the HTTP client
     */
    @VisibleForTesting
    public HttpClient getHttpClient()
    {
        return httpClient;
    }

    /**
     * Loads connector table functions from the endpoint.
     *
     * @return the list of connector table functions
     */
    private synchronized List<ConnectorTableFunction>
            loadConnectorTableFunctions()
    {
        Map<String, JsonBasedTableFunctionMetadata>
                connectorTableFunctions;
        try {
            Request request = prepareGet()
                    .setUri(getMetadataLocation(nodeManager,
                            TABLE_FUNCTIONS_ENDPOINT, maxRetries, retryDelayMs))
                    .build();
            connectorTableFunctions = httpClient.execute(
                    request,
                    createJsonResponseHandler(
                            connectorTableFunctionListJsonCodec));
        }
        catch (Exception e) {
            throw new PrestoException(GENERIC_INTERNAL_ERROR,
                    "Failed to get table functions from endpoint.", e);
        }

        return connectorTableFunctions.values().stream()
                .map(this::createNativeConnectorTableFunction)
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * Creates a native connector table function.
     *
     * @param connectorTableFunction the table function metadata
     * @return the native connector table function
     */
    private synchronized NativeConnectorTableFunction
            createNativeConnectorTableFunction(
                    final JsonBasedTableFunctionMetadata
                            connectorTableFunction)
    {
        return new NativeConnectorTableFunction(
                httpClient,
                nodeManager,
                typeManager,
                connectorTableFunction.getQualifiedObjectName(),
                connectorTableFunction.getArguments(),
                connectorTableFunction.getReturnTypeSpecification());
    }

    /**
     * Deserializer for Type objects.
     */
    private static final class TypeDeserializer
            extends FromStringDeserializer<Type>
    {
        private final TypeManager typeManager;

        /**
         * Constructs a type deserializer.
         *
         * @param typeManager the type manager
         */
        @Inject
        public TypeDeserializer(final TypeManager typeManager)
        {
            super(Type.class);
            this.typeManager = requireNonNull(typeManager,
                    "typeManager is null");
        }

        /**
         * Deserializes a type from string.
         *
         * @param value the string value
         * @param context the deserialization context
         * @return the deserialized type
         */
        @Override
        protected Type _deserialize(
                final String value,
                final DeserializationContext context)
        {
            return typeManager.getType(parseTypeSignature(value));
        }
    }
}
