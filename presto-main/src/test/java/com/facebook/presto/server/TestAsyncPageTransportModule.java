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
package com.facebook.presto.server;

import com.facebook.airlift.http.client.HttpClient;
import com.facebook.airlift.http.client.StatusResponseHandler.StatusResponse;
import com.facebook.airlift.http.client.jetty.JettyHttpClient;
import com.facebook.airlift.http.server.TheServlet;
import com.facebook.presto.server.testing.TestingPrestoServer;
import com.google.common.collect.ImmutableList;
import jakarta.servlet.Filter;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.testng.annotations.Test;

import static com.facebook.airlift.http.client.Request.Builder.prepareGet;
import static com.facebook.airlift.http.client.StatusResponseHandler.createStatusResponseHandler;
import static com.google.inject.multibindings.Multibinder.newSetBinder;
import static jakarta.servlet.http.HttpServletResponse.SC_FORBIDDEN;
import static org.testng.Assert.assertEquals;

public class TestAsyncPageTransportModule
{
    @Test
    public void testServletFiltersRunBeforeResultsForward()
            throws Exception
    {
        Filter rejectResults = (request, response, chain) -> {
            if (((HttpServletRequest) request).getRequestURI().contains("/results/")) {
                ((HttpServletResponse) response).sendError(SC_FORBIDDEN);
            }
            else {
                chain.doFilter(request, response);
            }
        };
        try (TestingPrestoServer server = new TestingPrestoServer(ImmutableList.of(
                binder -> newSetBinder(binder, Filter.class, TheServlet.class).addBinding().toInstance(rejectResults)));
                HttpClient client = new JettyHttpClient()) {
            StatusResponse response = client.execute(
                    prepareGet().setUri(server.getBaseUrl().resolve("/v1/task/x.0.0.0.0/results/0/0")).build(),
                    createStatusResponseHandler());
            assertEquals(response.getStatusCode(), SC_FORBIDDEN);
        }
    }
}
