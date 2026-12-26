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
package com.facebook.presto.verifier.framework;

import com.facebook.airlift.configuration.ConfigurationFactory;
import com.facebook.airlift.configuration.ConfigurationInspector;
import com.facebook.presto.verifier.prestoaction.PrestoActionConfig;
import com.facebook.presto.verifier.source.MySqlSourceQueryConfig;
import com.facebook.presto.verifier.source.PrestoQuerySourceQueryConfig;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import org.testng.annotations.Test;

import java.util.Map;

import static com.facebook.airlift.configuration.ConfigBinder.configBinder;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static org.testng.Assert.assertEquals;

public class TestSecuritySensitiveConfigs
{
    @Test
    public void testPasswordsAreRedacted()
    {
        Map<String, String> secrets = ImmutableMap.of(
                "source-query.database", "jdbc:mysql://localhost:3306/mydb?user=my_username&password=my_password",
                "source-query.password", "my_password",
                "control.password-override", "my_password",
                "control.jdbc-url-parameters", "{\"SSLTrustStorePassword\": \"my_password\"}");
        ConfigurationFactory factory = new ConfigurationFactory(ImmutableMap.<String, String>builder()
                .putAll(secrets)
                .put("source-query.suites", "test")
                .put("source-query.query", "SELECT 1")
                .put("source-query.catalog", "catalog")
                .put("source-query.schema", "schema")
                .put("control.hosts", "localhost")
                .put("control.jdbc-port", "8080")
                .build());
        factory.registerConfigurationClasses(binder -> {
            configBinder(binder).bindConfig(MySqlSourceQueryConfig.class, "source-query");
            configBinder(binder).bindConfig(PrestoQuerySourceQueryConfig.class, "source-query");
            configBinder(binder).bindConfig(QueryConfigurationOverridesConfig.class, "control");
            configBinder(binder).bindConfig(PrestoActionConfig.class, "control");
        });

        Map<String, String> logged = new ConfigurationInspector().inspect(factory).stream()
                .flatMap(record -> record.getAttributes().stream())
                .filter(attribute -> secrets.containsKey(attribute.getPropertyName()))
                .collect(toImmutableMap(attribute -> attribute.getPropertyName(), attribute -> attribute.getDefaultValue() + " " + attribute.getCurrentValue()));
        assertEquals(logged, Maps.transformValues(secrets, secret -> "[REDACTED] [REDACTED]"));
    }
}
