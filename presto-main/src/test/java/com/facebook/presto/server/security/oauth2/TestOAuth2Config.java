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
package com.facebook.presto.server.security.oauth2;

import com.facebook.airlift.configuration.ConfigurationFactory;
import com.facebook.airlift.configuration.ConfigurationInspector;
import com.facebook.airlift.units.Duration;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.testng.annotations.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.stream.Stream;

import static com.facebook.airlift.configuration.ConfigBinder.configBinder;
import static com.facebook.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static com.facebook.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static com.facebook.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.testng.Assert.assertEquals;

public class TestOAuth2Config
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(OAuth2Config.class)
                .setStateKey(null)
                .setIssuer(null)
                .setClientId(null)
                .setClientSecret(null)
                .setScopes("openid")
                .setChallengeTimeout(new Duration(15, MINUTES))
                .setPrincipalField("sub")
                .setGroupsField(null)
                .setAdditionalAudiences("")
                .setMaxClockSkew(new Duration(1, MINUTES))
                .setUserMappingPattern(null)
                .setUserMappingFile(null)
                .setEnableRefreshTokens(false)
                .setEnableDiscovery(true)
                .setAuthorizationEndpoint(null)
                .setUserinfoCacheEnabled(false)
                .setUserinfoCacheTtl(new Duration(10, MINUTES)));
    }

    @Test
    public void testExplicitPropertyMappings()
            throws IOException
    {
        Path userMappingFile = Files.createTempFile(null, null);
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("http-server.authentication.oauth2.state-key", "key-secret")
                .put("http-server.authentication.oauth2.issuer", "http://127.0.0.1:9000/oauth2")
                .put("http-server.authentication.oauth2.client-id", "another-consumer")
                .put("http-server.authentication.oauth2.client-secret", "consumer-secret")
                .put("http-server.authentication.oauth2.scopes", "email,offline")
                .put("http-server.authentication.oauth2.principal-field", "some-field")
                .put("http-server.authentication.oauth2.groups-field", "groups")
                .put("http-server.authentication.oauth2.additional-audiences", "test-aud1,test-aud2")
                .put("http-server.authentication.oauth2.challenge-timeout", "90s")
                .put("http-server.authentication.oauth2.max-clock-skew", "15s")
                .put("http-server.authentication.oauth2.user-mapping.pattern", "(.*)@something")
                .put("http-server.authentication.oauth2.user-mapping.file", userMappingFile.toString())
                .put("http-server.authentication.oauth2.refresh-tokens", "true")
                .put("http-server.authentication.oauth2.oidc.discovery", "false")
                .put("http-server.authentication.oauth2.userinfo-cache", "true")
                .put("http-server.authentication.oauth2.userinfo-cache-ttl", "5m")
                .put("http-server.authentication.oauth2.authorization-endpoint", "endpoint")
                .build();

        OAuth2Config expected = new OAuth2Config()
                .setStateKey("key-secret")
                .setIssuer("http://127.0.0.1:9000/oauth2")
                .setClientId("another-consumer")
                .setClientSecret("consumer-secret")
                .setScopes("email, offline")
                .setPrincipalField("some-field")
                .setGroupsField("groups")
                .setAdditionalAudiences("test-aud1,test-aud2")
                .setChallengeTimeout(new Duration(90, SECONDS))
                .setMaxClockSkew(new Duration(15, SECONDS))
                .setUserMappingPattern("(.*)@something")
                .setUserMappingFile(userMappingFile.toFile())
                .setEnableRefreshTokens(true)
                .setUserinfoCacheEnabled(true)
                .setUserinfoCacheTtl(new Duration(5, MINUTES))
                .setEnableDiscovery(false)
                .setAuthorizationEndpoint("endpoint");

        assertFullMapping(properties, expected);
    }

    @Test
    public void testStateKeyIsRedacted()
    {
        ConfigurationFactory factory = new ConfigurationFactory(ImmutableMap.of(
                "http-server.authentication.oauth2.state-key", "key-secret",
                "http-server.authentication.oauth2.issuer", "http://127.0.0.1:9000/oauth2",
                "http-server.authentication.oauth2.client-id", "another-consumer",
                "http-server.authentication.oauth2.client-secret", "consumer-secret"));
        factory.registerConfigurationClasses(binder -> configBinder(binder).bindConfig(OAuth2Config.class));

        assertEquals(
                new ConfigurationInspector().inspect(factory).stream()
                        .flatMap(record -> record.getAttributes().stream())
                        .filter(attribute -> attribute.getPropertyName().equals("http-server.authentication.oauth2.state-key"))
                        .flatMap(attribute -> Stream.of(attribute.getDefaultValue(), attribute.getCurrentValue()))
                        .collect(toImmutableSet()),
                ImmutableSet.of("[REDACTED]"));
    }
}
