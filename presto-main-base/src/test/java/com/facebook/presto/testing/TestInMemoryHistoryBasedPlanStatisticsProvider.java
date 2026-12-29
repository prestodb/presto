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
package com.facebook.presto.testing;

import com.facebook.presto.spi.plan.PlanNodeId;
import com.facebook.presto.spi.plan.PlanNodeWithHash;
import com.facebook.presto.spi.plan.ValuesNode;
import com.facebook.presto.spi.statistics.HistoricalPlanStatistics;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.testng.annotations.Test;

import java.util.Optional;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

public class TestInMemoryHistoryBasedPlanStatisticsProvider
{
    @Test
    public void testClearCacheDrainsStalePermits()
    {
        InMemoryHistoryBasedPlanStatisticsProvider provider = new InMemoryHistoryBasedPlanStatisticsProvider();
        PlanNodeWithHash key = new PlanNodeWithHash(
                new ValuesNode(Optional.empty(), new PlanNodeId("test"), ImmutableList.of(), ImmutableList.of(), Optional.empty()),
                Optional.of("hash"));

        // Normal flow keeps working: one recorded batch, one wait.
        provider.putStats(ImmutableMap.of(key, HistoricalPlanStatistics.empty()));
        assertTrue(provider.waitProcessQueryEventsIfAvailable());

        // Simulate stats recorded without a matching wait (e.g. an untracked
        // query): two releases, one wait, leaving a stale permit behind.
        provider.putStats(ImmutableMap.of(key, HistoricalPlanStatistics.empty()));
        provider.putStats(ImmutableMap.of(key, HistoricalPlanStatistics.empty()));
        provider.waitProcessQueryEvents();

        // Clearing between tests must drop the stale permit; otherwise the
        // next test's wait returns immediately and asserts history stats
        // before its own query's stats are recorded.
        provider.clearCache();
        assertFalse(provider.waitProcessQueryEventsIfAvailable());
    }
}
