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
package com.facebook.presto.sql.planner;

import com.facebook.presto.common.plan.PlanCanonicalizationStrategy;
import com.facebook.presto.spi.ConnectorId;
import com.facebook.presto.spi.ConnectorTableHandle;
import com.facebook.presto.spi.TableHandle;
import com.facebook.presto.sql.planner.CanonicalTableScanNode.CanonicalTableHandle;
import com.facebook.presto.testing.TestingTransactionHandle;
import org.testng.annotations.Test;

import java.util.Objects;
import java.util.Optional;

import static com.facebook.presto.common.plan.PlanCanonicalizationStrategy.DEFAULT;
import static com.facebook.presto.sql.planner.CanonicalTableScanNode.CanonicalTableHandle.getCanonicalTableHandle;
import static java.util.Objects.requireNonNull;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertSame;

public class TestCanonicalTableHandle
{
    private static final ConnectorId CONNECTOR_ID = new ConnectorId("test");

    @Test
    public void testDefaultProjectionPreservesHandle()
    {
        ConnectorTableHandle handle = new ConnectorTableHandle() {};
        for (PlanCanonicalizationStrategy strategy : PlanCanonicalizationStrategy.values()) {
            assertSame(handle.getCanonicalTableHandle(strategy), handle);
            assertSame(getCanonicalTableHandle(tableHandle(handle), strategy).getTableHandle(), handle);
        }
    }

    @Test
    public void testConnectorProjectsTableHandleForHistoryBasedStrategies()
    {
        ProjectingTableHandle target = new ProjectingTableHandle("target", Optional.empty());
        ProjectingTableHandle firstCopy = new ProjectingTableHandle("copy_1", Optional.of("target"));
        ProjectingTableHandle secondCopy = new ProjectingTableHandle("copy_2", Optional.of("target"));

        for (PlanCanonicalizationStrategy strategy : PlanCanonicalizationStrategy.values()) {
            CanonicalTableHandle canonicalTarget = getCanonicalTableHandle(tableHandle(target), strategy);
            CanonicalTableHandle canonicalFirstCopy = getCanonicalTableHandle(tableHandle(firstCopy), strategy);
            CanonicalTableHandle canonicalSecondCopy = getCanonicalTableHandle(tableHandle(secondCopy), strategy);

            if (strategy == DEFAULT) {
                // DEFAULT backs fragment result caching, so distinct data must keep distinct identities
                assertSame(canonicalFirstCopy.getTableHandle(), firstCopy);
                assertSame(canonicalSecondCopy.getTableHandle(), secondCopy);
                assertNotEquals(canonicalFirstCopy, canonicalTarget);
                assertNotEquals(canonicalSecondCopy, canonicalTarget);
                assertNotEquals(canonicalFirstCopy, canonicalSecondCopy);
            }
            else {
                assertEquals(canonicalFirstCopy, canonicalTarget);
                assertEquals(canonicalSecondCopy, canonicalTarget);
            }
        }
    }

    private static TableHandle tableHandle(ConnectorTableHandle handle)
    {
        return new TableHandle(CONNECTOR_ID, handle, TestingTransactionHandle.create(), Optional.empty());
    }

    private static final class ProjectingTableHandle
            implements ConnectorTableHandle
    {
        private final String name;
        private final Optional<String> logicalName;

        private ProjectingTableHandle(String name, Optional<String> logicalName)
        {
            this.name = requireNonNull(name, "name is null");
            this.logicalName = requireNonNull(logicalName, "logicalName is null");
        }

        @Override
        public ConnectorTableHandle getCanonicalTableHandle(PlanCanonicalizationStrategy strategy)
        {
            if (strategy == DEFAULT) {
                return this;
            }
            return logicalName
                    .<ConnectorTableHandle>map(logical -> new ProjectingTableHandle(logical, Optional.empty()))
                    .orElse(this);
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            ProjectingTableHandle that = (ProjectingTableHandle) o;
            return name.equals(that.name) && logicalName.equals(that.logicalName);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(name, logicalName);
        }
    }
}
