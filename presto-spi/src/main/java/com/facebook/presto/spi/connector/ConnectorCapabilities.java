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
package com.facebook.presto.spi.connector;

public enum ConnectorCapabilities
{
    NOT_NULL_COLUMN_CONSTRAINT,
    SUPPORTS_REWINDABLE_SPLIT_SOURCE,
    SUPPORTS_PAGE_SINK_COMMIT,
    PRIMARY_KEY_CONSTRAINT,
    UNIQUE_CONSTRAINT,
    ENFORCE_CONSTRAINTS,
    ALTER_COLUMN,
    SUPPORTS_JOIN_PUSHDOWN,
    SUPPORTS_MATERIALIZED_VIEW_ON_MATERIALIZED_VIEW,
    /**
     * The connector supports columns of the unknown type. Such columns are never written to data
     * files and always read back as NULL.
     */
    SUPPORTS_UNKNOWN_COLUMN_TYPE,
    SUPPORTS_LEGACY_MATERIALIZED_VIEW_SET_PROPERTIES,
    /**
     * The connector supports derived column definition of a column as defined in
     * {@link com.facebook.presto.spi.ColumnMetadata#getDerivedColumnSpec()}.
     */
    SUPPORTS_DERIVED_COLUMNS
}
