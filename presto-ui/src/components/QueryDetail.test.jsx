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

import React from "react";
import { render, waitFor } from "../__tests__/utils/testUtils";
import { mockFetchByUrl } from "../__tests__/mocks";
import { createMockQueryInfo } from "../__tests__/fixtures";
import QueryDetail from "./QueryDetail";

const highlightedBlocks = () => hljs.highlightBlock.mock.calls.map(([block]) => [block.id, block.className]);

describe("QueryDetail", () => {
    beforeEach(() => {
        jest.clearAllMocks();
        window.history.replaceState(null, "", "?test_query_123");
    });

    it("highlights the lang-sql code element of the query", async () => {
        mockFetchByUrl({ "/v1/query/test_query_123": createMockQueryInfo() });

        render(<QueryDetail />);

        await waitFor(() => expect(hljs.highlightBlock).toHaveBeenCalled());
        expect(highlightedBlocks()).toEqual([["query-text", "lang-sql"]]);
    });

    it("highlights the lang-sql code elements of the query and the prepared query", async () => {
        mockFetchByUrl({
            "/v1/query/test_query_123": createMockQueryInfo({
                query: "EXECUTE my_select USING 1",
                preparedQuery: "SELECT * FROM table WHERE id = ?",
            }),
        });

        render(<QueryDetail />);

        await waitFor(() => expect(hljs.highlightBlock).toHaveBeenCalled());
        expect(highlightedBlocks()).toEqual([
            ["query-text", "lang-sql"],
            ["prepared-query-text", "lang-sql"],
        ]);
    });
});
