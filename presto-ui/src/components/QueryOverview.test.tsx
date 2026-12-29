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
import { render } from "../__tests__/utils/testUtils";
import { createMockQueryInfo } from "../__tests__/fixtures";
import QueryOverview from "./QueryOverview";

describe("QueryOverview", () => {
    beforeEach(() => {
        jest.clearAllMocks();
    });

    it("highlights the lang-sql code element of the query", () => {
        render(<QueryOverview data={createMockQueryInfo()} show={true} />);

        const highlightBlock = (global as any).hljs.highlightBlock as jest.Mock;
        expect(highlightBlock.mock.calls.map(([block]) => [block.id, block.className])).toEqual([
            ["query-text", "lang-sql"],
        ]);
    });

    it("highlights plain query text, not the previous markup, when new data has the same query", () => {
        const { rerender } = render(<QueryOverview data={createMockQueryInfo({ query: "SELECT 1" })} show={true} />);
        const block = document.getElementById("query-text");
        block.innerHTML = '<span class="hljs-keyword">SELECT</span> 1';

        rerender(<QueryOverview data={createMockQueryInfo({ query: "SELECT 1" })} show={true} />);

        expect(block.children).toHaveLength(0);
        expect(block.textContent).toBe("SELECT 1");
        expect((global as any).hljs.highlightBlock).toHaveBeenCalledTimes(2);
        expect((global as any).hljs.highlightBlock).toHaveBeenLastCalledWith(block);
    });
});
