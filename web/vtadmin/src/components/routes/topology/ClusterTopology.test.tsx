/**
 * Copyright 2026 The Vitess Authors.
 *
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
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { ClusterTopology } from './ClusterTopology';

describe('ClusterTopology', () => {
    beforeEach(() => {
        // JSDOM doesn't support ResizeObserver, which React Flow needs.
        vi.stubGlobal(
            'ResizeObserver',
            class {
                observe() {}
                unobserve() {}
                disconnect() {}
            }
        );
    });

    afterEach(() => {
        vi.unstubAllGlobals();
    });

    // React Flow follows the browser's color scheme unless it's given one, and the
    // light text of its dark mode is unreadable on the light background of the cell data.
    it('always renders the graph in light mode', async () => {
        global.server.use(
            http.get(`${import.meta.env.VITE_VTADMIN_API_ADDRESS}/api/cluster/:clusterID/topology`, () =>
                HttpResponse.json({ result: { cell: { name: '', path: '/', children: ['Keyspaces'] } }, ok: true })
            )
        );

        render(
            <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
                <MemoryRouter initialEntries={['/topology/local']}>
                    <Routes>
                        <Route path="/topology/:clusterID" element={<ClusterTopology />} />
                    </Routes>
                </MemoryRouter>
            </QueryClientProvider>
        );

        const node = await screen.findByText('Keyspaces');
        expect(node.closest('.react-flow')).toHaveClass('light');
    });
});
