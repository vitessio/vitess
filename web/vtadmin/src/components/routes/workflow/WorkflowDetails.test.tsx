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
import { render, screen } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';

import * as httpAPI from '../../../api/http';
import { vtadmin as pb, vtctldata } from '../../../proto/vtadmin';
import { WorkflowDetails } from './WorkflowDetails';

vi.mock('../../../api/http');

describe('WorkflowDetails', () => {
    it('links a stream on a uid 0 tablet to its stream page', async () => {
        // vtadmin-api leaves zero-valued fields out of its JSON, so the tablet has no uid.
        vi.mocked(httpAPI.fetchWorkflow).mockResolvedValue(
            pb.Workflow.create({
                workflow: {
                    name: 'wf',
                    shard_streams: {
                        '0/zone1-0000000000': { streams: [{ id: 1, shard: '0', tablet: { cell: 'zone1' } }] },
                    },
                },
            })
        );
        vi.mocked(httpAPI.fetchWorkflows).mockResolvedValue(pb.GetWorkflowsResponse.create());
        vi.mocked(httpAPI.fetchWorkflowStatus).mockResolvedValue(vtctldata.WorkflowStatusResponse.create());

        render(
            <MemoryRouter>
                <QueryClientProvider client={new QueryClient()}>
                    <WorkflowDetails clusterID="local" keyspace="commerce" name="wf" refetchInterval={0} />
                </QueryClientProvider>
            </MemoryRouter>
        );

        // The stream page parses the cell, uid and id back into this stream's key.
        const link = await screen.findByRole('link', { name: 'zone1-0000000000/1' });
        expect(link.getAttribute('href')).toEqual('/workflow/local/commerce/wf/stream/zone1/0/1');
    });
});
