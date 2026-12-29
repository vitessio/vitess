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
import { describe, it, expect } from 'vitest';

import Dialog from './Dialog';

describe('Dialog', () => {
    // jsdom does not compute stacking, so this only checks the classes the layout depends on.
    it('positions the panel so it paints above the backdrop', () => {
        render(<Dialog isOpen title="Title" />);

        expect(screen.getByText('Title').closest('.inline-block')).toHaveClass('relative');
    });

    // Tailwind 4 removed the *-opacity-* utilities and silently ignores them.
    it('does not use Tailwind 3 opacity utilities', () => {
        render(<Dialog isOpen title="Title" />);

        expect(document.body.innerHTML).not.toMatch(/\b(bg|ring)-opacity-/);
    });
});
