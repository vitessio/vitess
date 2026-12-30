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

import indexHtml from '../index.html?raw';

describe('index.html', () => {
    // Browsers fetch the web app manifest without credentials unless the link sets
    // crossorigin="use-credentials", so the request fails behind an auth proxy.
    it('fetches the manifest with credentials', () => {
        const doc = new DOMParser().parseFromString(indexHtml, 'text/html');
        const manifest = doc.querySelector('link[rel="manifest"]');

        expect(manifest).not.toBeNull();
        expect(manifest?.getAttribute('crossorigin')).toEqual('use-credentials');
    });
});
