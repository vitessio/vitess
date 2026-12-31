/*
Copyright 2026 The Vitess Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package experimental

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	vtadminhttp "vitess.io/vitess/go/vt/vtadmin/http"

	vtadminpb "vitess.io/vitess/go/vt/proto/vtadmin"
)

// TestGetDebugVarsRequiresTLS13 checks that the /debug/vars passthrough
// refuses a tablet that offers only TLS 1.2. The handshake fails on the
// protocol version before the client checks the test server's
// certificate, which no client trusts.
func TestGetDebugVarsRequiresTLS13(t *testing.T) {
	// The handshake fails, so the handler never runs.
	server := httptest.NewUnstartedServer(http.NotFoundHandler())
	server.TLS = &tls.Config{MaxVersion: tls.VersionTLS12}
	server.StartTLS()
	t.Cleanup(server.Close)

	var opts vtadminhttp.Options
	opts.ExperimentalOptions.TabletURLTmpl = server.URL
	api := vtadminhttp.NewAPI(nil, opts)

	_, err := getDebugVars(t.Context(), api, &vtadminpb.Tablet{})
	require.ErrorContains(t, err, "protocol version not supported")
}
