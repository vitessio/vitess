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

package http

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	vtadminpb "vitess.io/vitess/go/vt/proto/vtadmin"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

type requiredParamsServer struct {
	vtadminpb.UnimplementedVTAdminServer

	clusterID string
	path      string
}

func (s *requiredParamsServer) GetFullStatus(_ context.Context, req *vtadminpb.GetFullStatusRequest) (*vtctldatapb.GetFullStatusResponse, error) {
	s.clusterID = req.ClusterId
	return &vtctldatapb.GetFullStatusResponse{}, nil
}

func (s *requiredParamsServer) GetTopologyPath(_ context.Context, req *vtadminpb.GetTopologyPathRequest) (*vtctldatapb.GetTopologyPathResponse, error) {
	s.clusterID = req.ClusterId
	s.path = req.Path
	return &vtctldatapb.GetTopologyPathResponse{}, nil
}

// TestRequiredQueryParams checks that handlers which need a query parameter
// answer with a 400 when it is missing or empty, and pass it on when it is set.
func TestRequiredQueryParams(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		url               string
		expectedStatus    int
		expectedMessage   string
		expectedClusterID string
		expectedPath      string
	}{
		{
			name:            "full status without cluster_id",
			url:             "/tablet/zone1-0000000100/full_status",
			expectedStatus:  http.StatusBadRequest,
			expectedMessage: "missing required params: cluster_id",
		},
		{
			name:            "full status with empty cluster_id",
			url:             "/tablet/zone1-0000000100/full_status?cluster_id=",
			expectedStatus:  http.StatusBadRequest,
			expectedMessage: "missing required params: cluster_id",
		},
		{
			name:              "full status with cluster_id",
			url:               "/tablet/zone1-0000000100/full_status?cluster_id=local",
			expectedStatus:    http.StatusOK,
			expectedClusterID: "local",
		},
		{
			name:              "full status with deprecated cluster param",
			url:               "/tablet/zone1-0000000100/full_status?cluster=local",
			expectedStatus:    http.StatusOK,
			expectedClusterID: "local",
		},
		{
			name:            "topology without path",
			url:             "/cluster/local/topology",
			expectedStatus:  http.StatusBadRequest,
			expectedMessage: "missing required params: path",
		},
		{
			name:              "topology with path",
			url:               "/cluster/local/topology?path=/global",
			expectedStatus:    http.StatusOK,
			expectedClusterID: "local",
			expectedPath:      "/global",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := &requiredParamsServer{}
			api := NewAPI(server, Options{})
			router := mux.NewRouter()
			router.HandleFunc("/tablet/{tablet}/full_status", api.Adapt(GetFullStatus))
			router.HandleFunc("/cluster/{cluster_id}/topology", api.Adapt(GetTopologyPath))

			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tt.url, nil))

			assert.Equal(t, tt.expectedStatus, rec.Code)

			var resp JSONResponse
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))

			if tt.expectedMessage != "" {
				assert.False(t, resp.Ok)
				require.NotNil(t, resp.Error)
				assert.Contains(t, resp.Error.Message, tt.expectedMessage)
			} else {
				assert.True(t, resp.Ok)
			}

			assert.Equal(t, tt.expectedClusterID, server.clusterID)
			assert.Equal(t, tt.expectedPath, server.path)
		})
	}
}
