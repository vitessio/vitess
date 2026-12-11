/*
Copyright 2023 The Vitess Authors.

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

package tabletmanager

import (
	"context"

	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
)

// MaintainedCapture returns a maintained-state instance's value at a GTID
// position, from the query service.
func (tm *TabletManager) MaintainedCapture(ctx context.Context, req *tabletmanagerdatapb.MaintainedCaptureRequest) (*tabletmanagerdatapb.MaintainedCaptureResponse, error) {
	return tm.QueryServiceControl.MaintainedCapture(ctx, req)
}
