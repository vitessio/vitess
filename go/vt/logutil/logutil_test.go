/*
Copyright 2019 The Vitess Authors.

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

package logutil

import (
	stdlog "log"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"

	"vitess.io/vitess/go/vt/log/logtest"
)

// TestStdlibLog checks that a line written through the standard library's log
// package, such as net/http's errors, is under "message" and not in "msg".
func TestStdlibLog(t *testing.T) {
	logs := logtest.Capture(t, slog.LevelInfo)

	stdlog.Printf("http: panic serving %s", "10.0.0.1:1234")

	r := logs.Record(t, "standard library log")
	assert.Equal(t, "INFO", r["level"])
	assert.Equal(t, "http: panic serving 10.0.0.1:1234", r["message"])
	for _, r := range logs.Records(t) {
		assert.NotContains(t, r["msg"], "10.0.0.1")
	}
}
