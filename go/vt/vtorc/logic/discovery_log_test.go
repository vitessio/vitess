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

package logic

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"

	"vitess.io/vitess/go/vt/vtorc/inst"
)

func TestShouldLogDiscoveryInfo(t *testing.T) {
	const lagThreshold int64 = 10

	newValidInstance := func() *inst.Instance {
		return &inst.Instance{
			Hostname:         "tablet-1",
			Port:             3306,
			ReadOnly:         true,
			IsLastCheckValid: true,
		}
	}

	t.Run("unchanged routine poll returns false", func(t *testing.T) {
		prev := newValidInstance()
		curr := newValidInstance()
		prev.SecondsBehindPrimary = sql.NullInt64{Int64: 0, Valid: true}
		curr.SecondsBehindPrimary = sql.NullInt64{Int64: lagThreshold, Valid: true}

		assert.False(t, shouldLogDiscoveryInfo(discoveryLogCheck{
			prev:         prev,
			curr:         curr,
			found:        true,
			lagThreshold: lagThreshold,
		}))
	})

	t.Run("changed routine poll returns true", func(t *testing.T) {
		prev := newValidInstance()
		curr := newValidInstance()
		curr.ReadOnly = false

		assert.True(t, shouldLogDiscoveryInfo(discoveryLogCheck{
			prev:         prev,
			curr:         curr,
			found:        true,
			lagThreshold: lagThreshold,
		}))
	})

	t.Run("nil curr returns false on routine poll and true on forced poll", func(t *testing.T) {
		prev := newValidInstance()

		assert.False(t, shouldLogDiscoveryInfo(discoveryLogCheck{
			prev:         prev,
			curr:         nil,
			found:        true,
			lagThreshold: lagThreshold,
		}), "routine poll with cached prev")
		assert.False(t, shouldLogDiscoveryInfo(discoveryLogCheck{
			prev:         nil,
			curr:         nil,
			found:        false,
			lagThreshold: lagThreshold,
		}), "routine poll without cached prev")
		assert.True(t, shouldLogDiscoveryInfo(discoveryLogCheck{
			prev:           prev,
			curr:           nil,
			found:          true,
			forceDiscovery: true,
			lagThreshold:   lagThreshold,
		}), "forced poll with nil curr")
	})

	t.Run("lifecycle conditions return true", func(t *testing.T) {
		prev := newValidInstance()
		curr := newValidInstance()

		assert.True(t, shouldLogDiscoveryInfo(discoveryLogCheck{
			prev:           prev,
			curr:           curr,
			found:          true,
			forceDiscovery: true,
			lagThreshold:   lagThreshold,
		}), "forceDiscovery")
		assert.True(t, shouldLogDiscoveryInfo(discoveryLogCheck{
			prev:         prev,
			curr:         curr,
			found:        false,
			lagThreshold: lagThreshold,
		}), "not found")
		assert.True(t, shouldLogDiscoveryInfo(discoveryLogCheck{
			prev:         nil,
			curr:         curr,
			found:        true,
			lagThreshold: lagThreshold,
		}), "nil prev")

		invalidPrev := newValidInstance()
		invalidPrev.IsLastCheckValid = false
		assert.True(t, shouldLogDiscoveryInfo(discoveryLogCheck{
			prev:         invalidPrev,
			curr:         curr,
			found:        true,
			lagThreshold: lagThreshold,
		}), "recovery from invalid prev check")

		invalidCurr := newValidInstance()
		invalidCurr.IsLastCheckValid = false
		assert.True(t, shouldLogDiscoveryInfo(discoveryLogCheck{
			prev:         prev,
			curr:         invalidCurr,
			found:        true,
			lagThreshold: lagThreshold,
		}), "curr check invalid")
	})
}
