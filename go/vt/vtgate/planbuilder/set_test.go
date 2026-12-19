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

package planbuilder

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/test/vschemawrapper"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
)

// TestSetLocalValue checks which SETs vtgate can evaluate itself, and that
// it encodes the value as the probe encodes the value MySQL returns for it.
func TestSetLocalValue(t *testing.T) {
	env := vtenv.NewTestEnv()
	vw, err := vschemawrapper.NewVschemaWrapper(env, loadSchema(t, "vschemas/schema.json", true), TestBuilder)
	require.NoError(t, err)
	bindVars := map[string]*querypb.BindVariable{"tz": sqltypes.StringBindVariable("+02:00")}

	for _, tc := range []struct {
		sql string
		// probe is the value MySQL selects for the SET's value, which the
		// probe stores encoded. The local encoding must match it.
		probe sqltypes.Value
		// local is whether vtgate evaluates the value itself
		local bool
	}{
		{sql: "set time_zone = '+01:00'", probe: sqltypes.NewVarChar("+01:00"), local: true},
		{sql: "set default_week_format = 3", probe: sqltypes.NewInt64(3), local: true},
		{sql: "set max_heap_table_size = 16384.5", probe: sqltypes.MakeTrusted(sqltypes.Decimal, []byte("16384.5")), local: true},
		{sql: "set sql_notes = on", probe: sqltypes.NewInt64(1), local: true},
		{sql: "set sql_notes = 'OFF'", probe: sqltypes.NewInt64(0), local: true},
		{sql: "set sql_notes = true", probe: sqltypes.NewInt64(1), local: true},
		{sql: "set transaction_isolation = 'read-committed'", probe: sqltypes.NewVarChar("READ-COMMITTED"), local: true},
		{sql: "set time_zone = :tz", probe: sqltypes.NewVarChar("+02:00"), local: true},
		{sql: "set optimizer_switch = 'default,index_merge=off'", probe: sqltypes.NewVarChar("default,index_merge=off"), local: true},
		// a list without the default command merges into the current one
		{sql: "set optimizer_switch = 'index_merge=off'"},
		// the probe selects no row for NULL, so it stores nothing
		{sql: "set time_zone = null"},
		{sql: "set sql_mode = 'STRICT_TRANS_TABLES'"},
		{sql: "set time_zone = concat('+01', ':00')"},
		{sql: "set time_zone = UTC"},
		{sql: "set time_zone = @@global.time_zone"},
		// the probe applies the storage case to the SQL text
		{sql: "set transaction_isolation = :tz"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			plan, err := TestBuilder(tc.sql, vw, vw.CurrentDb())
			require.NoError(t, err)
			set, ok := plan.Instructions.(*engine.Set)
			require.True(t, ok)
			require.Len(t, set.Ops, 1)
			op, ok := set.Ops[0].(*engine.SysVarReservedConn)
			require.True(t, ok)
			if !tc.local {
				assert.Nil(t, op.Value)
				return
			}
			require.NotNil(t, op.Value)
			res, err := evalengine.NewExpressionEnv(t.Context(), bindVars, evalengine.NewEmptyVCursor(env, time.Local)).Evaluate(op.Value)
			require.NoError(t, err)
			var local, probe strings.Builder
			res.Value(vw.ConnCollation()).EncodeSQL(&local)
			tc.probe.EncodeSQL(&probe)
			assert.Equal(t, probe.String(), local.String())
		})
	}
}
