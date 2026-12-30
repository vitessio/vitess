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

package sysvars

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"vitess.io/vitess/go/mysql/sqlmode"
)

func TestMergeFlags(t *testing.T) {
	tests := []struct {
		name, variable, stored, assigned, want string
	}{
		{"another flag", "optimizer_switch", "'index_merge=off'", "'mrr=off'", "'index_merge=off,mrr=off'"},
		{"the same flag", "optimizer_switch", "'index_merge=off,mrr=off'", "'index_merge=on'", "'mrr=off,index_merge=on'"},
		{"flag names ignore case", "optimizer_switch", "'mrr=off'", "'MRR=on'", "'MRR=on'"},
		{"flag names ignore trailing spaces", "optimizer_trace", "'enabled=on'", "'enabled =off'", "'enabled =off'"},
		{"default with trailing spaces", "optimizer_trace", "'enabled=on'", "'default '", "'default '"},
		{"a flag reset to its default", "optimizer_switch", "'mrr=off'", "'mrr=default'", "'mrr=default'"},
		{"default replaces the stored list", "optimizer_switch", "'index_merge=off'", "'mrr=off,default'", "'mrr=off,default'"},
		{"a prefix of default replaces the stored list", "optimizer_switch", "'index_merge=off'", "'mrr=off,def'", "'mrr=off,def'"},
		{"a one-letter prefix of default", "optimizer_trace", "'enabled=on'", "'d'", "'d'"},
		{"a stored prefix of default is written in full", "optimizer_switch", "'index_merge=off,def'", "'mrr=off'", "'index_merge=off,default,mrr=off'"},
		{"a stored one-letter prefix of default is written in full", "optimizer_trace", "'d'", "'one_line=on'", "'default,one_line=on'"},
		{"a prefix of a value stays last", "optimizer_switch", "'index_merge=off'", "'mrr=of'", "'index_merge=off,mrr=of'"},
		{"a stored prefix of a value is written in full", "optimizer_trace", "'enabled=of'", "'one_line=on'", "'enabled=off,one_line=on'"},
		{"a stored prefix of default as a value", "optimizer_switch", "'index_merge=de'", "'mrr=off'", "'index_merge=default,mrr=off'"},
		{"a stored prefix of both off and on reads as default", "optimizer_trace", "'enabled=o'", "'one_line=on'", "'enabled=default,one_line=on'"},
		{"a stored prefix of both off and on ignores case", "optimizer_switch", "'index_merge=O'", "'mrr=off'", "'index_merge=default,mrr=off'"},
		{"a stored full value keeps its case", "optimizer_switch", "'index_merge=OFF'", "'mrr=off'", "'index_merge=OFF,mrr=off'"},
		{"a stored default stays first", "optimizer_switch", "'default,mrr=off'", "'index_merge=off'", "'default,mrr=off,index_merge=off'"},
		{"optimizer_trace", "optimizer_trace", "'enabled=on'", "'one_line=on'", "'enabled=on,one_line=on'"},
		{"optimizer_trace_features", "optimizer_trace_features", "'greedy_search=off'", "'range_optimizer=off'", "'greedy_search=off,range_optimizer=off'"},
		{"not a flag variable", "sql_mode", "'ANSI_QUOTES'", "'NO_ZERO_DATE'", "'NO_ZERO_DATE'"},
		{"an escaped literal", "optimizer_switch", "'index_merge=off'", `'mrr=off\''`, `'mrr=off\''`},
		{"an empty list changes nothing", "optimizer_switch", "'index_merge=off'", "''", "'index_merge=off'"},
		{"an empty list keeps a binary string", "optimizer_switch", "_binary'index_merge=off'", "''", "_binary'index_merge=off'"},
		{"over an empty list", "optimizer_switch", "''", "'mrr=off'", "'mrr=off'"},
		{"a binary string", "optimizer_switch", "'index_merge=off'", "_binary'mrr=off'", "'index_merge=off,mrr=off'"},
		{"over a binary string", "optimizer_switch", "_binary'index_merge=off'", "'mrr=off'", "'index_merge=off,mrr=off'"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, MergeFlags(tt.variable, tt.stored, tt.assigned))
		})
	}
}

func TestResetValue(t *testing.T) {
	assert.Equal(t, "default", ResetValue("time_zone"))
	assert.Equal(t, "@@global.foreign_key_checks", ResetValue(ForeignKeyChecks))
	assert.Equal(t, "@@global.unique_checks", ResetValue(UniqueChecks))
	assert.Equal(t, sqlmode.NeutralizedGlobalExpr, ResetValue(SQLMode.Name))
}

func TestFlagsReset(t *testing.T) {
	assert.Equal(t, "'default,index_merge=off'", FlagsReset("'index_merge=off'"))
	assert.Equal(t, "_binary'default,index_merge=off'", FlagsReset("_binary'index_merge=off'"))
	assert.Equal(t, "'default'", FlagsReset("''"))
	assert.Equal(t, "'index_merge=off,default'", FlagsReset("'index_merge=off,default'"), "the list already starts over")
	assert.Equal(t, "'index_merge=off,def'", FlagsReset("'index_merge=off,def'"), "a prefix of default starts over too")
	assert.Equal(t, `'mrr=off\''`, FlagsReset(`'mrr=off\''`), "a literal it can't split")
}
