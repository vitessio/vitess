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

package planbuilder

import (
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/test/vschemawrapper"
	"vitess.io/vitess/go/vt/vtenv"
)

func TestReview6302987886DMLAndEmptyAlternate(t *testing.T) {
	vschema := loadSchema(t, "vschemas/schema.json", true)
	vw, err := vschemawrapper.NewVschemaWrapper(vtenv.NewTestEnv(), vschema, TestBuilder)
	require.NoError(t, err)
	tests := []struct{ name, sql string }{
		{"insert_read", "insert into user_extra(user_id, col) select u.id, e.id from ref u left join (user e join user_extra ue on ue.user_id = e.id) on e.col = u.col"},
		{"update_empty", "update user u left join (user e join user_extra ue on ue.user_id = e.id and ue.col = null) on e.id = u.id set u.col = 1"},
		{"delete_empty", "delete u from user u left join (user e join user_extra ue on ue.user_id = e.id and ue.col = null) on e.id = u.id where u.id = 7"},
		{"alternate_filter", "select r.id from (user.ref_with_source r left join (select id from user.user where col = null) e on e.id = r.id) join main.unsharded u on r.id = u.id where e.id <=> 5"},
		{"alternate_projection", "select r.id, e.id from (user.ref_with_source r left join (select id from user.user where col = null) e on e.id = r.id) join main.unsharded u on r.id = u.id where e.id <=> 5"},
		{"derived_limit", "select a.id, u.id from (select id from main.source_of_ref where id > 10 order by id limit 1) a left join user.user u on a.id = u.id"},
		{"derived_group", "select a.id, u.id from (select id from main.source_of_ref where id > 10 group by id) a left join user.user u on a.id = u.id"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			out := getPlanOutput(PlanTest{Query: tc.sql}, vw, false)
			switch tc.name {
			case "insert_read":
				require.Contains(t, out, `"OperatorType": "Insert"`)
				require.Contains(t, out, `"Variant": "LeftJoin"`)
			case "update_empty":
				require.Contains(t, out, `"OperatorType": "Update"`)
				require.Contains(t, out, `"Variant": "Scatter"`)
				require.Contains(t, out, "ue.col = null")
			case "delete_empty":
				require.Contains(t, out, `"OperatorType": "Delete"`)
				require.Contains(t, out, `"Variant": "EqualUnique"`)
				require.Contains(t, out, "where u.id = 7")
			case "derived_limit", "derived_group":
				require.Contains(t, out, "from (select")
				require.Contains(t, out, "as a")
				if tc.name == "derived_limit" {
					require.Contains(t, out, "order by source_of_ref.id asc limit 1")
				} else {
					require.Contains(t, out, "group by id")
				}
			case "alternate_filter", "alternate_projection":
				require.Contains(t, out, "as e on e.id = r.id")
				require.Contains(t, out, "where e.id <=> 5")
				if tc.name == "alternate_projection" {
					require.Contains(t, out, "select r.id, e.id from")
				}
			}
		})
	}
}
