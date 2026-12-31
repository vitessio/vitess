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

package vreplication

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/bytes2"
	"vitess.io/vitess/go/mysql/collations"
	vjson "vitess.io/vitess/go/mysql/json"
	"vitess.io/vitess/go/sqlescape"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer/testenv"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"
)

type TestReplicatorPlan struct {
	VStreamFilter *binlogdatapb.Filter
	TargetTables  []string
	TablePlans    map[string]*TestTablePlan
}

type TestTablePlan struct {
	TargetName   string
	SendRule     string
	InsertFront  string   `json:",omitempty"`
	InsertValues string   `json:",omitempty"`
	InsertOnDup  string   `json:",omitempty"`
	Insert       string   `json:",omitempty"`
	Update       string   `json:",omitempty"`
	Delete       string   `json:",omitempty"`
	PKReferences []string `json:",omitempty"`
}

func TestBuildPlayerPlan(t *testing.T) {
	testcases := []struct {
		input  *binlogdatapb.Filter
		plan   *TestReplicatorPlan
		planpk *TestReplicatorPlan
		err    string
	}{{
		// Regular expression
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match: "/.*",
			}},
		},
		plan: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select * from t1",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t1": {
					TargetName: "t1",
					SendRule:   "t1",
				},
			},
		},
		planpk: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select * from t1",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t1": {
					TargetName: "t1",
					SendRule:   "t1",
				},
			},
		},
	}, {
		// Regular with keyrange
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "/.*",
				Filter: "-80",
			}},
		},
		plan: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select * from t1 where in_keyrange('-80')",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t1": {
					TargetName: "t1",
					SendRule:   "t1",
				},
			},
		},
		planpk: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select * from t1 where in_keyrange('-80')",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t1": {
					TargetName: "t1",
					SendRule:   "t1",
				},
			},
		},
	}, {
		// '*' expression
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select * from t2",
			}},
		},
		plan: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t2",
					Filter: "select * from t2",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t2": {
					TargetName: "t1",
					SendRule:   "t2",
				},
			},
		},
		planpk: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t2",
					Filter: "select * from t2",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t2": {
					TargetName: "t1",
					SendRule:   "t2",
				},
			},
		},
	}, {
		// Explicit columns
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select c1, c2 from t2",
			}},
		},
		plan: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t2",
					Filter: "select c1, c2 from t2",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t2": {
					TargetName:   "t1",
					SendRule:     "t2",
					PKReferences: []string{"c1"},
					InsertFront:  "insert into t1(c1,c2)",
					InsertValues: "(:a_c1,:a_c2)",
					Insert:       "insert into t1(c1,c2) values (:a_c1,:a_c2)",
					Update:       "update t1 set c2=:a_c2 where c1=:b_c1",
					Delete:       "delete from t1 where c1=:b_c1",
				},
			},
		},
		planpk: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t2",
					Filter: "select c1, c2, pk1, pk2 from t2",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t2": {
					TargetName:   "t1",
					SendRule:     "t2",
					PKReferences: []string{"c1", "pk1", "pk2"},
					InsertFront:  "insert into t1(c1,c2)",
					InsertValues: "(:a_c1,:a_c2)",
					Insert:       "insert into t1(c1,c2) select :a_c1, :a_c2 from dual where (:a_pk1,:a_pk2) <= (1,'aaa')",
					Update:       "update t1 set c2=:a_c2 where c1=:b_c1 and (:b_pk1,:b_pk2) <= (1,'aaa')",
					Delete:       "delete from t1 where c1=:b_c1 and (:b_pk1,:b_pk2) <= (1,'aaa')",
				},
			},
		},
	}, {
		// partial group by
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select c1, c2, c3 from t2 group by c3, c1",
			}},
		},
		plan: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t2",
					Filter: "select c1, c2, c3 from t2",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t2": {
					TargetName:   "t1",
					SendRule:     "t2",
					PKReferences: []string{"c1"},
					InsertFront:  "insert into t1(c1,c2,c3)",
					InsertValues: "(:a_c1,:a_c2,:a_c3)",
					InsertOnDup:  " on duplicate key update c2=values(c2)",
					Insert:       "insert into t1(c1,c2,c3) values (:a_c1,:a_c2,:a_c3) on duplicate key update c2=values(c2)",
					Update:       "update t1 set c2=:a_c2 where c1=:b_c1",
					Delete:       "update t1 set c2=null where c1=:b_c1",
				},
			},
		},
		planpk: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t2",
					Filter: "select c1, c2, c3, pk1, pk2 from t2",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t2": {
					TargetName:   "t1",
					SendRule:     "t2",
					PKReferences: []string{"c1", "pk1", "pk2"},
					InsertFront:  "insert into t1(c1,c2,c3)",
					InsertValues: "(:a_c1,:a_c2,:a_c3)",
					InsertOnDup:  " on duplicate key update c2=values(c2)",
					Insert:       "insert into t1(c1,c2,c3) select :a_c1, :a_c2, :a_c3 from dual where (:a_pk1,:a_pk2) <= (1,'aaa') on duplicate key update c2=values(c2)",
					Update:       "update t1 set c2=:a_c2 where c1=:b_c1 and (:b_pk1,:b_pk2) <= (1,'aaa')",
					Delete:       "update t1 set c2=null where c1=:b_c1 and (:b_pk1,:b_pk2) <= (1,'aaa')",
				},
			},
		},
	}, {
		// full group by
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select c1, c2, c3 from t2 group by c3, c1, c2",
			}},
		},
		plan: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t2",
					Filter: "select c1, c2, c3 from t2",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t2": {
					TargetName:   "t1",
					SendRule:     "t2",
					PKReferences: []string{"c1"},
					InsertFront:  "insert ignore into t1(c1,c2,c3)",
					InsertValues: "(:a_c1,:a_c2,:a_c3)",
					Insert:       "insert ignore into t1(c1,c2,c3) values (:a_c1,:a_c2,:a_c3)",
					Update:       "insert ignore into t1(c1,c2,c3) values (:a_c1,:a_c2,:a_c3)",
				},
			},
		},
		planpk: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t2",
					Filter: "select c1, c2, c3, pk1, pk2 from t2",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t2": {
					TargetName:   "t1",
					SendRule:     "t2",
					PKReferences: []string{"c1", "pk1", "pk2"},
					InsertFront:  "insert ignore into t1(c1,c2,c3)",
					InsertValues: "(:a_c1,:a_c2,:a_c3)",
					Insert:       "insert ignore into t1(c1,c2,c3) select :a_c1, :a_c2, :a_c3 from dual where (:a_pk1,:a_pk2) <= (1,'aaa')",
					Update:       "insert ignore into t1(c1,c2,c3) select :a_c1, :a_c2, :a_c3 from dual where (:a_pk1,:a_pk2) <= (1,'aaa')",
				},
			},
		},
	}, {
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select foo(a) as c1, foo(a, b) as c2, c c3 from t1",
			}},
		},
		plan: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select a, a, b, c from t1",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t1": {
					TargetName:   "t1",
					SendRule:     "t1",
					PKReferences: []string{"a"},
					InsertFront:  "insert into t1(c1,c2,c3)",
					InsertValues: "(foo(:a_a),foo(:a_a, :a_b),:a_c)",
					Insert:       "insert into t1(c1,c2,c3) values (foo(:a_a),foo(:a_a, :a_b),:a_c)",
					Update:       "update t1 set c2=foo(:a_a, :a_b), c3=:a_c where c1=(foo(:b_a))",
					Delete:       "delete from t1 where c1=(foo(:b_a))",
				},
			},
		},
		planpk: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select a, a, b, c, pk1, pk2 from t1",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t1": {
					TargetName:   "t1",
					SendRule:     "t1",
					PKReferences: []string{"a", "pk1", "pk2"},
					InsertFront:  "insert into t1(c1,c2,c3)",
					InsertValues: "(foo(:a_a),foo(:a_a, :a_b),:a_c)",
					Insert:       "insert into t1(c1,c2,c3) select foo(:a_a), foo(:a_a, :a_b), :a_c from dual where (:a_pk1,:a_pk2) <= (1,'aaa')",
					Update:       "update t1 set c2=foo(:a_a, :a_b), c3=:a_c where c1=(foo(:b_a)) and (:b_pk1,:b_pk2) <= (1,'aaa')",
					Delete:       "delete from t1 where c1=(foo(:b_a)) and (:b_pk1,:b_pk2) <= (1,'aaa')",
				},
			},
		},
	}, {
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select a + b as c1, c as c2 from t1",
			}},
		},
		plan: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select a, b, c from t1",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t1": {
					TargetName:   "t1",
					SendRule:     "t1",
					PKReferences: []string{"a", "b"},
					InsertFront:  "insert into t1(c1,c2)",
					InsertValues: "(:a_a + :a_b,:a_c)",
					Insert:       "insert into t1(c1,c2) values (:a_a + :a_b,:a_c)",
					Update:       "update t1 set c2=:a_c where c1=(:b_a + :b_b)",
					Delete:       "delete from t1 where c1=(:b_a + :b_b)",
				},
			},
		},
		planpk: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select a, b, c, pk1, pk2 from t1",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t1": {
					TargetName:   "t1",
					SendRule:     "t1",
					PKReferences: []string{"a", "b", "pk1", "pk2"},
					InsertFront:  "insert into t1(c1,c2)",
					InsertValues: "(:a_a + :a_b,:a_c)",
					Insert:       "insert into t1(c1,c2) select :a_a + :a_b, :a_c from dual where (:a_pk1,:a_pk2) <= (1,'aaa')",
					Update:       "update t1 set c2=:a_c where c1=(:b_a + :b_b) and (:b_pk1,:b_pk2) <= (1,'aaa')",
					Delete:       "delete from t1 where c1=(:b_a + :b_b) and (:b_pk1,:b_pk2) <= (1,'aaa')",
				},
			},
		},
	}, {
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select c1, convert(c using utf8mb4) as c2 from t1",
			}},
		},
		plan: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select c1, convert(c using utf8mb4) as c2 from t1",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t1": {
					TargetName:   "t1",
					SendRule:     "t1",
					PKReferences: []string{"c1"},
					InsertFront:  "insert into t1(c1,c2)",
					InsertValues: "(:a_c1,convert(:a_c using utf8mb4))",
					Insert:       "insert into t1(c1,c2) values (:a_c1,convert(:a_c using utf8mb4))",
					Update:       "update t1 set c2=convert(:a_c using utf8mb4) where c1=:b_c1",
					Delete:       "delete from t1 where c1=:b_c1",
				},
			},
		},
		planpk: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select c1, convert(c using utf8mb4) as c2, pk1, pk2 from t1",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t1": {
					TargetName:   "t1",
					SendRule:     "t1",
					PKReferences: []string{"c1", "pk1", "pk2"},
					InsertFront:  "insert into t1(c1,c2)",
					InsertValues: "(:a_c1,convert(:a_c using utf8mb4))",
					Insert:       "insert into t1(c1,c2) select :a_c1, convert(:a_c using utf8mb4) from dual where (:a_pk1,:a_pk2) <= (1,'aaa')",
					Update:       "update t1 set c2=convert(:a_c using utf8mb4) where c1=:b_c1 and (:b_pk1,:b_pk2) <= (1,'aaa')",
					Delete:       "delete from t1 where c1=:b_c1 and (:b_pk1,:b_pk2) <= (1,'aaa')",
				},
			},
		},
	}, {
		// Keywords as names.
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select c1, c2, `primary` from `primary`",
			}},
		},
		plan: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "primary",
					Filter: "select c1, c2, `primary` from `primary`",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"primary": {
					TargetName:   "t1",
					SendRule:     "primary",
					PKReferences: []string{"c1"},
					InsertFront:  "insert into t1(c1,c2,`primary`)",
					InsertValues: "(:a_c1,:a_c2,:a_primary)",
					Insert:       "insert into t1(c1,c2,`primary`) values (:a_c1,:a_c2,:a_primary)",
					Update:       "update t1 set c2=:a_c2, `primary`=:a_primary where c1=:b_c1",
					Delete:       "delete from t1 where c1=:b_c1",
				},
			},
		},
		planpk: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "primary",
					Filter: "select c1, c2, `primary`, pk1, pk2 from `primary`",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"primary": {
					TargetName:   "t1",
					SendRule:     "primary",
					PKReferences: []string{"c1", "pk1", "pk2"},
					InsertFront:  "insert into t1(c1,c2,`primary`)",
					InsertValues: "(:a_c1,:a_c2,:a_primary)",
					Insert:       "insert into t1(c1,c2,`primary`) select :a_c1, :a_c2, :a_primary from dual where (:a_pk1,:a_pk2) <= (1,'aaa')",
					Update:       "update t1 set c2=:a_c2, `primary`=:a_primary where c1=:b_c1 and (:b_pk1,:b_pk2) <= (1,'aaa')",
					Delete:       "delete from t1 where c1=:b_c1 and (:b_pk1,:b_pk2) <= (1,'aaa')",
				},
			},
		},
	}, {
		// keyspace_id
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select c1, c2, keyspace_id() ksid from t1",
			}},
		},
		plan: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select c1, c2, keyspace_id() from t1",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t1": {
					TargetName:   "t1",
					SendRule:     "t1",
					PKReferences: []string{"c1"},
					InsertFront:  "insert into t1(c1,c2,ksid)",
					InsertValues: "(:a_c1,:a_c2,:a_keyspace_id)",
					Insert:       "insert into t1(c1,c2,ksid) values (:a_c1,:a_c2,:a_keyspace_id)",
					Update:       "update t1 set c2=:a_c2, ksid=:a_keyspace_id where c1=:b_c1",
					Delete:       "delete from t1 where c1=:b_c1",
				},
			},
		},
		planpk: &TestReplicatorPlan{
			VStreamFilter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  "t1",
					Filter: "select c1, c2, keyspace_id(), pk1, pk2 from t1",
				}},
			},
			TargetTables: []string{"t1"},
			TablePlans: map[string]*TestTablePlan{
				"t1": {
					TargetName:   "t1",
					SendRule:     "t1",
					PKReferences: []string{"c1", "pk1", "pk2"},
					InsertFront:  "insert into t1(c1,c2,ksid)",
					InsertValues: "(:a_c1,:a_c2,:a_keyspace_id)",
					Insert:       "insert into t1(c1,c2,ksid) select :a_c1, :a_c2, :a_keyspace_id from dual where (:a_pk1,:a_pk2) <= (1,'aaa')",
					Update:       "update t1 set c2=:a_c2, ksid=:a_keyspace_id where c1=:b_c1 and (:b_pk1,:b_pk2) <= (1,'aaa')",
					Delete:       "delete from t1 where c1=:b_c1 and (:b_pk1,:b_pk2) <= (1,'aaa')",
				},
			},
		},
	}, {
		// syntax error
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "bad query",
			}},
		},
		err: "failed to build table replication plan for t1 table: syntax error at position 4 near 'bad' in query: bad query",
	}, {
		// not a select
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "update t1 set val = 1",
			}},
		},
		err: "failed to build table replication plan for t1 table: unsupported non-select statement in query: update t1 set val = 1",
	}, {
		// no distinct
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select distinct c1 from t1",
			}},
		},
		err: "failed to build table replication plan for t1 table: unsupported distinct clause in query: select distinct c1 from t1",
	}, {
		// no ',' join
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select * from t1, t2",
			}},
		},
		err: "failed to build table replication plan for t1 table: unsupported multi-table usage in query: select * from t1, t2",
	}, {
		// no FROM clause
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select 1",
			}},
		},
		err: "failed to build table replication plan for t1 table: unsupported select from dual in query: select 1",
	}, {
		// FROM DUAL (virtual dual, no real table)
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select 1 from dual",
			}},
		},
		err: "failed to build table replication plan for t1 table: unsupported select from dual in query: select 1 from dual",
	}, {
		// no join
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select * from t1 join t2",
			}},
		},
		err: "failed to build table replication plan for t1 table: unsupported from expression (*sqlparser.JoinTableExpr) in query: select * from t1 join t2",
	}, {
		// no subqueries
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select * from (select * from t2) as a",
			}},
		},
		err: "failed to build table replication plan for t1 table: unsupported from source (*sqlparser.DerivedTable) in query: select * from (select * from t2) as a",
	}, {
		// cannot combine '*' with other
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select *, c1 from t1",
			}},
		},
		err: "failed to build table replication plan for t1 table: unsupported mix of '*' and columns in query: select *, c1 from t1",
	}, {
		// cannot combine '*' with other (different code path)
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select c1, * from t1",
			}},
		},
		err: "failed to build table replication plan for t1 table: syntax error at position 13 in query: select c1, * from t1",
	}, {
		// no distinct in func
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select hour(distinct c1) as a from t1",
			}},
		},
		err: "failed to build table replication plan for t1 table: syntax error at position 21 near 'distinct' in query: select hour(distinct c1) as a from t1",
	}, {
		// funcs need alias
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select hour(c1) from t1",
			}},
		},
		err: "failed to build table replication plan for t1 table: expression needs an alias: hour(c1) in query: select hour(c1) from t1",
	}, {
		// only count(*)
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select count(c1) as c from t1",
			}},
		},
		err: "failed to build table replication plan for t1 table: only count(*) is supported: count(c1) in query: select count(c1) as c from t1",
	}, {
		// no sum(*)
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select sum(*) as c from t1",
			}},
		},
		err: "failed to build table replication plan for t1 table: syntax error at position 13 in query: select sum(*) as c from t1",
	}, {
		// sum should have only one argument
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select sum(a, b) as c from t1",
			}},
		},
		err: "failed to build table replication plan for t1 table: syntax error at position 14 in query: select sum(a, b) as c from t1",
	}, {
		// no complex expr in sum
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select sum(a + b) as c from t1",
			}},
		},
		err: "failed to build table replication plan for t1 table: unsupported non-column name in sum clause: sum(a + b) in query: select sum(a + b) as c from t1",
	}, {
		// no complex expr in group by
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select a from t1 group by a + 1",
			}},
		},
		err: "failed to build table replication plan for t1 table: unsupported non-column name or alias in group by clause: a + 1 in query: select a from t1 group by a + 1",
	}, {
		// group by does not reference alias
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select a as b from t1 group by a",
			}},
		},
		err: "failed to build table replication plan for t1 table: group by expression does not reference an alias in the select list: a in query: select a as b from t1 group by a",
	}, {
		// cannot group by aggr
		input: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select count(*) as a from t1 group by a",
			}},
		},
		err: "failed to build table replication plan for t1 table: group by expression is not allowed to reference an aggregate expression: a in query: select count(*) as a from t1 group by a",
	}}

	PrimaryKeyInfos := map[string][]*ColumnInfo{
		"t1": {&ColumnInfo{Name: "c1", IsPK: true}},
	}

	copyState := map[string]*sqltypes.Result{
		"t1": sqltypes.MakeTestResult(
			sqltypes.MakeTestFields(
				"pk1|pk2",
				"int64|varchar",
			),
			"1|aaa",
		),
	}

	vttablet.InitVReplicationConfigDefaults()
	for _, tcase := range testcases {
		vr := &vreplicator{
			workflowConfig: vttablet.DefaultVReplicationConfig,
		}
		plan, err := vr.buildReplicatorPlan(getSource(tcase.input), PrimaryKeyInfos, nil, binlogplayer.NewStats(), collations.MySQL8(), sqlparser.NewTestParser())
		gotErr := ""
		if err != nil {
			gotErr = err.Error()
		}
		require.Equal(t, tcase.err, gotErr, "Filter err(%v): %s, want %v", tcase.input, gotErr, tcase.err)
		gotPlan, _ := json.Marshal(plan)
		wantPlan, _ := json.Marshal(tcase.plan)
		require.Equal(t, string(wantPlan), string(gotPlan), "Filter(%v):\n%s, want\n%s", tcase.input, gotPlan, wantPlan)
		plan, err = vr.buildReplicatorPlan(getSource(tcase.input), PrimaryKeyInfos, copyState, binlogplayer.NewStats(), collations.MySQL8(), sqlparser.NewTestParser())
		if err != nil {
			continue
		}
		gotPlan, _ = json.Marshal(plan)
		wantPlan, _ = json.Marshal(tcase.planpk)
		require.Equal(t, string(wantPlan), string(gotPlan), "Filter(%v,copyState):\n%s, want\n%s", tcase.input, gotPlan, wantPlan)
	}
}

func getSource(filter *binlogdatapb.Filter) *binlogdatapb.BinlogSource {
	return &binlogdatapb.BinlogSource{Filter: filter}
}

func TestBuildPlayerPlanNoDup(t *testing.T) {
	PrimaryKeyInfos := map[string][]*ColumnInfo{
		"t1": {&ColumnInfo{Name: "c1"}},
		"t2": {&ColumnInfo{Name: "c2"}},
	}
	input := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t1",
			Filter: "select * from t",
		}, {
			Match:  "t2",
			Filter: "select * from t",
		}},
	}
	vr := &vreplicator{
		workflowConfig: vttablet.DefaultVReplicationConfig,
	}
	_, err := vr.buildReplicatorPlan(getSource(input), PrimaryKeyInfos, nil, binlogplayer.NewStats(), collations.MySQL8(), sqlparser.NewTestParser())
	want := "more than one target for source table t"
	assert.ErrorContainsf(t, err, want, "buildReplicatorPlan err: %v, must contain: %v", err, want)
}

func TestBuildPlayerPlanExclude(t *testing.T) {
	PrimaryKeyInfos := map[string][]*ColumnInfo{
		"t1": {&ColumnInfo{Name: "c1"}},
		"t2": {&ColumnInfo{Name: "c2"}},
	}
	input := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:  "t2",
			Filter: "exclude",
		}, {
			Match:  "/.*",
			Filter: "",
		}},
	}
	vr := &vreplicator{
		workflowConfig: vttablet.DefaultVReplicationConfig,
	}
	plan, err := vr.buildReplicatorPlan(getSource(input), PrimaryKeyInfos, nil, binlogplayer.NewStats(), collations.MySQL8(), sqlparser.NewTestParser())
	require.NoError(t, err)

	want := &TestReplicatorPlan{
		VStreamFilter: &binlogdatapb.Filter{
			Rules: []*binlogdatapb.Rule{{
				Match:  "t1",
				Filter: "select * from t1",
			}},
		},
		TargetTables: []string{"t1"},
		TablePlans: map[string]*TestTablePlan{
			"t1": {
				TargetName: "t1",
				SendRule:   "t1",
			},
		},
	}

	gotPlan, _ := json.Marshal(plan)
	wantPlan, _ := json.Marshal(want)
	assert.Equal(t, string(wantPlan), string(gotPlan))
}

// TestBuildPlayerPlanMultiDelete confirms that a bulk-delete (MultiDelete)
// plan is only built for insertNormal plans. Grouped plans -- as built for
// lookup vindex backfills and aggregating materializations -- must stay on
// the per-row path, where deletes are applied with the semantics chosen by
// generateDeleteStatement: a count-decrementing UPDATE for insertOnDup and a
// no-op for insertIgnore.
func TestBuildPlayerPlanMultiDelete(t *testing.T) {
	vttablet.InitVReplicationConfigDefaults()
	require.NotZero(t, vttablet.DefaultVReplicationConfig.ExperimentalFlags&vttablet.VReplicationExperimentalFlagVPlayerBatching,
		"this test requires VPlayer batching to be enabled in the default config")

	testcases := []struct {
		name            string
		table           string
		filter          string
		wantMultiDelete string
	}{{
		name:            "insertNormal builds a bulk delete",
		table:           "t1",
		filter:          "select c1, c2 from t1",
		wantMultiDelete: "delete /*+ INDEX(`t1`) */ from t1 where c1 in ::bulk_pks",
	}, {
		name:   "insertOnDup (partial group by) must not build a bulk delete",
		table:  "t1",
		filter: "select c1, count(*) as c2 from t1 group by c1",
	}, {
		name:   "insertIgnore (full group by) must not build a bulk delete",
		table:  "t1",
		filter: "select c1, c2 from t1 group by c1, c2",
	}, {
		name:   "table name that ends the hint's comment must not build a bulk delete",
		table:  "a*/b",
		filter: "select c1, c2 from `a*/b`",
	}}

	for _, tcase := range testcases {
		t.Run(tcase.name, func(t *testing.T) {
			input := &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{
					Match:  tcase.table,
					Filter: tcase.filter,
				}},
			}
			primaryKeyInfos := map[string][]*ColumnInfo{
				tcase.table: {&ColumnInfo{Name: "c1", IsPK: true}},
			}
			vr := &vreplicator{
				workflowConfig: vttablet.DefaultVReplicationConfig,
			}
			plan, err := vr.buildReplicatorPlan(getSource(input), primaryKeyInfos, nil, binlogplayer.NewStats(), collations.MySQL8(), sqlparser.NewTestParser())
			require.NoError(t, err)
			tplan := plan.TargetTables[tcase.table]
			require.NotNil(t, tplan)
			if tcase.wantMultiDelete == "" {
				require.Nil(t, tplan.MultiDelete)
			} else {
				require.NotNil(t, tplan.MultiDelete)
				require.Equal(t, tcase.wantMultiDelete, tplan.MultiDelete.Query)
			}
		})
	}
}

// TestBulkDeleteUsesKeyWithEmptyTableStats confirms that the bulk DELETE reads
// through the key when the target's saved InnoDB stats are empty.
func TestBulkDeleteUsesKeyWithEmptyTableStats(t *testing.T) {
	if !env.HasCapability(testenv.ServerCapabilityIndexOptimizerHint) {
		t.Skip("the INDEX optimizer hint requires MySQL 8.0.20 or later")
	}

	testcases := []struct {
		name                   string
		table                  string
		definition             string
		colInfos               []*ColumnInfo
		targetUniqueKeyColumns string
		wantKey                string
	}{{
		name:       "primary key",
		table:      "bulk_delete_pk",
		definition: "id varchar(36) not null, v int, primary key (id)",
		colInfos:   []*ColumnInfo{{Name: "id", IsPK: true}, {Name: "v"}},
		wantKey:    "PRIMARY",
	}, {
		name:       "unique key standing in for a missing primary key",
		table:      "bulk_delete_pke",
		definition: "id varchar(36) not null, v int, unique key uk_id (id)",
		colInfos:   []*ColumnInfo{{Name: "id", IsPK: true}, {Name: "v"}},
		wantKey:    "uk_id",
	}, {
		name:                   "unique key chosen over the primary key",
		table:                  "bulk_delete_uk",
		definition:             "pk int not null auto_increment, id varchar(36) not null, v int, primary key (pk), unique key uk_id (id)",
		colInfos:               []*ColumnInfo{{Name: "pk", IsPK: true}, {Name: "id"}, {Name: "v"}},
		targetUniqueKeyColumns: "id",
		wantKey:                "uk_id",
	}, {
		name:       "table named after an optimizer hint keyword",
		table:      "bnl",
		definition: "id varchar(36) not null, v int, primary key (id)",
		colInfos:   []*ColumnInfo{{Name: "id", IsPK: true}, {Name: "v"}},
		wantKey:    "PRIMARY",
	}}

	for _, tcase := range testcases {
		t.Run(tcase.name, func(t *testing.T) {
			createTableWithEmptyStats(t, tcase.table, tcase.definition, 1000)
			tplan := buildBulkDeletePlan(t, tcase.table, tcase.colInfos, tcase.targetUniqueKeyColumns)

			qr := execOnTarget(t, "explain format=traditional "+bulkDeleteQuery(t, tplan, 10))
			explained := qr.Named().Row()
			assert.Equal(t, "range", explained.AsString("type", ""))
			assert.Equal(t, tcase.wantKey, explained.AsString("key", ""))
		})
	}
}

// buildBulkDeletePlan returns the batching plan of a filter that copies id and v
// from table, and requires that it has a bulk DELETE.
func buildBulkDeletePlan(t *testing.T, table string, colInfos []*ColumnInfo, targetUniqueKeyColumns string) *TablePlan {
	t.Helper()

	workflowConfig := vttablet.GetDefaultVReplicationConfig()
	workflowConfig.ExperimentalFlags |= vttablet.VReplicationExperimentalFlagVPlayerBatching

	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match:                  table,
			Filter:                 "select id, v from " + sqlescape.EscapeID(table),
			TargetUniqueKeyColumns: targetUniqueKeyColumns,
		}},
	}
	vr := &vreplicator{workflowConfig: workflowConfig}
	plan, err := vr.buildReplicatorPlan(getSource(filter), map[string][]*ColumnInfo{table: colInfos}, nil,
		binlogplayer.NewStats(), collations.MySQL8(), sqlparser.NewTestParser())
	require.NoError(t, err)

	tplan := plan.TargetTables[table]
	require.NotNil(t, tplan)
	require.NotNil(t, tplan.MultiDelete)
	return tplan
}

// createTableWithEmptyStats creates a STATS_AUTO_RECALC=0 table with rowCount
// rows and flushes it to reload its empty saved stats.
func createTableWithEmptyStats(t *testing.T, table, definition string, rowCount int) {
	t.Helper()

	values := make([]string, 0, rowCount)
	for i := 1; i <= rowCount; i++ {
		values = append(values, fmt.Sprintf("('%036d', %d)", i, i))
	}

	qualified := vrepldb + "." + sqlescape.EscapeID(table)
	execStatements(t, []string{
		fmt.Sprintf("create table %s (%s) stats_auto_recalc=0", qualified, definition),
		fmt.Sprintf("insert into %s (id, v) values %s", qualified, strings.Join(values, ", ")),
		"flush tables " + qualified,
	})
	t.Cleanup(func() {
		// Drop with a live context. t.Context() is canceled before cleanups run.
		ctx := context.WithoutCancel(t.Context())
		assert.NoError(t, env.Mysqld.ExecuteSuperQuery(ctx, "drop table "+qualified))
		deleteMockTable(vrepldb, table)
	})

	qr, err := env.Mysqld.FetchSuperQuery(t.Context(), fmt.Sprintf(
		"select n_rows from mysql.innodb_table_stats where database_name = '%s' and table_name = '%s'", vrepldb, table))
	require.NoError(t, err)
	require.Len(t, qr.Rows, 1)
	require.Equal(t, "0", qr.Rows[0][0].ToString(), "saved stats of %s must be empty", table)
}

// bulkDeleteQuery returns the plan's bulk DELETE for the first idCount ids.
func bulkDeleteQuery(t *testing.T, tplan *TablePlan, idCount int) string {
	t.Helper()

	ids := make([]sqltypes.Value, 0, idCount)
	for i := 1; i <= idCount; i++ {
		ids = append(ids, sqltypes.NewVarChar(fmt.Sprintf("%036d", i)))
	}
	pksBV, err := sqltypes.BuildBindVariable(ids)
	require.NoError(t, err)
	query, err := tplan.MultiDelete.GenerateQuery(map[string]*querypb.BindVariable{"bulk_pks": pksBV}, nil)
	require.NoError(t, err)
	return query
}

// execOnTarget runs query on the vreplication target database.
func execOnTarget(t *testing.T, query string) *sqltypes.Result {
	t.Helper()

	dbClient := &realDBClient{nolog: true}
	require.NoError(t, dbClient.Connect())
	t.Cleanup(dbClient.Close)

	qr, err := dbClient.ExecuteFetch(query, 10)
	require.NoError(t, err)
	return qr
}

func TestAppendFromRow(t *testing.T) {
	testCases := []struct {
		name    string
		tp      *TablePlan
		row     *querypb.Row
		want    string
		wantErr string
	}{
		{
			name: "simple",
			tp: &TablePlan{
				BulkInsertValues: sqlparser.BuildParsedQuery("values (%a, %a, %a)",
					":c1", ":c2", ":c3",
				),
				Fields: []*querypb.Field{
					{Name: "c1", Type: querypb.Type_INT32},
					{Name: "c2", Type: querypb.Type_INT32},
					{Name: "c3", Type: querypb.Type_INT32},
				},
			},
			row: sqltypes.RowToProto3(
				[]sqltypes.Value{
					sqltypes.NewInt64(1),
					sqltypes.NewInt64(2),
					sqltypes.NewInt64(3),
				},
			),
			want: "values (1, 2, 3)",
		},
		{
			name: "too few fields",
			tp: &TablePlan{
				BulkInsertValues: sqlparser.BuildParsedQuery("values (%a, %a, %a)",
					":c1", ":c2", ":c3",
				),
				Fields: []*querypb.Field{
					{Name: "c1", Type: querypb.Type_INT32},
					{Name: "c2", Type: querypb.Type_INT32},
				},
			},
			wantErr: "wrong number of fields: got 2 fields for 3 bind locations",
		},
		{
			name: "skip half",
			tp: &TablePlan{
				BulkInsertValues: sqlparser.BuildParsedQuery("values (%a, %a, %a, %a)",
					":c1", ":c2", ":c4", ":c8",
				),
				Fields: []*querypb.Field{
					{Name: "c1", Type: querypb.Type_INT32},
					{Name: "c2", Type: querypb.Type_INT32},
					{Name: "c3", Type: querypb.Type_INT32},
					{Name: "c4", Type: querypb.Type_INT32},
					{Name: "c5", Type: querypb.Type_INT32},
					{Name: "c6", Type: querypb.Type_INT32},
					{Name: "c7", Type: querypb.Type_INT32},
					{Name: "c8", Type: querypb.Type_INT32},
				},
				FieldsToSkip: map[string]bool{
					"c3": true,
					"c5": true,
					"c6": true,
					"c7": true,
				},
			},
			row: sqltypes.RowToProto3(
				[]sqltypes.Value{
					sqltypes.NewInt64(1),
					sqltypes.NewInt64(2),
					sqltypes.NewInt64(3),
					sqltypes.NewInt64(4),
					sqltypes.NewInt64(5),
					sqltypes.NewInt64(6),
					sqltypes.NewInt64(7),
					sqltypes.NewInt64(8),
				},
			),
			want: "values (1, 2, 4, 8)",
		},
		{
			name: "skip all but one",
			tp: &TablePlan{
				BulkInsertValues: sqlparser.BuildParsedQuery("values (%a)",
					":c4",
				),
				Fields: []*querypb.Field{
					{Name: "c1", Type: querypb.Type_INT32},
					{Name: "c2", Type: querypb.Type_INT32},
					{Name: "c3", Type: querypb.Type_INT32},
					{Name: "c4", Type: querypb.Type_INT32},
					{Name: "c5", Type: querypb.Type_INT32},
					{Name: "c6", Type: querypb.Type_INT32},
					{Name: "c7", Type: querypb.Type_INT32},
					{Name: "c8", Type: querypb.Type_INT32},
				},
				FieldsToSkip: map[string]bool{
					"c1": true,
					"c2": true,
					"c3": true,
					"c5": true,
					"c6": true,
					"c7": true,
					"c8": true,
				},
			},
			row: sqltypes.RowToProto3(
				[]sqltypes.Value{
					sqltypes.NewInt64(1),
					sqltypes.NewInt64(2),
					sqltypes.NewInt64(3),
					sqltypes.NewInt64(4),
					sqltypes.NewInt64(5),
					sqltypes.NewInt64(6),
					sqltypes.NewInt64(7),
					sqltypes.NewInt64(8),
				},
			),
			want: "values (4)",
		},
		{
			// The copy path validates the row before slicing its values, so a
			// short row fails with a terminal error instead of a panic.
			// TestValidateRowImage covers the individual malformed shapes.
			name: "malformed row is rejected before its values are read",
			tp: &TablePlan{
				TargetName: "t",
				BulkInsertValues: sqlparser.BuildParsedQuery("values (%a, %a, %a)",
					":c1", ":c2", ":c3",
				),
				Fields: []*querypb.Field{
					{Name: "c1", Type: querypb.Type_INT32},
					{Name: "c2", Type: querypb.Type_INT32},
					{Name: "c3", Type: querypb.Type_INT32},
				},
			},
			row: sqltypes.RowToProto3(
				[]sqltypes.Value{
					sqltypes.NewInt64(1),
				},
			),
			wantErr: "vreplication: copy row for table t is malformed (1 values, expected 3)",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			bb := &bytes2.Buffer{}
			err := tc.tp.appendFromRow(bb, tc.row)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.want, bb.String())
			}
		})
	}
}

func TestApplyBulkInsertMaxQuerySize(t *testing.T) {
	tp := &TablePlan{
		BulkInsertFront: sqlparser.BuildParsedQuery("insert into t(c1, c2)"),
		BulkInsertValues: sqlparser.BuildParsedQuery("(%a, %a)",
			":c1", ":c2",
		),
		Fields: []*querypb.Field{
			{Name: "c1", Type: querypb.Type_INT32},
			{Name: "c2", Type: querypb.Type_VARCHAR},
		},
		FieldsToSkip: map[string]bool{},
	}

	makeRow := func(id int, val string) *querypb.Row {
		return sqltypes.RowToProto3([]sqltypes.Value{
			sqltypes.NewInt64(int64(id)),
			sqltypes.NewVarChar(val),
		})
	}

	t.Run("no limit", func(t *testing.T) {
		rows := []*querypb.Row{makeRow(1, "a"), makeRow(2, "b"), makeRow(3, "c")}
		var executed []string
		buf := &bytes2.Buffer{}
		_, err := tp.applyBulkInsert(buf, rows, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 0)
		require.NoError(t, err)
		require.Len(t, executed, 1)
		assert.Equal(t, "insert into t(c1, c2) values (1, 'a'), (2, 'b'), (3, 'c')", executed[0])
	})

	t.Run("split after second row", func(t *testing.T) {
		rows := []*querypb.Row{makeRow(1, "a"), makeRow(2, "b"), makeRow(3, "c")}
		var executed []string
		buf := &bytes2.Buffer{}
		// Set limit small enough that 3 rows exceed it but 2 rows don't.
		// "insert into t(c1, c2) values (1, 'a'), (2, 'b')" = 51 chars
		_, err := tp.applyBulkInsert(buf, rows, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 55)
		require.NoError(t, err)
		require.Len(t, executed, 2)
		assert.Equal(t, "insert into t(c1, c2) values (1, 'a'), (2, 'b')", executed[0])
		assert.Equal(t, "insert into t(c1, c2) values (3, 'c')", executed[1])
	})

	t.Run("split accounts for on duplicate key suffix", func(t *testing.T) {
		tpWithOnDup := *tp
		tpWithOnDup.BulkInsertOnDup = sqlparser.BuildParsedQuery(" on duplicate key update c2=values(c2)")

		rows := []*querypb.Row{makeRow(1, "a"), makeRow(2, "b")}
		var executed []string
		buf := &bytes2.Buffer{}
		// Two rows fit without the suffix, but exceed this limit once the ON DUPLICATE
		// KEY UPDATE clause is appended. One row plus the suffix still fits.
		_, err := tpWithOnDup.applyBulkInsert(buf, rows, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 82)
		require.NoError(t, err)
		require.Len(t, executed, 2)
		assert.Equal(t, "insert into t(c1, c2) values (1, 'a') on duplicate key update c2=values(c2)", executed[0])
		assert.Equal(t, "insert into t(c1, c2) values (2, 'b') on duplicate key update c2=values(c2)", executed[1])
	})

	t.Run("single row exceeds limit", func(t *testing.T) {
		longVal := strings.Repeat("x", 100)
		rows := []*querypb.Row{makeRow(1, longVal)}
		var executed []string
		buf := &bytes2.Buffer{}
		_, err := tp.applyBulkInsert(buf, rows, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 10) // Very small limit — single row exceeds it
		require.NoError(t, err)
		require.Len(t, executed, 1, "single row must still execute even if it exceeds maxQuerySize")
	})

	t.Run("rows affected accumulated", func(t *testing.T) {
		rows := []*querypb.Row{makeRow(1, "a"), makeRow(2, "b"), makeRow(3, "c")}
		buf := &bytes2.Buffer{}
		result, err := tp.applyBulkInsert(buf, rows, func(sql string) (*sqltypes.Result, error) {
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 40) // Force each row into its own statement
		require.NoError(t, err)
		assert.Equal(t, uint64(3), result.RowsAffected)
	})

	t.Run("ignores skipped JSON columns when enforcing limit", func(t *testing.T) {
		jsonTP := &TablePlan{
			BulkInsertFront: sqlparser.BuildParsedQuery("insert into t(j1)"),
			BulkInsertValues: sqlparser.BuildParsedQuery("(%a)",
				":j1",
			),
			Fields: []*querypb.Field{
				{Name: "j1", Type: querypb.Type_JSON},
				{Name: "j2_generated", Type: querypb.Type_JSON},
			},
			FieldsToSkip: map[string]bool{
				"j2_generated": true,
			},
			WorkflowConfig: &vttablet.VReplicationConfig{MaxRowJSONBytes: 32},
		}
		visibleJSON := []byte(`{"ok":true}`)
		skippedJSON := []byte(`{"big":"` + strings.Repeat("x", 128) + `"}`)
		row := &querypb.Row{
			Lengths: []int64{int64(len(visibleJSON)), int64(len(skippedJSON))},
			Values:  append(append([]byte{}, visibleJSON...), skippedJSON...),
		}

		var executed []string
		_, err := jsonTP.applyBulkInsert(&bytes2.Buffer{}, []*querypb.Row{row}, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 0)
		require.NoError(t, err)
		require.Len(t, executed, 1)
		assert.Contains(t, executed[0], "insert into t(j1) values")
	})
}

func TestApplyBulkInsertChangesMaxQuerySize(t *testing.T) {
	tp := &TablePlan{
		BulkInsertFront: sqlparser.BuildParsedQuery("insert into t(c1, c2)"),
		BulkInsertValues: sqlparser.BuildParsedQuery("(%a, %a)",
			":a_c1", ":a_c2",
		),
		BulkInsertOnDup: sqlparser.BuildParsedQuery(" on duplicate key update c2=values(c2)"),
		Fields: []*querypb.Field{
			{Name: "c1", Type: querypb.Type_INT32},
			{Name: "c2", Type: querypb.Type_VARCHAR},
		},
		FieldsToSkip:     map[string]bool{},
		TablePlanBuilder: &tablePlanBuilder{stats: binlogplayer.NewStats()},
	}

	makeRowInsert := func(id int, val string) *binlogdatapb.RowChange {
		return &binlogdatapb.RowChange{
			After: sqltypes.RowToProto3([]sqltypes.Value{
				sqltypes.NewInt64(int64(id)),
				sqltypes.NewVarChar(val),
			}),
		}
	}

	t.Run("split accounts for on duplicate key suffix", func(t *testing.T) {
		rowInserts := []*binlogdatapb.RowChange{
			makeRowInsert(1, "a"),
			makeRowInsert(2, "b"),
		}
		expectedFirst := "insert into t(c1, c2) values (1, 'a') on duplicate key update c2=values(c2)"
		expectedSecond := "insert into t(c1, c2) values (2, 'b') on duplicate key update c2=values(c2)"
		var executed []string
		_, err := tp.applyBulkInsertChanges(rowInserts, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, int64(len(expectedFirst)))
		require.NoError(t, err)
		require.Len(t, executed, 2)
		assert.Equal(t, expectedFirst, executed[0])
		assert.Equal(t, expectedSecond, executed[1])
	})

	t.Run("single row exceeds limit", func(t *testing.T) {
		longVal := strings.Repeat("x", 100)
		rowInserts := []*binlogdatapb.RowChange{makeRowInsert(1, longVal)}
		expected := "insert into t(c1, c2) values (1, '" + longVal + "') on duplicate key update c2=values(c2)"
		var executed []string
		_, err := tp.applyBulkInsertChanges(rowInserts, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 10)
		require.NoError(t, err)
		require.Len(t, executed, 1, "single row must still execute even if it exceeds maxQuerySize")
		assert.Equal(t, expected, executed[0])
	})

	t.Run("enforces max row JSON bytes", func(t *testing.T) {
		jsonTP := &TablePlan{
			BulkInsertFront: sqlparser.BuildParsedQuery("insert into t(j)"),
			BulkInsertValues: sqlparser.BuildParsedQuery("(%a)",
				":a_j",
			),
			Fields: []*querypb.Field{
				{Name: "j", Type: querypb.Type_JSON},
			},
			FieldsToSkip:     map[string]bool{},
			TablePlanBuilder: &tablePlanBuilder{stats: binlogplayer.NewStats()},
			WorkflowConfig:   &vttablet.VReplicationConfig{MaxRowJSONBytes: 16},
		}
		rowInserts := []*binlogdatapb.RowChange{{
			After: sqltypes.RowToProto3([]sqltypes.Value{
				sqltypes.MakeTrusted(querypb.Type_JSON, []byte(`{"big":"`+strings.Repeat("x", 32)+`"}`)),
			}),
		}}

		_, err := jsonTP.applyBulkInsertChanges(rowInserts, func(sql string) (*sqltypes.Result, error) {
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 0)
		require.ErrorContains(t, err, "vreplication: row JSON payload")
	})

	t.Run("skips generated JSON columns before marshalling", func(t *testing.T) {
		jsonTP := &TablePlan{
			BulkInsertFront: sqlparser.BuildParsedQuery("insert into t(j)"),
			BulkInsertValues: sqlparser.BuildParsedQuery("(%a)",
				":a_j",
			),
			Fields: []*querypb.Field{
				{Name: "j", Type: querypb.Type_JSON},
				{Name: "j_generated", Type: querypb.Type_JSON},
			},
			FieldsToSkip: map[string]bool{
				"j_generated": true,
			},
			TablePlanBuilder: &tablePlanBuilder{stats: binlogplayer.NewStats()},
			WorkflowConfig:   &vttablet.VReplicationConfig{MaxRowJSONBytes: 32},
		}
		rowInserts := []*binlogdatapb.RowChange{{
			After: sqltypes.RowToProto3([]sqltypes.Value{
				sqltypes.MakeTrusted(querypb.Type_JSON, []byte(`{"ok":true}`)),
				sqltypes.MakeTrusted(querypb.Type_JSON, []byte(`not-json`)),
			}),
		}}

		var executed []string
		_, err := jsonTP.applyBulkInsertChanges(rowInserts, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 0)
		require.NoError(t, err)
		require.Len(t, executed, 1)
		assert.Contains(t, executed[0], "insert into t(j) values")
		assert.NotContains(t, executed[0], "not-json")
	})
}

func TestApplyBulkDeleteChanges(t *testing.T) {
	newTablePlan := func() *TablePlan {
		return &TablePlan{
			TargetName:  "t",
			MultiDelete: sqlparser.BuildParsedQuery("delete from t where id in %a", "::bulk_pks"),
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT64},
				{Name: "v", Type: querypb.Type_VARCHAR},
			},
			PKIndices: []bool{true, false},
			TablePlanBuilder: &tablePlanBuilder{
				pkCols: []*colExpr{{}},
				stats:  binlogplayer.NewStats(),
			},
		}
	}
	makeRowDelete := func(id int64, v string) *binlogdatapb.RowChange {
		return &binlogdatapb.RowChange{
			Before: sqltypes.RowToProto3([]sqltypes.Value{
				sqltypes.NewInt64(id),
				sqltypes.NewVarChar(v),
			}),
		}
	}

	t.Run("happy path batches into single query", func(t *testing.T) {
		tp := newTablePlan()
		rowDeletes := []*binlogdatapb.RowChange{
			makeRowDelete(1, "a"),
			makeRowDelete(2, "b"),
		}
		var executed []string
		_, err := tp.applyBulkDeleteChanges(rowDeletes, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 1024)
		require.NoError(t, err)
		require.Len(t, executed, 1)
		assert.Equal(t, "delete from t where id in (1, 2)", executed[0])
	})

	t.Run("malformed Before image is rejected before MakeRowTrusted", func(t *testing.T) {
		// A Before image with fewer values than the table has fields used to
		// make vals[pkIndex] index out of range once the PK column sat past
		// the short row's end. TestValidateRowImage covers the individual
		// malformed shapes; this pins that the bulk-delete path validates.
		tp := newTablePlan()
		tp.PKIndices = []bool{false, true}
		rowDeletes := []*binlogdatapb.RowChange{{
			Before: sqltypes.RowToProto3([]sqltypes.Value{
				sqltypes.NewInt64(1),
			}),
		}}
		var executed []string
		_, err := tp.applyBulkDeleteChanges(rowDeletes, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 1024)
		require.ErrorContains(t, err, "Before image of bulk-delete change for table t is malformed (1 values, expected 2)")
		assert.True(t, isUnrecoverableError(err), "malformed row image must be terminal")
		require.Empty(t, executed)
	})

	t.Run("insert-shaped change returns an error instead of panicking", func(t *testing.T) {
		// A change with no Before image (an insert) riding in a bulk-delete
		// event used to panic with a nil pointer dereference in MakeRowTrusted,
		// killing the entire vttablet process.
		tp := newTablePlan()
		rowChanges := []*binlogdatapb.RowChange{
			makeRowDelete(1, "a"),
			{After: sqltypes.RowToProto3([]sqltypes.Value{
				sqltypes.NewInt64(2),
				sqltypes.NewVarChar("b"),
			})},
		}
		var executed []string
		_, err := tp.applyBulkDeleteChanges(rowChanges, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 1024)
		require.ErrorContains(t, err, "not delete-shaped")
		assert.True(t, isUnrecoverableError(err), "error must be terminal")
		assert.Empty(t, executed)
	})

	t.Run("update-shaped change returns an error instead of being applied as a delete", func(t *testing.T) {
		// A change with both images (an update) riding in a bulk-delete event
		// passes a nil-Before check and is silently applied as a DELETE,
		// discarding its After image. The guard must require the exact
		// delete shape: Before image only.
		tp := newTablePlan()
		rowChanges := []*binlogdatapb.RowChange{
			makeRowDelete(1, "a"),
			{
				Before: sqltypes.RowToProto3([]sqltypes.Value{
					sqltypes.NewInt64(2),
					sqltypes.NewVarChar("b"),
				}),
				After: sqltypes.RowToProto3([]sqltypes.Value{
					sqltypes.NewInt64(2),
					sqltypes.NewVarChar("c"),
				}),
			},
		}
		var executed []string
		_, err := tp.applyBulkDeleteChanges(rowChanges, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 1024)
		require.ErrorContains(t, err, "not delete-shaped")
		assert.True(t, isUnrecoverableError(err), "error must be terminal")
		assert.Empty(t, executed)
	})

	t.Run("empty Before image returns an error instead of panicking", func(t *testing.T) {
		// The malformed shape from issue #20360: a Before image that is
		// present but has no column values. MakeRowTrusted returns an empty
		// row and vals[pkIndex] used to panic with index out of range.
		tp := newTablePlan()
		rowChanges := []*binlogdatapb.RowChange{
			makeRowDelete(1, "a"),
			{Before: &querypb.Row{}},
		}
		var executed []string
		_, err := tp.applyBulkDeleteChanges(rowChanges, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 1024)
		require.ErrorContains(t, err, "not delete-shaped")
		assert.True(t, isUnrecoverableError(err), "error must be terminal")
		assert.Empty(t, executed)
	})

	t.Run("nil change returns an error instead of panicking", func(t *testing.T) {
		tp := newTablePlan()
		rowChanges := []*binlogdatapb.RowChange{
			makeRowDelete(1, "a"),
			nil,
		}
		var executed []string
		_, err := tp.applyBulkDeleteChanges(rowChanges, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 1024)
		require.ErrorContains(t, err, "not delete-shaped")
		assert.True(t, isUnrecoverableError(err), "error must be terminal")
		assert.Empty(t, executed)
	})
}

// TestApplyBulkInsertChangesMalformedRowImage confirms that the bulk-insert
// path validates a change's After image before MakeRowTrusted indexes it, so
// a short image fails with a terminal error instead of a panic.
// TestValidateRowImage covers the individual malformed shapes.
func TestApplyBulkInsertChangesMalformedRowImage(t *testing.T) {
	tp := &TablePlan{
		TargetName:      "t",
		BulkInsertFront: sqlparser.BuildParsedQuery("insert into t(c1, c2)"),
		BulkInsertValues: sqlparser.BuildParsedQuery("(%a, %a)",
			":a_c1", ":a_c2",
		),
		Fields: []*querypb.Field{
			{Name: "c1", Type: querypb.Type_INT32},
			{Name: "c2", Type: querypb.Type_VARCHAR},
		},
		FieldsToSkip:     map[string]bool{},
		TablePlanBuilder: &tablePlanBuilder{stats: binlogplayer.NewStats()},
	}
	rowChanges := []*binlogdatapb.RowChange{
		{After: sqltypes.RowToProto3([]sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewVarChar("a")})},
		{After: sqltypes.RowToProto3([]sqltypes.Value{sqltypes.NewInt64(2)})},
	}
	var executed []string
	_, err := tp.applyBulkInsertChanges(rowChanges, func(sql string) (*sqltypes.Result, error) {
		executed = append(executed, sql)
		return &sqltypes.Result{RowsAffected: 1}, nil
	}, 1024)
	require.ErrorContains(t, err, "After image of bulk-insert change for table t is malformed (1 values, expected 2)")
	assert.True(t, isUnrecoverableError(err), "malformed row image must be terminal")
	assert.Empty(t, executed)
}

func TestApplyBulkInsertChangesMixedShapes(t *testing.T) {
	tp := &TablePlan{
		TargetName:      "t",
		BulkInsertFront: sqlparser.BuildParsedQuery("insert into t(c1, c2)"),
		BulkInsertValues: sqlparser.BuildParsedQuery("(%a, %a)",
			":a_c1", ":a_c2",
		),
		Fields: []*querypb.Field{
			{Name: "c1", Type: querypb.Type_INT32},
			{Name: "c2", Type: querypb.Type_VARCHAR},
		},
		FieldsToSkip:     map[string]bool{},
		TablePlanBuilder: &tablePlanBuilder{stats: binlogplayer.NewStats()},
	}
	makeRow := func(id int, val string) *querypb.Row {
		return sqltypes.RowToProto3([]sqltypes.Value{
			sqltypes.NewInt64(int64(id)),
			sqltypes.NewVarChar(val),
		})
	}

	t.Run("delete-shaped change returns an error instead of panicking", func(t *testing.T) {
		// A change with no After image (a delete) riding in a bulk-insert
		// event used to panic with a nil pointer dereference in MakeRowTrusted,
		// killing the entire vttablet process. This is what a mixed row event
		// produced by a sharding-key update crossing an in_keyrange filter
		// boundary looks like by the time it reaches the bulk-insert path.
		rowChanges := []*binlogdatapb.RowChange{
			{After: makeRow(1, "a")},
			{Before: makeRow(2, "b")},
		}
		var executed []string
		_, err := tp.applyBulkInsertChanges(rowChanges, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 1024)
		require.ErrorContains(t, err, "not insert-shaped")
		assert.True(t, isUnrecoverableError(err), "error must be terminal")
		assert.Empty(t, executed)
	})

	t.Run("update-shaped change returns an error instead of being applied as an insert", func(t *testing.T) {
		// A change with both images (an update) riding in a bulk-insert event
		// passes a nil-After check and is silently applied as an INSERT,
		// discarding its Before image. The guard must require the exact
		// insert shape: After image only.
		rowChanges := []*binlogdatapb.RowChange{
			{After: makeRow(1, "a")},
			{Before: makeRow(2, "b"), After: makeRow(2, "c")},
		}
		var executed []string
		_, err := tp.applyBulkInsertChanges(rowChanges, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 1024)
		require.ErrorContains(t, err, "not insert-shaped")
		assert.True(t, isUnrecoverableError(err), "error must be terminal")
		assert.Empty(t, executed)
	})

	t.Run("empty After image returns an error instead of panicking", func(t *testing.T) {
		// Mirror of the #20360 shape on the insert side: an After image that
		// is present but has no column values used to panic with index out of
		// range when the field loop indexed the empty row.
		rowChanges := []*binlogdatapb.RowChange{
			{After: makeRow(1, "a")},
			{After: &querypb.Row{}},
		}
		var executed []string
		_, err := tp.applyBulkInsertChanges(rowChanges, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 1024)
		require.ErrorContains(t, err, "not insert-shaped")
		assert.True(t, isUnrecoverableError(err), "error must be terminal")
		assert.Empty(t, executed)
	})

	t.Run("nil change returns an error instead of panicking", func(t *testing.T) {
		rowChanges := []*binlogdatapb.RowChange{
			{After: makeRow(1, "a")},
			nil,
		}
		var executed []string
		_, err := tp.applyBulkInsertChanges(rowChanges, func(sql string) (*sqltypes.Result, error) {
			executed = append(executed, sql)
			return &sqltypes.Result{RowsAffected: 1}, nil
		}, 1024)
		require.ErrorContains(t, err, "not insert-shaped")
		assert.True(t, isUnrecoverableError(err), "error must be terminal")
		assert.Empty(t, executed)
	})
}

func TestMarshalJSONForSQL(t *testing.T) {
	testCases := []struct {
		name  string
		input string
	}{
		{
			name:  "small object",
			input: `{"key": "value"}`,
		},
		{
			name:  "small array",
			input: `[1, 2, 3]`,
		},
		{
			name:  "large value uses streaming path",
			input: `[` + strings.Repeat(`"test",`, 200000) + `"end"]`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result, err := vjson.MarshalSQLValue([]byte(tc.input))
			require.NoError(t, err)

			sql := result.RawStr()
			// Both tree and streaming paths produce JSON_ARRAY/JSON_OBJECT format.
			assert.True(t, strings.HasPrefix(sql, "JSON_ARRAY(") || strings.HasPrefix(sql, "JSON_OBJECT("),
				"expected JSON_ARRAY or JSON_OBJECT prefix, got: %.80s...", sql)
		})
	}
}

func TestMarshalJSONForSQLCorrectness(t *testing.T) {
	testCases := []struct {
		name     string
		input    string
		contains string
	}{
		{name: "object", input: `{"key": "value", "num": 42}`, contains: "JSON_OBJECT("},
		{name: "array of ints", input: `[1, 2, 3, 930701976723823]`, contains: "JSON_ARRAY("},
		{name: "nested", input: `{"a": [1, {"b": true}], "c": null}`, contains: "JSON_OBJECT("},
		{name: "special chars", input: `{"bs": "back\\slash", "q": "it's a \"test\""}`, contains: "JSON_OBJECT("},
		{name: "unicode", input: `{"emoji": "hello \u0041"}`, contains: "JSON_OBJECT("},
		{name: "empty object", input: `{}`, contains: "JSON_OBJECT()"},
		{name: "empty array", input: `[]`, contains: "JSON_ARRAY()"},
		{name: "boolean", input: `true`, contains: "true"},
		{name: "null", input: `null`, contains: "null"},
		{name: "number", input: `42`, contains: "42"},
		{name: "string", input: `"hello world"`, contains: "hello world"},
		{name: "large integer (original bug #8686)", input: `{"keywordSourceId": 930701976723823}`, contains: "930701976723823"},
		{name: "control escapes", input: `{"cr": "a\rb", "newline": "a\nb", "tab": "a\tb"}`, contains: "JSON_OBJECT("},
		{name: "solidus escape", input: `{"path": "a\/b"}`, contains: "JSON_OBJECT("},
		{name: "surrogate pair", input: `{"emoji": "\uD83D\uDE00"}`, contains: "JSON_OBJECT("},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result, err := vjson.MarshalSQLValue([]byte(tc.input))
			require.NoError(t, err)
			assert.Contains(t, result.RawStr(), tc.contains)
		})
	}

	// Verify the specific bug from issue #8686: large integers must not
	// be converted to scientific notation.
	t.Run("large integer preserved", func(t *testing.T) {
		raw := []byte(`{"keywordSourceId": 930701976723823}`)
		result, err := vjson.MarshalSQLValue(raw)
		require.NoError(t, err)
		assert.Contains(t, result.RawStr(), "930701976723823")
		assert.NotContains(t, result.RawStr(), "e+")
	})
}

func TestAppendFromRowLargeJSON(t *testing.T) {
	largeJSON := `[` + strings.Repeat(`12345678,`, 150000) + `0]`

	tp := &TablePlan{
		BulkInsertValues: sqlparser.BuildParsedQuery("(%a)",
			":c1",
		),
		Fields: []*querypb.Field{
			{Name: "c1", Type: querypb.Type_JSON},
		},
		FieldsToSkip: map[string]bool{},
	}

	row := sqltypes.RowToProto3([]sqltypes.Value{
		sqltypes.MakeTrusted(querypb.Type_JSON, []byte(largeJSON)),
	})

	buf := &bytes2.Buffer{}
	err := tp.appendFromRow(buf, row)
	require.NoError(t, err)
	result := buf.String()
	// The streaming path produces JSON_ARRAY format, same as the tree encoding.
	assert.Contains(t, result, "JSON_ARRAY(")
}

func TestAppendFromRowSmallJSON(t *testing.T) {
	// Verify that small JSON values use the tree encoding (JSON_OBJECT/JSON_ARRAY).
	tp := &TablePlan{
		BulkInsertValues: sqlparser.BuildParsedQuery("(%a)",
			":c1",
		),
		Fields: []*querypb.Field{
			{Name: "c1", Type: querypb.Type_JSON},
		},
		FieldsToSkip: map[string]bool{},
	}

	row := sqltypes.RowToProto3([]sqltypes.Value{
		sqltypes.MakeTrusted(querypb.Type_JSON, []byte(`{"key": "value"}`)),
	})

	buf := &bytes2.Buffer{}
	err := tp.appendFromRow(buf, row)
	require.NoError(t, err)
	result := buf.String()
	assert.Contains(t, result, "JSON_OBJECT(")
}

func BenchmarkMarshalJSONForSQL(b *testing.B) {
	raw := []byte(`[` + strings.Repeat(`12345678,`, 150000) + `0]`)
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for i := 0; i < b.N; i++ {
		result, err := vjson.MarshalSQLValue(raw)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Raw()) == 0 {
			b.Fatal("marshalJSONForSQL returned empty SQL")
		}
	}
}

func TestCheckJSONRowSize(t *testing.T) {
	newTablePlan := func(fields []*querypb.Field) *TablePlan {
		return &TablePlan{
			TargetName: "mytable",
			Fields:     fields,
		}
	}

	jsonField := func(name string) *querypb.Field {
		return &querypb.Field{Name: name, Type: querypb.Type_JSON}
	}
	intField := func(name string) *querypb.Field {
		return &querypb.Field{Name: name, Type: querypb.Type_INT64}
	}
	// makeRow builds a *querypb.Row from per-column byte slices. A nil slice
	// encodes a SQL NULL (Lengths[i] = -1).
	makeRow := func(cols ...[]byte) *querypb.Row {
		row := &querypb.Row{}
		for _, c := range cols {
			if c == nil {
				row.Lengths = append(row.Lengths, -1)
				continue
			}
			row.Lengths = append(row.Lengths, int64(len(c)))
			row.Values = append(row.Values, c...)
		}
		return row
	}

	t.Run("disabled when limit is zero", func(t *testing.T) {
		tp := newTablePlan([]*querypb.Field{jsonField("j")})
		row := makeRow([]byte(`{"key":"` + strings.Repeat("x", 1_000_000) + `"}`))
		require.NoError(t, tp.checkJSONRowSize(row, 0))
	})

	t.Run("disabled when limit is negative", func(t *testing.T) {
		tp := newTablePlan([]*querypb.Field{jsonField("j")})
		row := makeRow([]byte(`{"key":"` + strings.Repeat("x", 1_000_000) + `"}`))
		require.NoError(t, tp.checkJSONRowSize(row, -1))
	})

	t.Run("nil row is a no-op", func(t *testing.T) {
		tp := newTablePlan([]*querypb.Field{jsonField("j")})
		require.NoError(t, tp.checkJSONRowSize(nil, 100))
	})

	t.Run("no JSON columns is a no-op", func(t *testing.T) {
		tp := newTablePlan([]*querypb.Field{intField("id")})
		row := makeRow([]byte("42"))
		require.NoError(t, tp.checkJSONRowSize(row, 100))
	})

	t.Run("empty row is a no-op", func(t *testing.T) {
		tp := newTablePlan([]*querypb.Field{jsonField("j")})
		require.NoError(t, tp.checkJSONRowSize(makeRow(), 100))
	})

	t.Run("NULL JSON column is a no-op", func(t *testing.T) {
		tp := newTablePlan([]*querypb.Field{jsonField("j")})
		require.NoError(t, tp.checkJSONRowSize(makeRow(nil), 10))
	})

	t.Run("under limit passes", func(t *testing.T) {
		tp := newTablePlan([]*querypb.Field{jsonField("j")})
		row := makeRow([]byte(`{"k":"v"}`))
		require.NoError(t, tp.checkJSONRowSize(row, 1000))
	})

	t.Run("exactly at limit passes", func(t *testing.T) {
		payload := []byte(`{"k":"v"}`)
		tp := newTablePlan([]*querypb.Field{jsonField("j")})
		row := makeRow(payload)
		require.NoError(t, tp.checkJSONRowSize(row, int64(len(payload))))
	})

	t.Run("over limit returns error", func(t *testing.T) {
		tp := newTablePlan([]*querypb.Field{jsonField("j")})
		row := makeRow([]byte(`{"key":"value"}`))
		err := tp.checkJSONRowSize(row, 5)
		require.ErrorContains(t, err, "vreplication: row JSON payload")
		require.ErrorContains(t, err, "vreplication-max-row-json-bytes=5")
		require.ErrorContains(t, err, "table=mytable")
		require.ErrorContains(t, err, "largest_json_column=j")
	})

	t.Run("multi-column sum triggers error", func(t *testing.T) {
		tp := newTablePlan([]*querypb.Field{jsonField("j1"), jsonField("j2")})
		row := makeRow([]byte(`{"a":"bb"}`), []byte(`{"c":"dd"}`))
		// each is ~10 bytes; limit 15 should fail on their sum
		err := tp.checkJSONRowSize(row, 15)
		require.ErrorContains(t, err, "vreplication: row JSON payload")
	})

	t.Run("multi-column under limit passes", func(t *testing.T) {
		tp := newTablePlan([]*querypb.Field{jsonField("j1"), jsonField("j2")})
		row := makeRow([]byte(`{"a":"b"}`), []byte(`{"c":"d"}`))
		require.NoError(t, tp.checkJSONRowSize(row, 1000))
	})

	t.Run("non-JSON columns not counted", func(t *testing.T) {
		tp := newTablePlan([]*querypb.Field{intField("id"), jsonField("j"), intField("ts")})
		// Only j (9 bytes) counted; id and ts are ints.
		row := makeRow([]byte("1"), []byte(`{"k":"v"}`), []byte("99"))
		require.NoError(t, tp.checkJSONRowSize(row, 10))
		err := tp.checkJSONRowSize(row, 8)
		require.ErrorContains(t, err, "vreplication: row JSON payload")
	})
}

// TestValidateRowImage covers every malformed row shape that validateRowImage
// rejects with a terminal error, and the well-formed shapes it must accept:
// -1 for an omitted value and 0 for an empty one.
func TestValidateRowImage(t *testing.T) {
	tp := &TablePlan{
		TargetName: "t",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "v", Type: querypb.Type_VARCHAR},
		},
	}

	testCases := []struct {
		name    string
		row     *querypb.Row
		wantErr string
	}{{
		name: "well-formed row",
		row:  sqltypes.RowToProto3([]sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewVarChar("a")}),
	}, {
		name: "well-formed row with an omitted and an empty value",
		row:  &querypb.Row{Lengths: []int64{-1, 0}},
	}, {
		name:    "fewer values than fields",
		row:     sqltypes.RowToProto3([]sqltypes.Value{sqltypes.NewInt64(1)}),
		wantErr: "row for table t is malformed (1 values, expected 2)",
	}, {
		name:    "more values than fields",
		row:     sqltypes.RowToProto3([]sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewVarChar("a"), sqltypes.NewVarChar("extra")}),
		wantErr: "row for table t is malformed (3 values, expected 2)",
	}, {
		// Only -1 denotes an omitted value. The readers treat any negative
		// length as NULL, so a corrupted PK length would have produced
		// "where id in (null)" and silently left the target row in place.
		name:    "negative length other than -1",
		row:     &querypb.Row{Lengths: []int64{-2, 1}, Values: []byte("a")},
		wantErr: "row for table t is malformed (invalid length -2 at column 0)",
	}, {
		// A Values buffer shorter than the declared lengths used to make
		// MakeRowTrusted slice out of range.
		name:    "Values buffer shorter than the lengths",
		row:     &querypb.Row{Lengths: []int64{1, 3}, Values: []byte("1a")},
		wantErr: "row for table t is malformed (length 3 at column 1 exceeds the 1 bytes remaining)",
	}, {
		// Two lengths that would overflow an int64 sum must be caught by the
		// per-column check against the remaining buffer, not slip through a
		// wrapped total.
		name:    "lengths that overflow when summed",
		row:     &querypb.Row{Lengths: []int64{math.MaxInt64, math.MaxInt64}, Values: []byte("1")},
		wantErr: "row for table t is malformed (length 9223372036854775807 at column 0 exceeds the 1 bytes remaining)",
	}, {
		// Values must be exactly the concatenation of the declared lengths. A
		// length that under-declares a value leaves trailing bytes and would
		// have made MakeRowTrusted return shifted, truncated values.
		name:    "trailing bytes after the declared lengths",
		row:     &querypb.Row{Lengths: []int64{1, 1}, Values: []byte("1ab")},
		wantErr: "row for table t is malformed (1 trailing bytes after the declared lengths)",
	}}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tp.validateRowImage(tc.row, "row")
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
			assert.True(t, isUnrecoverableError(err), "malformed row image must be terminal")
		})
	}
}

// TestApplyChangeMalformedRowImages confirms that the per-change apply path
// validates both the Before and the After image before MakeRowTrusted indexes
// them, so a short image fails with a terminal error instead of a panic.
// TestValidateRowImage covers the individual malformed shapes.
func TestApplyChangeMalformedRowImages(t *testing.T) {
	newTablePlan := func() *TablePlan {
		return &TablePlan{
			TargetName: "t",
			Insert:     sqlparser.BuildParsedQuery("insert into t(id, v) values (%a, %a)", ":a_id", ":a_v"),
			Delete:     sqlparser.BuildParsedQuery("delete from t where id=%a", ":b_id"),
			Fields: []*querypb.Field{
				{Name: "id", Type: querypb.Type_INT64},
				{Name: "v", Type: querypb.Type_VARCHAR},
			},
			PKReferences:   []string{"id"},
			WorkflowConfig: &vttablet.VReplicationConfig{},
		}
	}
	shortRow := sqltypes.RowToProto3([]sqltypes.Value{sqltypes.NewInt64(1)})

	testCases := []struct {
		name      string
		rowChange *binlogdatapb.RowChange
		wantErr   string
	}{{
		name:      "short Before image",
		rowChange: &binlogdatapb.RowChange{Before: shortRow},
		wantErr:   "Before image of change for table t is malformed (1 values, expected 2)",
	}, {
		name:      "short After image",
		rowChange: &binlogdatapb.RowChange{After: shortRow},
		wantErr:   "After image of change for table t is malformed (1 values, expected 2)",
	}}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var executed []string
			_, err := newTablePlan().applyChange(tc.rowChange, func(sql string) (*sqltypes.Result, error) {
				executed = append(executed, sql)
				return &sqltypes.Result{RowsAffected: 1}, nil
			})
			require.ErrorContains(t, err, tc.wantErr)
			assert.True(t, isUnrecoverableError(err), "malformed row image must be terminal")
			require.Empty(t, executed)
		})
	}
}

func TestApplyChangeChecksEffectiveJSONSizeForPartialDeleteInsert(t *testing.T) {
	beforeJSON := []byte(`{"big":"` + strings.Repeat("x", 64) + `"}`)
	tp := &TablePlan{
		TargetName: "t",
		Insert: sqlparser.BuildParsedQuery("insert into t(id, j) values (%a, %a)",
			":a_id", ":a_j",
		),
		Delete: sqlparser.BuildParsedQuery("delete from t where id=%a",
			":b_id",
		),
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "j", Type: querypb.Type_JSON},
		},
		PKReferences:   []string{"id"},
		WorkflowConfig: &vttablet.VReplicationConfig{MaxRowJSONBytes: 16},
	}
	rowChange := &binlogdatapb.RowChange{
		Before: &querypb.Row{
			Lengths: []int64{1, int64(len(beforeJSON))},
			Values:  append([]byte("1"), beforeJSON...),
		},
		After: &querypb.Row{
			Lengths: []int64{1, 0},
			Values:  []byte("2"),
		},
		DataColumns: &binlogdatapb.RowChange_Bitmap{
			Count: 2,
			Cols:  []byte{0x03},
		},
		JsonPartialValues: &binlogdatapb.RowChange_Bitmap{
			Count: 1,
			Cols:  []byte{0x01},
		},
	}

	var executed []string
	_, err := tp.applyChange(rowChange, func(sql string) (*sqltypes.Result, error) {
		executed = append(executed, sql)
		return &sqltypes.Result{RowsAffected: 1}, nil
	})
	require.ErrorContains(t, err, "vreplication: row JSON payload")
	require.Empty(t, executed)
}

func TestApplyChangeIgnoresSkippedJSONColumnsWhenCheckingUpdateLimit(t *testing.T) {
	skippedJSON := []byte(`{"big":"` + strings.Repeat("x", 64) + `"}`)
	tp := &TablePlan{
		TargetName: "t",
		Update: sqlparser.BuildParsedQuery("update t set v=%a where id=%a",
			":a_v", ":b_id",
		),
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "v", Type: querypb.Type_VARCHAR},
			{Name: "j_generated", Type: querypb.Type_JSON},
		},
		FieldsToSkip: map[string]bool{
			"j_generated": true,
		},
		PKReferences:   []string{"id"},
		WorkflowConfig: &vttablet.VReplicationConfig{MaxRowJSONBytes: 16},
	}
	rowChange := &binlogdatapb.RowChange{
		Before: &querypb.Row{
			Lengths: []int64{1, 3, int64(len(skippedJSON))},
			Values:  append([]byte("1old"), skippedJSON...),
		},
		After: &querypb.Row{
			Lengths: []int64{1, 3, int64(len(skippedJSON))},
			Values:  append([]byte("1new"), skippedJSON...),
		},
	}

	var executed []string
	_, err := tp.applyChange(rowChange, func(sql string) (*sqltypes.Result, error) {
		executed = append(executed, sql)
		return &sqltypes.Result{RowsAffected: 1}, nil
	})
	require.NoError(t, err)
	require.Len(t, executed, 1)
	assert.Equal(t, "update t set v='new' where id=1", executed[0])
}

func TestApplyChangeSkipsMarshallingGeneratedJSONColumns(t *testing.T) {
	// The skipped column's bytes are intentionally not valid JSON:
	// vjson.MarshalSQLValue errors on this input, so if bindAfterJSONFieldVals
	// wastefully marshals a FieldsToSkip column, applyChange returns that
	// error. A passing test proves we bypass the marshal for skipped fields.
	skippedInvalid := []byte(`not-json`)
	validJSON := []byte(`{"ok":true}`)
	tp := &TablePlan{
		TargetName: "t",
		Insert: sqlparser.BuildParsedQuery("insert into t(id, j) values (%a, %a)",
			":a_id", ":a_j",
		),
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "j_gen", Type: querypb.Type_JSON},
			{Name: "j", Type: querypb.Type_JSON},
		},
		FieldsToSkip: map[string]bool{
			"j_gen": true,
		},
		PKReferences:   []string{"id"},
		WorkflowConfig: &vttablet.VReplicationConfig{MaxRowJSONBytes: 0},
	}
	rowChange := &binlogdatapb.RowChange{
		After: &querypb.Row{
			Lengths: []int64{1, int64(len(skippedInvalid)), int64(len(validJSON))},
			Values:  append(append([]byte("1"), skippedInvalid...), validJSON...),
		},
	}

	var executed []string
	_, err := tp.applyChange(rowChange, func(sql string) (*sqltypes.Result, error) {
		executed = append(executed, sql)
		return &sqltypes.Result{RowsAffected: 1}, nil
	})
	require.NoError(t, err)
	require.Len(t, executed, 1)
	assert.Contains(t, executed[0], "JSON_OBJECT(")
	assert.NotContains(t, executed[0], "not-json")
}

func TestApplyChangePartialRebuildSkipsGeneratedJSONColumns(t *testing.T) {
	// Exercises the DELETE+INSERT partial-rebuild loop. The skipped generated
	// JSON column has its partial bit set AND an empty AFTER diff, which
	// routes into the "marshal the BEFORE value" branch. The BEFORE bytes
	// are intentionally not valid JSON, so vjson.MarshalSQLValue errors if
	// called. A passing test proves the rebuild loop skips the column
	// instead of wastefully marshalling it — and keeps jsonIndex aligned
	// so the non-skipped JSON column's partial bit is read correctly.
	skippedInvalidBefore := []byte(`not-json`)
	validBeforeJSON := []byte(`{"k":"before"}`)
	validAfterJSON := []byte(`{"k":"after"}`)

	beforeVals := append([]byte("1"), skippedInvalidBefore...)
	beforeVals = append(beforeVals, validBeforeJSON...)
	afterVals := append([]byte("2"), validAfterJSON...)

	tp := &TablePlan{
		TargetName: "t",
		Insert: sqlparser.BuildParsedQuery("insert into t(id, j) values (%a, %a)",
			":a_id", ":a_j",
		),
		Delete: sqlparser.BuildParsedQuery("delete from t where id=%a",
			":b_id",
		),
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "j_gen", Type: querypb.Type_JSON},
			{Name: "j", Type: querypb.Type_JSON},
		},
		FieldsToSkip: map[string]bool{
			"j_gen": true,
		},
		PKReferences:   []string{"id"},
		WorkflowConfig: &vttablet.VReplicationConfig{MaxRowJSONBytes: 0},
	}
	rowChange := &binlogdatapb.RowChange{
		Before: &querypb.Row{
			Lengths: []int64{1, int64(len(skippedInvalidBefore)), int64(len(validBeforeJSON))},
			Values:  beforeVals,
		},
		After: &querypb.Row{
			// j_gen has an empty AFTER diff ("column not updated").
			Lengths: []int64{1, 0, int64(len(validAfterJSON))},
			Values:  afterVals,
		},
		DataColumns: &binlogdatapb.RowChange_Bitmap{
			Count: 3,
			Cols:  []byte{0x07},
		},
		JsonPartialValues: &binlogdatapb.RowChange_Bitmap{
			Count: 2,
			// j_gen is partial (bit 0); j is not (bit 1 unset).
			Cols: []byte{0x01},
		},
	}

	var executed []string
	_, err := tp.applyChange(rowChange, func(sql string) (*sqltypes.Result, error) {
		executed = append(executed, sql)
		return &sqltypes.Result{RowsAffected: 1}, nil
	})
	require.NoError(t, err)
	require.Len(t, executed, 2)
	assert.Equal(t, "delete from t where id=1", executed[0])
	assert.Contains(t, executed[1], "insert into t(id, j) values (2,")
	assert.Contains(t, executed[1], "JSON_OBJECT(")
	assert.NotContains(t, executed[1], "not-json")
}

func TestApplyChangeChecksPartialJSONDiffSizeForDeleteInsert(t *testing.T) {
	beforeJSON := []byte(`{"small":"x"}`)
	diff := []byte(`JSON_INSERT(%s, _utf8mb4'$.big', CAST(JSON_QUOTE(_utf8mb4'` + strings.Repeat("x", 64) + `') as JSON))`)
	tp := &TablePlan{
		TargetName: "t",
		Insert: sqlparser.BuildParsedQuery("insert into t(id, j) values (%a, %a)",
			":a_id", ":a_j",
		),
		Delete: sqlparser.BuildParsedQuery("delete from t where id=%a",
			":b_id",
		),
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "j", Type: querypb.Type_JSON},
		},
		PKReferences:   []string{"id"},
		WorkflowConfig: &vttablet.VReplicationConfig{MaxRowJSONBytes: 16},
	}
	rowChange := &binlogdatapb.RowChange{
		Before: &querypb.Row{
			Lengths: []int64{1, int64(len(beforeJSON))},
			Values:  append([]byte("1"), beforeJSON...),
		},
		After: &querypb.Row{
			Lengths: []int64{1, int64(len(diff))},
			Values:  append([]byte("2"), diff...),
		},
		DataColumns: &binlogdatapb.RowChange_Bitmap{
			Count: 2,
			Cols:  []byte{0x03},
		},
		JsonPartialValues: &binlogdatapb.RowChange_Bitmap{
			Count: 1,
			Cols:  []byte{0x01},
		},
	}

	var executed []string
	_, err := tp.applyChange(rowChange, func(sql string) (*sqltypes.Result, error) {
		executed = append(executed, sql)
		return &sqltypes.Result{RowsAffected: 1}, nil
	})
	require.ErrorContains(t, err, "vreplication: row JSON payload")
	require.Empty(t, executed)
}

// TestPartialJSONBaseColumn checks which column's document a partial JSON
// diff is applied to: the target column that copies the streamed field, which
// can be named differently when the filter renames columns.
func TestPartialJSONBaseColumn(t *testing.T) {
	parse := func(sql string) sqlparser.Expr {
		expr, err := sqlparser.NewTestParser().ParseExpr(sql)
		require.NoError(t, err)
		return expr
	}
	swapped := &tablePlanBuilder{colExprs: []*colExpr{
		{colName: sqlparser.NewIdentifierCI("id"), expr: sqlparser.NewColName("id")},
		{colName: sqlparser.NewIdentifierCI("a"), expr: sqlparser.NewColName("b")},
		{colName: sqlparser.NewIdentifierCI("b"), expr: sqlparser.NewColName("a")},
	}}
	for _, tc := range []struct {
		name  string
		tpb   *tablePlanBuilder
		field string
		want  string
	}{
		{name: "renamed", tpb: swapped, field: "b", want: "a"},
		{name: "renamed, field in another case", tpb: swapped, field: "B", want: "a"},
		{name: "renamed by Online DDL", tpb: &tablePlanBuilder{colExprs: []*colExpr{
			{colName: sqlparser.NewIdentifierCI("c"), expr: parse("convert(a using utf8mb4)")},
		}}, field: "a", want: "c"},
		{name: "converted to another character set", tpb: &tablePlanBuilder{colExprs: []*colExpr{
			{colName: sqlparser.NewIdentifierCI("a"), expr: sqlparser.NewColName("a")},
			{colName: sqlparser.NewIdentifierCI("c"), expr: parse("convert(a using ascii)")},
		}}, field: "a", want: "a"},
		{name: "copied twice, the copy assigned last", tpb: &tablePlanBuilder{colExprs: []*colExpr{
			{colName: sqlparser.NewIdentifierCI("a"), expr: sqlparser.NewColName("a")},
			{colName: sqlparser.NewIdentifierCI("c"), expr: sqlparser.NewColName("a")},
		}}, field: "a", want: "c"},
		{name: "copied twice, the source's name last", tpb: &tablePlanBuilder{colExprs: []*colExpr{
			{colName: sqlparser.NewIdentifierCI("c"), expr: sqlparser.NewColName("a")},
			{colName: sqlparser.NewIdentifierCI("a"), expr: sqlparser.NewColName("a")},
		}}, field: "a", want: "a"},
		{name: "a copy the UPDATE doesn't assign", tpb: &tablePlanBuilder{colExprs: []*colExpr{
			{colName: sqlparser.NewIdentifierCI("c"), expr: sqlparser.NewColName("a")},
			{colName: sqlparser.NewIdentifierCI("g"), expr: sqlparser.NewColName("a"), isGenerated: true},
		}}, field: "a", want: "c"},
		{name: "used only by columns the UPDATE doesn't assign", tpb: &tablePlanBuilder{colExprs: []*colExpr{
			{colName: sqlparser.NewIdentifierCI("id"), expr: sqlparser.NewColName("id"), isPK: true},
			{colName: sqlparser.NewIdentifierCI("total"), expr: sqlparser.NewColName("a"), operation: opSum, isGrouped: true},
			{colName: sqlparser.NewIdentifierCI("g"), expr: parse("json_length(a)"), isGenerated: true},
		}}, field: "a", want: "a"},
		{name: "transformed in place", tpb: &tablePlanBuilder{colExprs: []*colExpr{
			{colName: sqlparser.NewIdentifierCI("A"), expr: parse("json_remove(a, '$.secret')")},
		}}, field: "a", want: "a"},
		{name: "not used at all", tpb: &tablePlanBuilder{colExprs: []*colExpr{
			{colName: sqlparser.NewIdentifierCI("c"), expr: sqlparser.NewColName("b")},
		}}, field: "a", want: "a"},
		{name: "no table plan builder", field: "b", want: "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tp := &TablePlan{TablePlanBuilder: tc.tpb}
			base, err := tp.partialJSONBaseColumn(&querypb.Field{Name: tc.field, Type: querypb.Type_JSON})
			require.NoError(t, err)
			require.Equal(t, tc.want, base)
		})
	}

	// Without a copy, the diff would be applied to a target column that holds
	// something else, such as the target's b, which copies the source's a.
	tp := &TablePlan{TargetName: "t", TablePlanBuilder: &tablePlanBuilder{colExprs: []*colExpr{
		{colName: sqlparser.NewIdentifierCI("n"), expr: parse("json_length(b)")},
		{colName: sqlparser.NewIdentifierCI("b"), expr: sqlparser.NewColName("a")},
	}}}
	_, err := tp.partialJSONBaseColumn(&querypb.Field{Name: "b", Type: querypb.Type_JSON})
	require.ErrorContains(t, err, "cannot apply the partial JSON value of column b to table t: no target column copies it")

	// Without a target column with the field's name, there is nothing the diff
	// could be applied to.
	tp = &TablePlan{TargetName: "t", TablePlanBuilder: &tablePlanBuilder{colExprs: []*colExpr{
		{colName: sqlparser.NewIdentifierCI("n"), expr: parse("json_length(a)")},
	}}}
	_, err = tp.partialJSONBaseColumn(&querypb.Field{Name: "a", Type: querypb.Type_JSON})
	require.ErrorContains(t, err, "cannot apply the partial JSON value of column a to table t: no target column copies it")

	// A conversion to another character set can change the document, so it
	// isn't a copy.
	tp = &TablePlan{TargetName: "t", TablePlanBuilder: &tablePlanBuilder{colExprs: []*colExpr{
		{colName: sqlparser.NewIdentifierCI("c"), expr: parse("convert(a using ascii)")},
	}}}
	_, err = tp.partialJSONBaseColumn(&querypb.Field{Name: "a", Type: querypb.Type_JSON})
	require.ErrorContains(t, err, "cannot apply the partial JSON value of column a to table t: no target column copies it")
}

// TestApplyChangePartialJSONWithoutPrimaryKey tests a partial JSON update to a
// target without a primary key. Every column is then part of the key, so the
// change is applied as a DELETE and an INSERT that applies the diff to the
// BEFORE value, and no target column has to be looked up as the diff's base.
func TestApplyChangePartialJSONWithoutPrimaryKey(t *testing.T) {
	beforeJSON := []byte(`["x", 2, 3]`)
	diff := []byte(`JSON_REMOVE(%s, _utf8mb4'$[1]')`)
	tp := &TablePlan{
		TargetName: "t",
		TablePlanBuilder: &tablePlanBuilder{colExprs: []*colExpr{
			{colName: sqlparser.NewIdentifierCI("id"), expr: sqlparser.NewColName("id"), isPK: true},
			{colName: sqlparser.NewIdentifierCI("c"), expr: sqlparser.NewColName("a"), isPK: true},
		}},
		Insert: sqlparser.BuildParsedQuery("insert into t(id, c) values (%a, %a)",
			":a_id", ":a_a",
		),
		Delete: sqlparser.BuildParsedQuery("delete from t where id=%a",
			":b_id",
		),
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "a", Type: querypb.Type_JSON},
		},
		PKReferences:   []string{"id", "a"},
		WorkflowConfig: &vttablet.VReplicationConfig{},
	}
	rowChange := &binlogdatapb.RowChange{
		Before: &querypb.Row{
			Lengths: []int64{1, int64(len(beforeJSON))},
			Values:  append([]byte("1"), beforeJSON...),
		},
		After: &querypb.Row{
			Lengths: []int64{1, int64(len(diff))},
			Values:  append([]byte("1"), diff...),
		},
		DataColumns: &binlogdatapb.RowChange_Bitmap{
			Count: 2,
			Cols:  []byte{0x03},
		},
		JsonPartialValues: &binlogdatapb.RowChange_Bitmap{
			Count: 1,
			Cols:  []byte{0x01},
		},
	}

	var executed []string
	_, err := tp.applyChange(rowChange, func(sql string) (*sqltypes.Result, error) {
		executed = append(executed, sql)
		return &sqltypes.Result{RowsAffected: 1}, nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{
		"delete from t where id=1",
		`insert into t(id, c) values (1, JSON_REMOVE(_utf8mb4'["x", 2, 3]', _utf8mb4'$[1]'))`,
	}, executed)
}

func TestApplyChangeChecksJSONSizeBeforeMarshalling(t *testing.T) {
	raw := []byte(`{"big":"` + strings.Repeat("x", 64))
	tp := &TablePlan{
		TargetName: "t",
		Insert: sqlparser.BuildParsedQuery("insert into t(j) values (%a)",
			":a_j",
		),
		Fields: []*querypb.Field{
			{Name: "j", Type: querypb.Type_JSON},
		},
		FieldsToSkip:   map[string]bool{},
		WorkflowConfig: &vttablet.VReplicationConfig{MaxRowJSONBytes: 16},
	}
	rowChange := &binlogdatapb.RowChange{
		After: &querypb.Row{
			Lengths: []int64{int64(len(raw))},
			Values:  raw,
		},
	}

	_, err := tp.applyChange(rowChange, func(sql string) (*sqltypes.Result, error) {
		require.Failf(t, "executor should not be called", "unexpected SQL: %s", sql)
		return nil, nil
	})
	require.ErrorContains(t, err, "vreplication: row JSON payload")
	require.ErrorContains(t, err, "largest_json_column=j")
}

func TestApplyChangeFailsFastForLargeExistingJSONWithTinyPartialUpdate(t *testing.T) {
	beforeJSON := []byte(`{"big":"` + strings.Repeat("x", 1<<20) + `"}`)
	diff := []byte(`JSON_INSERT(%s, _utf8mb4'$.small', CAST(1 as JSON))`)
	idCol := &colExpr{
		colName: sqlparser.NewIdentifierCI("id"),
		colType: querypb.Type_INT64,
		expr: &sqlparser.ColName{
			Name: sqlparser.NewIdentifierCI("id"),
		},
		references: map[string]bool{"id": true},
		isPK:       true,
	}
	jsonCol := &colExpr{
		colName: sqlparser.NewIdentifierCI("j"),
		colType: querypb.Type_JSON,
		expr: &sqlparser.ColName{
			Name: sqlparser.NewIdentifierCI("j"),
		},
		references: map[string]bool{"j": true},
	}
	stats := binlogplayer.NewStats()
	tp := &TablePlan{
		TargetName: "t",
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "j", Type: querypb.Type_JSON},
		},
		FieldsToSkip:   map[string]bool{},
		PKReferences:   []string{"id"},
		Stats:          stats,
		PartialUpdates: map[string]*sqlparser.ParsedQuery{},
		TablePlanBuilder: &tablePlanBuilder{
			name:     sqlparser.NewIdentifierCS("t"),
			colExprs: []*colExpr{idCol, jsonCol},
			pkCols:   []*colExpr{idCol},
			stats:    stats,
		},
		WorkflowConfig: &vttablet.VReplicationConfig{MaxRowJSONBytes: int64(len(diff) + 1)},
	}
	rowChange := &binlogdatapb.RowChange{
		Before: sqltypes.RowToProto3([]sqltypes.Value{
			sqltypes.NewInt64(1),
			sqltypes.MakeTrusted(querypb.Type_JSON, beforeJSON),
		}),
		After: sqltypes.RowToProto3([]sqltypes.Value{
			sqltypes.NewInt64(1),
			sqltypes.MakeTrusted(querypb.Type_JSON, diff),
		}),
		DataColumns: &binlogdatapb.RowChange_Bitmap{
			Count: 2,
			Cols:  []byte{0x03},
		},
		JsonPartialValues: &binlogdatapb.RowChange_Bitmap{
			Count: 1,
			Cols:  []byte{0x01},
		},
	}

	_, err := tp.applyChange(rowChange, func(sql string) (*sqltypes.Result, error) {
		require.Failf(t, "executor should not be called", "unexpected SQL: %s", sql)
		return nil, nil
	})
	require.ErrorContains(t, err, "vreplication: row JSON payload")
	require.ErrorContains(t, err, "largest_json_column=j")
}

func BenchmarkAppendFromRowLargeJSON(b *testing.B) {
	raw := []byte(`[` + strings.Repeat(`12345678,`, 150000) + `0]`)
	tp := &TablePlan{
		BulkInsertValues: sqlparser.BuildParsedQuery("(%a)",
			":c1",
		),
		Fields: []*querypb.Field{
			{Name: "c1", Type: querypb.Type_JSON},
		},
		FieldsToSkip: map[string]bool{},
	}
	row := sqltypes.RowToProto3([]sqltypes.Value{
		sqltypes.MakeTrusted(querypb.Type_JSON, raw),
	})

	buf := &bytes2.Buffer{}
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for i := 0; i < b.N; i++ {
		buf.Reset()
		if err := tp.appendFromRow(buf, row); err != nil {
			b.Fatal(err)
		}
		if buf.Len() == 0 {
			b.Fatal("appendFromRow returned empty SQL")
		}
	}
}

// TestClearEmptyPartialJSONDoesNotTouchPaddingBits pins the Count bound in
// clearEmptyPartialJSONDataColumns: bits at index >= Count are padding in the
// packed Cols byte and must not be cleared when an empty partial JSON value
// sits at a field index past Count.
func TestClearEmptyPartialJSONDoesNotTouchPaddingBits(t *testing.T) {
	tp := &TablePlan{
		Fields: []*querypb.Field{
			{Name: "id", Type: querypb.Type_INT64},
			{Name: "j", Type: querypb.Type_JSON},
		},
	}
	// Count=1: only bit 0 is in range. Bit 1 is padding, left set so a
	// len(Cols)*8 bound would clear it when unsetting the JSON field at i=1.
	after := &binlogdatapb.RowChange_Bitmap{Count: 1, Cols: []byte{0x03}}
	legacy := &binlogdatapb.RowChange_Bitmap{Count: 1, Cols: []byte{0x03}}
	rowChange := &binlogdatapb.RowChange{
		AfterDataColumns: after,
		DataColumns:      legacy,
		JsonPartialValues: &binlogdatapb.RowChange_Bitmap{
			Count: 1,
			Cols:  []byte{0x01},
		},
	}
	afterVals := []sqltypes.Value{
		sqltypes.NewInt64(1),
		sqltypes.MakeTrusted(querypb.Type_JSON, []byte{}),
	}

	tp.clearEmptyPartialJSONDataColumns(rowChange, afterVals)

	assert.Equal(t, []byte{0x03}, after.Cols, "AfterDataColumns padding bit must stay set")
	assert.Equal(t, []byte{0x03}, legacy.Cols, "DataColumns padding bit must stay set")
}
