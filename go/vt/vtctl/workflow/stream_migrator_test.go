/*
Copyright 2021 The Vitess Authors.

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

package workflow

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	"vitess.io/vitess/go/vt/schema"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
	"vitess.io/vitess/go/vt/vttablet/tabletmanager/vreplication"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
)

func TestTemplatize(t *testing.T) {
	tests := []struct {
		in  []*VReplicationStream
		out string
		err string
	}{{
		// First test contains all fields.
		in: []*VReplicationStream{{
			ID:       1,
			Workflow: "test",
			BinlogSource: &binlogdatapb.BinlogSource{
				Keyspace: "ks",
				Shard:    "80-",
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "select * from t1 where in_keyrange('-80')",
					}},
				},
			},
		}},
		out: `[{"ID":1,"Workflow":"test","BinlogSource":{"keyspace":"ks","shard":"80-","filter":{"rules":[{"match":"t1","filter":"select * from t1 where in_keyrange('{{.}}')"}]}}}]`,
	}, {
		// Reference table.
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "ref",
						Filter: "",
					}},
				},
			},
		}},
		out: "",
	}, {
		// Sharded table.
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "-80",
					}},
				},
			},
		}},
		out: `[{"ID":0,"Workflow":"","BinlogSource":{"filter":{"rules":[{"match":"t1","filter":"{{.}}"}]}}}]`,
	}, {
		// table not found
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match: "t3",
					}},
				},
			},
		}},
		err: `table t3 not found in vschema`,
	}, {
		// sharded table with no filter
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match: "t1",
					}},
				},
			},
		}},
		err: "does not have a select expression in vreplication",
	}, {
		// Excluded table.
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: vreplication.ExcludeStr,
					}},
				},
			},
		}},
		err: "unexpected rule in vreplication: ",
	}, {
		// Sharded table and ref table
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "-80",
					}, {
						Match:  "ref",
						Filter: "",
					}},
				},
			},
		}},
		err: "cannot migrate streams with a mix of reference and sharded tables: ",
	}, {
		// Ref table and sharded table (different code path)
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "ref",
						Filter: "",
					}, {
						Match:  "t2",
						Filter: "-80",
					}},
				},
			},
		}},
		err: "cannot migrate streams with a mix of reference and sharded tables: ",
	}, {
		// Ref table with select expression
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "ref",
						Filter: "select * from t1",
					}},
				},
			},
		}},
		out: "",
	}, {
		// Select expresstion with no keyrange value
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "select * from t1",
					}},
				},
			},
		}},
		out: `[{"ID":0,"Workflow":"","BinlogSource":{"filter":{"rules":[{"match":"t1","filter":"select * from t1 where in_keyrange(c1, 'ks.thash', '{{.}}')"}]}}}]`,
	}, {
		// Select expresstion with one keyrange value
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "select * from t1 where in_keyrange('-80')",
					}},
				},
			},
		}},
		out: `[{"ID":0,"Workflow":"","BinlogSource":{"filter":{"rules":[{"match":"t1","filter":"select * from t1 where in_keyrange('{{.}}')"}]}}}]`,
	}, {
		// Select expresstion with three keyrange values
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "select * from t1 where in_keyrange(col, vdx, '-80')",
					}},
				},
			},
		}},
		out: `[{"ID":0,"Workflow":"","BinlogSource":{"filter":{"rules":[{"match":"t1","filter":"select * from t1 where in_keyrange(col, vdx, '{{.}}')"}]}}}]`,
	}, {
		// Select expression with a multi-column vindex keyrange
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t4",
						Filter: "select * from t4 where in_keyrange(c1, c2, 'ks.tmc', '-80')",
					}},
				},
			},
		}},
		out: `[{"ID":0,"Workflow":"","BinlogSource":{"filter":{"rules":[{"match":"t4","filter":"select * from t4 where in_keyrange(c1, c2, 'ks.tmc', '{{.}}')"}]}}}]`,
	}, {
		// Select expression with no keyrange value, on a multi-column vindex
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t4",
						Filter: "select * from t4",
					}},
				},
			},
		}},
		out: `[{"ID":0,"Workflow":"","BinlogSource":{"filter":{"rules":[{"match":"t4","filter":"select * from t4 where in_keyrange(c1, c2, 'ks.tmc', '{{.}}')"}]}}}]`,
	}, {
		// Select expression with no keyrange value, whose vindex columns
		// have other names in the source table
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t4",
						Filter: "select a as c1, src.b as c2 from src",
					}},
				},
			},
		}},
		out: `[{"ID":0,"Workflow":"","BinlogSource":{"filter":{"rules":[{"match":"t4","filter":"select a as c1, src.b as c2 from src where in_keyrange(a, b, 'ks.tmc', '{{.}}')"}]}}}]`,
	}, {
		// Select expression with no keyrange value, on a vindex with params
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t5",
						Filter: "select * from t5",
					}},
				},
			},
		}},
		out: `[{"ID":0,"Workflow":"","BinlogSource":{"filter":{"rules":[{"match":"t5","filter":"select * from t5 where in_keyrange(c1, 'ks.tcfc', '{{.}}')"}]}}}]`,
	}, {
		// Select expression with no keyrange value, from an external cluster,
		// on a vindex without params, which is named by its type
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Keyspace:        "extks",
				ExternalCluster: "ext",
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "select * from t1",
					}},
				},
			},
		}},
		out: `[{"ID":0,"Workflow":"","BinlogSource":{"keyspace":"extks","filter":{"rules":[{"match":"t1","filter":"select * from t1 where in_keyrange(c1, 'hash', '{{.}}')"}]},"external_cluster":"ext"}}]`,
	}, {
		// Select expression with no keyrange value, from an external cluster,
		// on a vindex with params
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Keyspace:        "extks",
				ExternalCluster: "ext",
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t5",
						Filter: "select * from t5",
					}},
				},
			},
		}},
		out: `[{"ID":0,"Workflow":"","BinlogSource":{"keyspace":"extks","filter":{"rules":[{"match":"t5","filter":"select * from t5 where in_keyrange(c1, 'extks.tcfc', '{{.}}')"}]},"external_cluster":"ext"}}]`,
	}, {
		// Select expression with no keyrange value, from an external cluster,
		// on a multi-column vindex
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Keyspace:        "extks",
				ExternalCluster: "ext",
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t4",
						Filter: "select * from t4",
					}},
				},
			},
		}},
		out: `[{"ID":0,"Workflow":"","BinlogSource":{"keyspace":"extks","filter":{"rules":[{"match":"t4","filter":"select * from t4 where in_keyrange(c1, c2, 'extks.tmc', '{{.}}')"}]},"external_cluster":"ext"}}]`,
	}, {
		// Select expression with no keyrange value, which selects all of the
		// table's columns
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t4",
						Filter: "select t4.* from t4",
					}},
				},
			},
		}},
		out: `[{"ID":0,"Workflow":"","BinlogSource":{"filter":{"rules":[{"match":"t4","filter":"select t4.* from t4 where in_keyrange(c1, c2, 'ks.tmc', '{{.}}')"}]}}}]`,
	}, {
		// Select expression with no keyrange value, whose vindex column is
		// computed
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "select a + 1 as c1 from src",
					}},
				},
			},
		}},
		err: "vindex column cannot be a complex expression: a + 1 as c1",
	}, {
		// syntax error
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "bad syntax",
					}},
				},
			},
		}},
		err: "syntax error at position 4 near 'bad'",
	}, {
		// invalid statement
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "update t set a=1",
					}},
				},
			},
		}},
		err: "unexpected query: update t set a=1",
	}, {
		// invalid in_keyrange
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "select * from t1 where in_keyrange(col, vdx, '-80', extra)",
					}},
				},
			},
		}},
		err: "unexpected in_keyrange parameters: in_keyrange(col, vdx, '-80', extra)",
	}, {
		// * in_keyrange, which the parser refuses
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "select * from t1 where in_keyrange(*)",
					}},
				},
			},
		}},
		err: "syntax error at position 37",
	}, {
		// non-string in_keyrange
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "select * from t1 where in_keyrange(aa)",
					}},
				},
			},
		}},
		err: "unexpected in_keyrange parameters: in_keyrange(aa)",
	}, {
		// '{{' in query
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "select '{{' from t1 where in_keyrange('-80')",
					}},
				},
			},
		}},
		err: "cannot migrate queries that contain '{{' in their string: select '{{' from t1 where in_keyrange('-80')",
	}, {
		// '{{' in a query with no in_keyrange, which gets one added. Names
		// such as this column's come from the user defined schema.
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: "select c1, `{{.}}` from t1",
					}},
				},
			},
		}},
		err: "cannot migrate queries that contain '{{' in their string: select c1, `{{.}}` from t1",
	}, {
		// '{{' that only appears once the query is formatted.
		in: []*VReplicationStream{{
			BinlogSource: &binlogdatapb.BinlogSource{
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{{
						Match:  "t1",
						Filter: `select '\{\{' from t1 where in_keyrange('-80')`,
					}},
				},
			},
		}},
		err: `cannot migrate queries that contain '{{' in their string: select '\{\{' from t1 where in_keyrange('-80')`,
	}}
	vs := &vschemapb.Keyspace{
		Sharded: true,
		Vindexes: map[string]*vschemapb.Vindex{
			"thash": {
				Type: "hash",
			},
			"tmc": {
				Type:   "multicol",
				Params: map[string]string{"column_count": "2"},
			},
			"tcfc": {
				Type:   "cfc",
				Params: map[string]string{"hash": "md5", "offsets": "[2,4]"},
			},
		},
		Tables: map[string]*vschemapb.Table{
			"t1": {
				ColumnVindexes: []*vschemapb.ColumnVindex{{
					Columns: []string{"c1"},
					Name:    "thash",
				}},
			},
			"t2": {
				ColumnVindexes: []*vschemapb.ColumnVindex{{
					Columns: []string{"c1"},
					Name:    "thash",
				}},
			},
			"t4": {
				ColumnVindexes: []*vschemapb.ColumnVindex{{
					Columns: []string{"c1", "c2"},
					Name:    "tmc",
				}},
			},
			"t5": {
				ColumnVindexes: []*vschemapb.ColumnVindex{{
					Columns: []string{"c1"},
					Name:    "tcfc",
				}},
			},
			"ref": {
				Type: vindexes.TypeReference,
			},
		},
	}
	ksschema, err := vindexes.BuildKeyspaceSchema(vs, "ks", sqlparser.NewTestParser())
	require.NoError(t, err, "could not create test keyspace %+v", vs)
	topoServer := memorytopo.NewServer(t.Context(), "cell")
	t.Cleanup(topoServer.Close)
	require.NoError(t, topoServer.SaveVSchema(t.Context(), &topo.KeyspaceVSchemaInfo{Name: "ks", Keyspace: vs}))

	ts := &testTrafficSwitcher{
		ws:                   &Server{ts: topoServer},
		sourceKeyspaceSchema: ksschema,
	}
	for _, tt := range tests {
		sm := &StreamMigrator{ts: ts}
		out, err := sm.templatize(t.Context(), tt.in)
		if tt.err != "" {
			require.ErrorContains(t, err, tt.err, "templatize(%v)", stringifyVRS(tt.in))
		} else {
			require.NoError(t, err, "templatize(%v)", stringifyVRS(tt.in))
		}

		got := stringifyVRS(out)
		assert.Equal(t, tt.out, got, "templatize(%v) mismatch", stringifyVRS(tt.in))
	}
}

func stringifyVRS(streams []*VReplicationStream) string {
	if len(streams) == 0 {
		return ""
	}

	type testVRS struct {
		ID           int32
		Workflow     string
		BinlogSource *binlogdatapb.BinlogSource
	}

	converted := make([]*testVRS, len(streams))
	for i, stream := range streams {
		converted[i] = &testVRS{
			ID:           stream.ID,
			Workflow:     stream.Workflow,
			BinlogSource: stream.BinlogSource,
		}
	}

	b, _ := json.Marshal(converted)
	return string(b)
}

var testVSchema = &vschemapb.Keyspace{
	Sharded: true,
	Vindexes: map[string]*vschemapb.Vindex{
		"xxhash": {
			Type: "xxhash",
		},
	},
	Tables: map[string]*vschemapb.Table{
		"t1": {
			ColumnVindexes: []*vschemapb.ColumnVindex{{
				Columns: []string{"c1"},
				Name:    "xxhash",
			}},
		},
		"t2": {
			ColumnVindexes: []*vschemapb.ColumnVindex{{
				Columns: []string{"c1"},
				Name:    "xxhash",
			}},
		},
		"ref": {
			Type: vindexes.TypeReference,
		},
	},
}

var (
	commerceKeyspace = &testKeyspace{
		KeyspaceName: "commerce",
		ShardNames:   []string{"0"},
	}
	customerUnshardedKeyspace = &testKeyspace{
		KeyspaceName: "customer",
		ShardNames:   []string{"0"},
	}
	customerShardedKeyspace = &testKeyspace{
		KeyspaceName: "customer",
		ShardNames:   []string{"-80", "80-"},
	}
)

type streamMigratorEnv struct {
	tenv            *testEnv
	ts              *testTrafficSwitcher
	sourceTabletIds []int
	targetTabletIds []int
}

func (env *streamMigratorEnv) close() {
	env.tenv.close()
}

func (env *streamMigratorEnv) addSourceQueries(queries []string) {
	for _, id := range env.sourceTabletIds {
		for _, q := range queries {
			env.tenv.tmc.expectVRQuery(id, q, &sqltypes.Result{})
		}
	}
}

func (env *streamMigratorEnv) addTargetQueries(queries []string) {
	for _, id := range env.targetTabletIds {
		for _, q := range queries {
			env.tenv.tmc.expectVRQuery(id, q, &sqltypes.Result{})
		}
	}
}

func newStreamMigratorEnv(ctx context.Context, t *testing.T, sourceKeyspace, targetKeyspace *testKeyspace) *streamMigratorEnv {
	tenv := newTestEnv(t, ctx, "cell1", sourceKeyspace, targetKeyspace)
	env := &streamMigratorEnv{tenv: tenv}

	ksschema, err := vindexes.BuildKeyspaceSchema(testVSchema, "ks", sqlparser.NewTestParser())
	require.NoError(t, err, "could not create test keyspace %+v", testVSchema)
	sources := make(map[string]*MigrationSource, len(sourceKeyspace.ShardNames))
	targets := make(map[string]*MigrationTarget, len(targetKeyspace.ShardNames))
	for i, shard := range sourceKeyspace.ShardNames {
		tablet := tenv.tablets[sourceKeyspace.KeyspaceName][startingSourceTabletUID+(i*tabletUIDStep)]
		kr, _ := key.ParseShardingSpec(shard)
		sources[shard] = &MigrationSource{
			si: topo.NewShardInfo(sourceKeyspace.KeyspaceName, shard, &topodatapb.Shard{KeyRange: kr[0]}, nil),
			primary: &topo.TabletInfo{
				Tablet: tablet,
			},
		}
		env.sourceTabletIds = append(env.sourceTabletIds, int(tablet.Alias.Uid))
	}
	for i, shard := range targetKeyspace.ShardNames {
		tablet := tenv.tablets[targetKeyspace.KeyspaceName][startingTargetTabletUID+(i*tabletUIDStep)]
		kr, _ := key.ParseShardingSpec(shard)
		targets[shard] = &MigrationTarget{
			si: topo.NewShardInfo(targetKeyspace.KeyspaceName, shard, &topodatapb.Shard{KeyRange: kr[0]}, nil),
			primary: &topo.TabletInfo{
				Tablet: tablet,
			},
		}
		env.targetTabletIds = append(env.targetTabletIds, int(tablet.Alias.Uid))
	}
	ts := &testTrafficSwitcher{
		migrationType:        binlogdatapb.MigrationType_SHARDS,
		workflow:             "wf1",
		id:                   1,
		sources:              sources,
		targets:              targets,
		sourceKeyspace:       sourceKeyspace.KeyspaceName,
		targetKeyspace:       targetKeyspace.KeyspaceName,
		sourceKSSchema:       ksschema,
		workflowType:         binlogdatapb.VReplicationWorkflowType_Reshard,
		ws:                   tenv.ws,
		sourceKeyspaceSchema: ksschema,
	}
	env.ts = ts

	return env
}

func addMaterializeWorkflow(t *testing.T, env *streamMigratorEnv, id int32, sourceShard string) {
	var wfs tabletmanagerdata.ReadVReplicationWorkflowsResponse
	wfName := "wfMat1"
	wfs.Workflows = append(wfs.Workflows, &tabletmanagerdata.ReadVReplicationWorkflowResponse{
		Workflow:     wfName,
		WorkflowType: binlogdatapb.VReplicationWorkflowType_Materialize,
	})
	wfs.Workflows[0].Streams = append(wfs.Workflows[0].Streams, &tabletmanagerdata.ReadVReplicationWorkflowResponse_Stream{
		Id: id,
		Bls: &binlogdatapb.BinlogSource{
			Keyspace: env.tenv.sourceKeyspace.KeyspaceName,
			Shard:    sourceShard,
			Filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{
					{Match: "t1", Filter: "select * from t1"},
				},
			},
		},
		Pos:   position,
		State: binlogdatapb.VReplicationWorkflowState_Running,
	})
	workflowKey := env.tenv.tmc.GetWorkflowKey(env.tenv.sourceKeyspace.KeyspaceName, sourceShard)
	workflowResponses := []*tabletmanagerdata.ReadVReplicationWorkflowsResponse{
		nil,              // this is the response for getting stopped workflows
		&wfs, &wfs, &wfs, // return the full list for subsequent GetWorkflows calls
	}
	for _, resp := range workflowResponses {
		env.tenv.tmc.AddVReplicationWorkflowsResponse(workflowKey, resp)
	}
	queries := []string{
		fmt.Sprintf("select distinct vrepl_id from _vt.copy_state where vrepl_id in (%d)", id),
		fmt.Sprintf("update _vt.vreplication set state='Stopped', message='for cutover' where id in (%d)", id),
		fmt.Sprintf("delete from _vt.vreplication where db_name='vt_%s' and workflow in ('%s')",
			env.tenv.sourceKeyspace.KeyspaceName, wfName),
	}
	env.addSourceQueries(queries)
	queries = []string{
		fmt.Sprintf("delete from _vt.vreplication where db_name='vt_%s' and workflow in ('%s')",
			env.tenv.sourceKeyspace.KeyspaceName, wfName),
	}
	env.addTargetQueries(queries)
}

func addReferenceWorkflow(t *testing.T, env *streamMigratorEnv, id int32, sourceShard string) {
	var wfs tabletmanagerdata.ReadVReplicationWorkflowsResponse
	wfName := "wfRef1"
	wfs.Workflows = append(wfs.Workflows, &tabletmanagerdata.ReadVReplicationWorkflowResponse{
		Workflow:     wfName,
		WorkflowType: binlogdatapb.VReplicationWorkflowType_Materialize,
	})
	wfs.Workflows[0].Streams = append(wfs.Workflows[0].Streams, &tabletmanagerdata.ReadVReplicationWorkflowResponse_Stream{
		Id: id,
		Bls: &binlogdatapb.BinlogSource{
			Keyspace: env.tenv.sourceKeyspace.KeyspaceName,
			Shard:    sourceShard,
			Filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{
					{Match: "ref", Filter: "select * from ref"},
				},
			},
		},
		Pos:   position,
		State: binlogdatapb.VReplicationWorkflowState_Running,
	})
	workflowKey := env.tenv.tmc.GetWorkflowKey(env.tenv.sourceKeyspace.KeyspaceName, sourceShard)
	workflowResponses := []*tabletmanagerdata.ReadVReplicationWorkflowsResponse{
		nil,              // this is the response for getting stopped workflows
		&wfs, &wfs, &wfs, // return the full list for subsequent GetWorkflows calls
	}
	for _, resp := range workflowResponses {
		env.tenv.tmc.AddVReplicationWorkflowsResponse(workflowKey, resp)
	}
}

func TestBuildStreamMigratorOneMaterialize(t *testing.T) {
	ctx := t.Context()
	env := newStreamMigratorEnv(ctx, t, customerUnshardedKeyspace, customerShardedKeyspace)
	defer env.close()
	tmc := env.tenv.tmc

	addMaterializeWorkflow(t, env, 100, "0")

	// FIXME: Note: currently it is not optimal: we create two streams for each shard from all the
	// shards even if the key ranges don't intersect. TBD
	getInsert := func(shard string) string {
		s := "/insert into _vt.vreplication.*"
		s += fmt.Sprintf("shard:\"-80\".*in_keyrange.*c1.*%s.*", shard)
		s += fmt.Sprintf("shard:\"80-\".*in_keyrange.*c1.*%s.*", shard)
		return s
	}
	tmc.expectVRQuery(200, getInsert("-80"), &sqltypes.Result{})
	tmc.expectVRQuery(210, getInsert("80-"), &sqltypes.Result{})

	sm, err := BuildStreamMigrator(ctx, env.ts, false, sqlparser.NewTestParser())
	require.NoError(t, err)
	require.NotNil(t, sm)
	require.NotNil(t, sm.streams)
	require.Len(t, sm.streams, 1)

	workflows, err := sm.StopStreams(ctx)
	require.NoError(t, err)
	require.Len(t, workflows, 1)
	require.NoError(t, sm.MigrateStreams(ctx))
	require.Len(t, sm.templates, 1)
	env.addTargetQueries([]string{
		fmt.Sprintf("update _vt.vreplication set state='Running' where db_name='vt_%s' and workflow in ('%s')",
			env.tenv.sourceKeyspace.KeyspaceName, "wfMat1"),
	})
	require.NoError(t, StreamMigratorFinalize(ctx, env.ts, []string{"wfMat1"}))
}

// TestCreateTargetStreamsKeyRangePlaceholder tests that createTargetStreams
// substitutes only the key range placeholder in a migrated stream's filter,
// and copies any other "{{" in it, such as one in a table name, as is.
// templatize already refuses such a filter, so this checks the substitution
// on its own. A name that is exactly the placeholder still depends on that
// refusal.
func TestCreateTargetStreamsKeyRangePlaceholder(t *testing.T) {
	ctx := t.Context()
	env := newStreamMigratorEnv(ctx, t, customerUnshardedKeyspace, customerShardedKeyspace)
	t.Cleanup(env.close)

	newBinlogSource := func(filter string) *binlogdatapb.BinlogSource {
		return &binlogdatapb.BinlogSource{
			// Another keyspace, so that this is not an intra-keyspace stream.
			Keyspace: commerceKeyspace.KeyspaceName,
			Shard:    "0",
			Filter: &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{Match: "}}{{ end }}", Filter: filter}},
			},
		}
	}
	wantFilters := map[int]string{
		200: "select * from `}}{{ end }}` where in_keyrange(c1, 'xxhash', '-80')",
		210: "select * from `}}{{ end }}` where in_keyrange(c1, 'xxhash', '80-')",
	}
	for tabletID, filter := range wantFilters {
		source := sqltypes.EncodeStringSQL(newBinlogSource(filter).String())
		env.tenv.tmc.expectVRQuery(tabletID, "/"+regexp.QuoteMeta(source), &sqltypes.Result{})
	}

	sm := &StreamMigrator{ts: env.ts}
	tmpl := []*VReplicationStream{{
		Workflow: "wf2",
		BinlogSource: newBinlogSource(
			"select * from `}}{{ end }}` where in_keyrange(c1, 'xxhash', '{{.}}')"),
	}}
	require.NoError(t, sm.createTargetStreams(ctx, tmpl))
	for tabletID := range wantFilters {
		assert.Empty(t, env.tenv.tmc.vrQueries[tabletID],
			"tablet %d did not get its insert", tabletID)
	}
}

func TestBuildStreamMigratorNoStreams(t *testing.T) {
	ctx := t.Context()
	env := newStreamMigratorEnv(ctx, t, customerUnshardedKeyspace, customerShardedKeyspace)
	defer env.close()

	sm, err := BuildStreamMigrator(ctx, env.ts, false, sqlparser.NewTestParser())
	require.NoError(t, err)
	require.NotNil(t, sm)
	require.NotNil(t, sm.streams)
	require.Empty(t, sm.streams)

	workflows, err := sm.StopStreams(ctx)
	require.NoError(t, err)
	require.Empty(t, workflows)
	require.NoError(t, sm.MigrateStreams(ctx))
	require.Empty(t, sm.templates)
}

func TestBuildStreamMigratorRefStream(t *testing.T) {
	ctx := t.Context()
	env := newStreamMigratorEnv(ctx, t, customerUnshardedKeyspace, customerShardedKeyspace)
	defer env.close()

	addReferenceWorkflow(t, env, 100, "0")

	sm, err := BuildStreamMigrator(ctx, env.ts, false, sqlparser.NewTestParser())
	require.NoError(t, err)
	require.NotNil(t, sm)
	require.NotNil(t, sm.streams)
	require.Empty(t, sm.streams)

	workflows, err := sm.StopStreams(ctx)
	require.NoError(t, err)
	require.Empty(t, workflows)
	require.NoError(t, sm.MigrateStreams(ctx))
	require.Empty(t, sm.templates)
}

// TestSyncSourceStreamsStopPosWithQuote verifies that the cutover stop_pos
// UPDATE writes a stream's position as a single escaped string literal. The
// positions are built directly, so the test checks the escaping whatever the
// position parser accepts.
func TestSyncSourceStreamsStopPosWithQuote(t *testing.T) {
	ctx := t.Context()
	env := newTestEnv(t, ctx, "cell1",
		&testKeyspace{KeyspaceName: "ks", ShardNames: []string{"-80", "80-"}},
		&testKeyspace{KeyspaceName: "ks", ShardNames: []string{"-40", "40-80", "80-c0", "c0-"}})
	t.Cleanup(env.close)

	const file = "x', state='Stopped' where id=id -- "
	behind := replication.Position{GTIDSet: replication.FilePosGTID{File: file, Pos: 4}}
	ahead := replication.Position{GTIDSet: replication.FilePosGTID{File: file, Pos: 5}}

	// Both streams replicate from upstream/0, so the stream on -80, which is
	// behind, is synchronized to the position of the stream on 80-.
	bls := &binlogdatapb.BinlogSource{Keyspace: "upstream", Shard: "0"}
	sm := &StreamMigrator{
		ts: &trafficSwitcher{ws: env.ws, sourceKeyspace: "ks", targetKeyspace: "ks"},
		streams: map[string][]*VReplicationStream{
			"-80": {{ID: 1, Workflow: "wf1", BinlogSource: bls, Position: behind}},
			"80-": {{ID: 1, Workflow: "wf1", BinlogSource: bls, Position: ahead}},
		},
	}
	env.tmc.expectVRQuery(startingSourceTabletUID,
		`update _vt.vreplication set state='Running', stop_pos='FilePos/x\', state=\'Stopped\' where id=id -- :5', message='synchronizing for cutover' where id=1`,
		&sqltypes.Result{})

	_, err := sm.syncSourceStreams(ctx)
	require.NoError(t, err)
	env.tmc.mu.Lock()
	defer env.tmc.mu.Unlock()
	assert.Empty(t, env.tmc.vrQueries[startingSourceTabletUID])
}

var customerFourShardKeyspace = &testKeyspace{
	KeyspaceName: "customer",
	ShardNames:   []string{"-40", "40-80", "80-c0", "c0-"},
}

// onlineDDLStream returns the stream that an Online DDL migration keeps on a
// source shard: an OnlineDDL workflow named after the migration UUID, copying
// the table into the migration's internal vreplication table.
func onlineDDLStream(env *streamMigratorEnv, id int32, sourceShard, uuid string, state binlogdatapb.VReplicationWorkflowState) *tabletmanagerdata.ReadVReplicationWorkflowResponse {
	return &tabletmanagerdata.ReadVReplicationWorkflowResponse{
		Workflow:     uuid,
		WorkflowType: binlogdatapb.VReplicationWorkflowType_OnlineDDL,
		Streams: []*tabletmanagerdata.ReadVReplicationWorkflowResponse_Stream{{
			Id: id,
			Bls: &binlogdatapb.BinlogSource{
				Keyspace: env.tenv.sourceKeyspace.KeyspaceName,
				Shard:    sourceShard,
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{
						{Match: "_vt_vrp_" + strings.ReplaceAll(uuid, "-", "") + "_20250101000000_", Filter: "select * from t1"},
					},
				},
			},
			Pos:   position,
			State: state,
		}},
	}
}

// materializeStream returns a running stream of the intra-keyspace materialize
// workflow wfMat1, sourced from the given shard.
func materializeStream(env *streamMigratorEnv, id int32, sourceShard string) *tabletmanagerdata.ReadVReplicationWorkflowResponse {
	return &tabletmanagerdata.ReadVReplicationWorkflowResponse{
		Workflow:     "wfMat1",
		WorkflowType: binlogdatapb.VReplicationWorkflowType_Materialize,
		Streams: []*tabletmanagerdata.ReadVReplicationWorkflowResponse_Stream{{
			Id: id,
			Bls: &binlogdatapb.BinlogSource{
				Keyspace: env.tenv.sourceKeyspace.KeyspaceName,
				Shard:    sourceShard,
				Filter: &binlogdatapb.Filter{
					Rules: []*binlogdatapb.Rule{
						{Match: "t1", Filter: "select * from t1"},
					},
				},
			},
			Pos:   position,
			State: binlogdatapb.VReplicationWorkflowState_Running,
		}},
	}
}

// addSourceShardWorkflows queues the ReadVReplicationWorkflows responses of a
// source shard: first the stopped-streams read, then the full read, repeated
// for the reads that follow.
func addSourceShardWorkflows(env *streamMigratorEnv, sourceShard string, workflows ...*tabletmanagerdata.ReadVReplicationWorkflowResponse) {
	var stopped, all tabletmanagerdata.ReadVReplicationWorkflowsResponse
	for _, wf := range workflows {
		all.Workflows = append(all.Workflows, wf)
		var stoppedStreams []*tabletmanagerdata.ReadVReplicationWorkflowResponse_Stream
		for _, stream := range wf.Streams {
			if stream.State == binlogdatapb.VReplicationWorkflowState_Stopped {
				stoppedStreams = append(stoppedStreams, stream)
			}
		}
		if len(stoppedStreams) > 0 {
			stoppedWf := proto.Clone(wf).(*tabletmanagerdata.ReadVReplicationWorkflowResponse)
			stoppedWf.Streams = stoppedStreams
			stopped.Workflows = append(stopped.Workflows, stoppedWf)
		}
	}
	key := env.tenv.tmc.GetWorkflowKey(env.tenv.sourceKeyspace.KeyspaceName, sourceShard)
	for _, resp := range []*tabletmanagerdata.ReadVReplicationWorkflowsResponse{&stopped, &all, &all, &all} {
		env.tenv.tmc.AddVReplicationWorkflowsResponse(key, resp)
	}
}

// schemaMigrationsQuery is the status read that the stream migrator makes for
// the Online DDL migrations with streams on a source shard, in stream order.
func schemaMigrationsQuery(uuids ...string) string {
	return fmt.Sprintf("select migration_uuid, migration_status, tablet_failure, retries from _vt.schema_migrations where migration_uuid in (%s)", stringListify(uuids))
}

// schemaMigrationRow is a schema_migrations row as the stream migrator reads it.
type schemaMigrationRow struct {
	uuid          string
	status        schema.OnlineDDLStatus
	tabletFailure bool
	retries       int
}

func schemaMigrationsResultRows(rows ...schemaMigrationRow) *sqltypes.Result {
	values := make([]string, 0, len(rows))
	for _, row := range rows {
		tabletFailure := 0
		if row.tabletFailure {
			tabletFailure = 1
		}
		values = append(values, fmt.Sprintf("%s|%s|%d|%d", row.uuid, row.status, tabletFailure, row.retries))
	}
	return sqltypes.MakeTestResult(sqltypes.MakeTestFields("migration_uuid|migration_status|tablet_failure|retries", "varchar|varchar|int64|int64"), values...)
}

// schemaMigrationsResult returns rows for migrations that never saw a tablet failure.
func schemaMigrationsResult(statuses map[string]schema.OnlineDDLStatus) *sqltypes.Result {
	rows := make([]schemaMigrationRow, 0, len(statuses))
	for uuid, status := range statuses {
		rows = append(rows, schemaMigrationRow{uuid: uuid, status: status})
	}
	return schemaMigrationsResultRows(rows...)
}

// The stream of an Online DDL migration that is complete, failed or cancelled is
// stopped until the Online DDL executor collects it. It must neither block the
// switch as a stopped stream nor be migrated to the target shards.
func TestStreamMigratorSkipsTerminalOnlineDDLStreams(t *testing.T) {
	ctx := t.Context()
	env := newStreamMigratorEnv(ctx, t, customerUnshardedKeyspace, customerShardedKeyspace)
	defer env.close()
	tmc := env.tenv.tmc
	const sourceTablet = startingSourceTabletUID

	// The fourth migration failed on a tablet that then failed, but it has been retried once already: a
	// failed migration is about to be retried only while retries is still 0.
	terminal := []schemaMigrationRow{
		{uuid: "11111111-1111-1111-1111-111111111111", status: schema.OnlineDDLStatusComplete},
		{uuid: "22222222-2222-2222-2222-222222222222", status: schema.OnlineDDLStatusFailed},
		{uuid: "33333333-3333-3333-3333-333333333333", status: schema.OnlineDDLStatusCancelled},
		{uuid: "44444444-4444-4444-4444-444444444444", status: schema.OnlineDDLStatusFailed, tabletFailure: true, retries: 1},
	}
	uuids := make([]string, 0, len(terminal))
	workflows := []*tabletmanagerdata.ReadVReplicationWorkflowResponse{materializeStream(env, 100, "0")}
	for i, row := range terminal {
		uuids = append(uuids, row.uuid)
		workflows = append(workflows, onlineDDLStream(env, int32(101+i), "0", row.uuid, binlogdatapb.VReplicationWorkflowState_Stopped))
	}
	addSourceShardWorkflows(env, "0", workflows...)
	tmc.expectVRQuery(sourceTablet, schemaMigrationsQuery(uuids...), schemaMigrationsResultRows(terminal...))
	// The copy_state check and the stop cover the materialize stream only.
	tmc.expectVRQuery(sourceTablet, "select distinct vrepl_id from _vt.copy_state where vrepl_id in (100)", &sqltypes.Result{})
	tmc.expectVRQuery(sourceTablet, "update _vt.vreplication set state='Stopped', message='for cutover' where id in (100)", &sqltypes.Result{})

	sm, err := BuildStreamMigrator(ctx, env.ts, false, sqlparser.NewTestParser())
	require.NoError(t, err)
	require.Len(t, sm.streams, 1)
	require.Len(t, sm.streams["0"], 1, "only the materialize stream is migrated")
	require.Equal(t, "wfMat1", sm.streams["0"][0].Workflow)
	require.Equal(t, []string{"wfMat1"}, sm.workflows)

	stopped, err := sm.StopStreams(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"wfMat1"}, stopped)
	require.Len(t, sm.templates, 1)
	require.Empty(t, tmc.vrQueries[sourceTablet], "every expected source query ran")
}

// A migration that is not done is still running on the source shard, whether its
// stream is running or stopped (for example postponed). Resharding under it is
// refused with an error that names the migration, rather than migrating it or
// failing on a stream mismatch across source shards.
func TestStreamMigratorRejectsActiveOnlineDDLStreams(t *testing.T) {
	const uuid = "44444444-4444-4444-4444-444444444444"
	for _, status := range []schema.OnlineDDLStatus{
		schema.OnlineDDLStatusRequested,
		schema.OnlineDDLStatusQueued,
		schema.OnlineDDLStatusReady,
		schema.OnlineDDLStatusRunning,
	} {
		for _, state := range []binlogdatapb.VReplicationWorkflowState{
			binlogdatapb.VReplicationWorkflowState_Running,
			binlogdatapb.VReplicationWorkflowState_Stopped,
		} {
			t.Run(fmt.Sprintf("%s migration, %s stream", status, state), func(t *testing.T) {
				ctx := t.Context()
				env := newStreamMigratorEnv(ctx, t, customerUnshardedKeyspace, customerShardedKeyspace)
				defer env.close()
				addSourceShardWorkflows(env, "0", materializeStream(env, 100, "0"), onlineDDLStream(env, 101, "0", uuid, state))
				env.tenv.tmc.expectVRQuery(startingSourceTabletUID, schemaMigrationsQuery(uuid),
					schemaMigrationsResult(map[string]schema.OnlineDDLStatus{uuid: status}))

				_, err := BuildStreamMigrator(ctx, env.ts, false, sqlparser.NewTestParser())
				require.ErrorContains(t, err, fmt.Sprintf("cannot migrate while Online DDL migration %s is %s on source shard 0", uuid, status))
			})
		}
	}

	// A migration that failed because its tablet failed is requeued by the executor on its next tick
	// (sqlWhereTabletFailure: failed, tablet_failure=1, retries=0), so it is about to run on the shard again.
	t.Run("failed migration pending a tablet-failure retry", func(t *testing.T) {
		ctx := t.Context()
		env := newStreamMigratorEnv(ctx, t, customerUnshardedKeyspace, customerShardedKeyspace)
		defer env.close()
		addSourceShardWorkflows(env, "0", materializeStream(env, 100, "0"), onlineDDLStream(env, 101, "0", uuid, binlogdatapb.VReplicationWorkflowState_Stopped))
		env.tenv.tmc.expectVRQuery(startingSourceTabletUID, schemaMigrationsQuery(uuid),
			schemaMigrationsResultRows(schemaMigrationRow{uuid: uuid, status: schema.OnlineDDLStatusFailed, tabletFailure: true}))

		_, err := BuildStreamMigrator(ctx, env.ts, false, sqlparser.NewTestParser())
		require.ErrorContains(t, err, fmt.Sprintf("cannot migrate while Online DDL migration %s is failed on source shard 0 after a tablet failure and about to be retried", uuid))
	})

	t.Run("no schema_migrations record", func(t *testing.T) {
		ctx := t.Context()
		env := newStreamMigratorEnv(ctx, t, customerUnshardedKeyspace, customerShardedKeyspace)
		defer env.close()
		addSourceShardWorkflows(env, "0", onlineDDLStream(env, 101, "0", uuid, binlogdatapb.VReplicationWorkflowState_Stopped))
		env.tenv.tmc.expectVRQuery(startingSourceTabletUID, schemaMigrationsQuery(uuid), &sqltypes.Result{})

		_, err := BuildStreamMigrator(ctx, env.ts, false, sqlparser.NewTestParser())
		require.ErrorContains(t, err, fmt.Sprintf("belongs to Online DDL migration %s, which has no schema_migrations record", uuid))
	})
}

// Each source shard classifies its own Online DDL rows. Terminal migrations with
// different UUIDs on the two shards, or a migration whose stream the executor
// has already collected on one shard but not the other, do not count as a
// stream mismatch across source shards.
func TestStreamMigratorOnlineDDLStreamsAcrossSourceShards(t *testing.T) {
	const (
		uuidA = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
		uuidB = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	)
	for name, onlineDDL := range map[string]map[string]map[string]schema.OnlineDDLStatus{
		"different migrations on each shard": {
			"-80": {uuidA: schema.OnlineDDLStatusComplete},
			"80-": {uuidB: schema.OnlineDDLStatusFailed},
		},
		"already collected on one shard": {
			"-80": {uuidA: schema.OnlineDDLStatusComplete},
			"80-": {},
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			env := newStreamMigratorEnv(ctx, t, customerShardedKeyspace, customerFourShardKeyspace)
			defer env.close()
			tmc := env.tenv.tmc

			for i, shard := range customerShardedKeyspace.ShardNames {
				tablet := startingSourceTabletUID + i*tabletUIDStep
				// The intra-keyspace materialize has a stream from each source shard on every shard.
				workflows := []*tabletmanagerdata.ReadVReplicationWorkflowResponse{
					materializeStream(env, 100, "-80"),
					materializeStream(env, 101, "80-"),
				}
				uuids := slices.Sorted(maps.Keys(onlineDDL[shard]))
				for j, uuid := range uuids {
					workflows = append(workflows, onlineDDLStream(env, int32(102+j), shard, uuid, binlogdatapb.VReplicationWorkflowState_Stopped))
				}
				addSourceShardWorkflows(env, shard, workflows...)
				if len(uuids) > 0 {
					tmc.expectVRQuery(tablet, schemaMigrationsQuery(uuids...), schemaMigrationsResult(onlineDDL[shard]))
				}
				tmc.expectVRQuery(tablet, "select distinct vrepl_id from _vt.copy_state where vrepl_id in (100, 101)", &sqltypes.Result{})
			}

			sm, err := BuildStreamMigrator(ctx, env.ts, false, sqlparser.NewTestParser())
			require.NoError(t, err)
			require.Len(t, sm.streams, 2)
			for _, shard := range customerShardedKeyspace.ShardNames {
				require.Len(t, sm.streams[shard], 2, "shard %s keeps the two materialize streams only", shard)
				for _, vrs := range sm.streams[shard] {
					require.Equal(t, "wfMat1", vrs.Workflow)
				}
			}
			require.Equal(t, []string{"wfMat1"}, sm.workflows)
		})
	}
}

// Cancelling the stream migrations, which a failed SwitchWrites does to roll
// back, restarts the source streams it stopped. It must leave the Online DDL
// migrations' streams as they were: the migrator never stopped them, and
// restarting a terminal migration's stream would make it run again until the
// executor collects it, with the rows then missing from the stopped read on
// the next SwitchWrites attempt.
func TestCancelStreamMigrationsLeavesOnlineDDLStreams(t *testing.T) {
	const uuid = "55555555-5555-5555-5555-555555555555"
	ctx := t.Context()
	env := newStreamMigratorEnv(ctx, t, customerUnshardedKeyspace, customerShardedKeyspace)
	defer env.close()
	tmc := env.tenv.tmc
	const sourceTablet = startingSourceTabletUID

	addSourceShardWorkflows(env, "0", materializeStream(env, 100, "0"), onlineDDLStream(env, 101, "0", uuid, binlogdatapb.VReplicationWorkflowState_Stopped))
	tmc.expectVRQuery(sourceTablet, schemaMigrationsQuery(uuid), schemaMigrationsResult(map[string]schema.OnlineDDLStatus{uuid: schema.OnlineDDLStatusComplete}))
	tmc.expectVRQuery(sourceTablet, "select distinct vrepl_id from _vt.copy_state where vrepl_id in (100)", &sqltypes.Result{})
	tmc.expectVRQuery(sourceTablet, "update _vt.vreplication set state='Stopped', message='for cutover' where id in (100)", &sqltypes.Result{})

	sm, err := BuildStreamMigrator(ctx, env.ts, false, sqlparser.NewTestParser())
	require.NoError(t, err)
	_, err = sm.StopStreams(ctx)
	require.NoError(t, err)

	env.addTargetQueries([]string{
		fmt.Sprintf("delete from _vt.vreplication where db_name='vt_%s' and workflow in ('wfMat1')", env.tenv.sourceKeyspace.KeyspaceName),
	})
	// The restart excludes the Online DDL workflow type, so migration 5555...'s stopped stream keeps its state,
	// stop_pos and message.
	tmc.expectVRQuery(sourceTablet, fmt.Sprintf("update /*vt+ %s */ _vt.vreplication set state='Running', stop_pos=null, message='' where db_name='vt_%s' and workflow != %s and workflow_type != %d",
		vreplication.AllowUnsafeWriteCommentDirective, env.tenv.sourceKeyspace.KeyspaceName, encodeString(env.ts.ReverseWorkflowName()), binlogdatapb.VReplicationWorkflowType_OnlineDDL), &sqltypes.Result{})
	require.NoError(t, sm.CancelStreamMigrations(ctx))
	require.Empty(t, tmc.vrQueries[sourceTablet], "the restart ran with the Online DDL exclusion")
}
