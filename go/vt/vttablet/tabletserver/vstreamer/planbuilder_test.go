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

package vstreamer

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/json2"
	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/vindexes"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
)

var testLocalVSchema *localVSchema

func init() {
	input := `{
  "sharded": true,
  "vindexes": {
    "hash": {
      "type": "hash"
    },
    "region_vdx": {
      "type": "region_experimental",
			"params": {
				"region_bytes": "1"
			}
    }
  },
  "tables": {
    "t1": {
      "column_vindexes": [
        {
          "column": "id",
          "name": "hash"
        }
      ]
    },
    "regional": {
      "column_vindexes": [
        {
          "columns": [
						"region",
						"id"
					],
          "name": "region_vdx"
        }
      ]
    }
  }
}`
	var kspb vschemapb.Keyspace
	if err := json2.UnmarshalPB([]byte(input), &kspb); err != nil {
		panic(fmt.Errorf("Unmarshal failed: %v", err))
	}
	srvVSchema := &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{
			"ks": &kspb,
		},
	}
	vschema := vindexes.BuildVSchema(srvVSchema, sqlparser.NewTestParser())
	testLocalVSchema = &localVSchema{
		keyspace: "ks",
		vschema:  vschema,
	}
}

func TestMustSendDDL(t *testing.T) {
	filter := &binlogdatapb.Filter{
		Rules: []*binlogdatapb.Rule{{
			Match: "/t1.*/",
		}, {
			Match: "t2",
		}},
	}
	testcases := []struct {
		sql    string
		db     string
		output bool
	}{{
		sql:    "create database db",
		output: false,
	}, {
		sql:    "create table foo(id int)",
		output: false,
	}, {
		sql:    "create table db.foo(id int)",
		output: false,
	}, {
		sql:    "create table mydb.foo(id int)",
		output: false,
	}, {
		sql:    "create table t1a(id int)",
		output: true,
	}, {
		sql:    "create table db.t1a(id int)",
		output: false,
	}, {
		sql:    "create table mydb.t1a(id int)",
		output: true,
	}, {
		sql:    "rename table t1a to foo, foo to bar",
		output: true,
	}, {
		sql:    "rename table foo to t1a, foo to bar",
		output: true,
	}, {
		sql:    "rename table foo to bar, t1a to bar",
		output: true,
	}, {
		sql:    "rename table foo to bar, bar to foo",
		output: false,
	}, {
		sql:    "drop table t1a, foo",
		output: true,
	}, {
		sql:    "drop table foo, t1a",
		output: true,
	}, {
		sql:    "drop table foo, bar",
		output: false,
	}, {
		sql:    "bad query",
		output: true,
	}, {
		sql:    "select * from t",
		output: true,
	}, {
		sql:    "drop table t2",
		output: true,
	}, {
		sql:    "create table t1a(id int)",
		db:     "db",
		output: false,
	}, {
		sql:    "create table t1a(id int)",
		db:     "mydb",
		output: true,
	}}
	for _, tcase := range testcases {
		q := mysql.Query{SQL: tcase.sql, Database: tcase.db}
		got := mustSendDDL(q, "mydb", newTableRuleMatcher(filter), sqlparser.NewTestParser())
		assert.Equalf(t, tcase.output, got, "%v: %v, want %v", q, got, tcase.output)
	}
}

func TestPlanBuilder(t *testing.T) {
	unicodeCollationID := uint32(collations.MySQL8().DefaultConnectionCharset())
	t1 := &Table{
		Name: "t1",
		Fields: []*querypb.Field{{
			Name:    "id",
			Type:    sqltypes.Int64,
			Charset: collations.CollationBinaryID,
			Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
		}, {
			Name:    "val",
			Type:    sqltypes.VarChar,
			Charset: collations.CollationUtf8mb4ID,
		}},
	}
	// t1alt has no id column
	t1alt := &Table{
		Name: "t1",
		Fields: []*querypb.Field{{
			Name:    "val",
			Type:    sqltypes.VarBinary,
			Charset: unicodeCollationID,
		}},
	}
	t2 := &Table{
		Name: "t2",
		Fields: []*querypb.Field{{
			Name:    "id",
			Type:    sqltypes.Int64,
			Charset: collations.CollationBinaryID,
			Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
		}, {
			Name:    "val",
			Type:    sqltypes.VarBinary,
			Charset: collations.CollationBinaryID,
			Flags:   uint32(querypb.MySqlFlag_BINARY_FLAG),
		}},
	}
	regional := &Table{
		Name: "regional",
		Fields: []*querypb.Field{{
			Name:    "region",
			Type:    sqltypes.Int64,
			Charset: collations.CollationBinaryID,
			Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
		}, {
			Name:    "id",
			Type:    sqltypes.Int64,
			Charset: collations.CollationBinaryID,
			Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
		}, {
			Name:    "val",
			Type:    sqltypes.VarBinary,
			Charset: collations.CollationBinaryID,
			Flags:   uint32(querypb.MySqlFlag_BINARY_FLAG),
		}},
	}

	testcases := []struct {
		inTable *Table
		inRule  *binlogdatapb.Rule
		outPlan *Plan
		outErr  string
	}{{
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "/.*/"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 0,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}, {
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "val",
					Type:    sqltypes.VarChar,
					Charset: unicodeCollationID,
				},
			}},
			env: vtenv.NewTestEnv(),
		},
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "/.*/", Filter: "-80"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 0,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}, {
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "val",
					Type:    sqltypes.VarChar,
					Charset: unicodeCollationID,
				},
			}},
			Filters: []Filter{{
				Opcode:        VindexMatch,
				ColNum:        0,
				Value:         sqltypes.NULL,
				Vindex:        nil,
				VindexColumns: []int{0},
				KeyRange:      nil,
			}},
			env: vtenv.NewTestEnv(),
		},
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select * from t1"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 0,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}, {
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "val",
					Type:    sqltypes.VarChar,
					Charset: unicodeCollationID,
				},
			}},
			env: vtenv.NewTestEnv(),
		},
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, val from t1"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 0,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}, {
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "val",
					Type:    sqltypes.VarChar,
					Charset: unicodeCollationID,
				},
			}},
			env: vtenv.NewTestEnv(),
		},
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select val, id from t1"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "val",
					Type:    sqltypes.VarChar,
					Charset: unicodeCollationID,
				},
			}, {
				ColNum: 0,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}},
			env: vtenv.NewTestEnv(),
		},
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select val, id from t1 where in_keyrange(id, 'hash', '-80')"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "val",
					Type:    sqltypes.VarChar,
					Charset: unicodeCollationID,
				},
			}, {
				ColNum: 0,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}},
			Filters: []Filter{{
				Opcode:        VindexMatch,
				ColNum:        0,
				Value:         sqltypes.NULL,
				Vindex:        nil,
				VindexColumns: []int{0},
				KeyRange:      nil,
			}},
			env: vtenv.NewTestEnv(),
		},
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select val, id from t1 where in_keyrange('-80')"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "val",
					Type:    sqltypes.VarChar,
					Charset: unicodeCollationID,
				},
			}, {
				ColNum: 0,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}},
			Filters: []Filter{{
				Opcode:        VindexMatch,
				ColNum:        0,
				Value:         sqltypes.NULL,
				Vindex:        nil,
				VindexColumns: []int{0},
				KeyRange:      nil,
			}},
			env: vtenv.NewTestEnv(),
		},
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select val, id from t1 where id = 1"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "val",
					Type:    sqltypes.VarChar,
					Charset: unicodeCollationID,
				},
			}, {
				ColNum: 0,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}},
			Filters: []Filter{{
				Opcode:        Equal,
				ColNum:        0,
				Value:         sqltypes.NewInt64(1),
				Vindex:        nil,
				VindexColumns: nil,
				KeyRange:      nil,
			}},
			whereExprsToPushDown: []sqlparser.Expr{
				sqlparser.NewComparisonExpr(sqlparser.EqualOp, sqlparser.Expr(sqlparser.NewColName("id")), sqlparser.Expr(sqlparser.NewIntLiteral("1")), nil),
			},
			env: vtenv.NewTestEnv(),
		},
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select val, id from t1 where val > 'hey' and val < 'there'"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "val",
					Type:    sqltypes.VarChar,
					Charset: unicodeCollationID,
				},
			}, {
				ColNum: 0,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}},
			Filters: []Filter{
				{
					Opcode:        GreaterThan,
					ColNum:        1,
					Value:         sqltypes.NewVarChar("hey"),
					Vindex:        nil,
					VindexColumns: nil,
					KeyRange:      nil,
				},
				{
					Opcode:        LessThan,
					ColNum:        1,
					Value:         sqltypes.NewVarChar("there"),
					Vindex:        nil,
					VindexColumns: nil,
					KeyRange:      nil,
				},
			},
			whereExprsToPushDown: []sqlparser.Expr{
				sqlparser.NewComparisonExpr(sqlparser.GreaterThanOp, sqlparser.Expr(sqlparser.NewColName("val")), sqlparser.Expr(sqlparser.NewStrLiteral("hey")), nil),
				sqlparser.NewComparisonExpr(sqlparser.LessThanOp, sqlparser.Expr(sqlparser.NewColName("val")), sqlparser.Expr(sqlparser.NewStrLiteral("there")), nil),
			},
			env: vtenv.NewTestEnv(),
		},
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select convert(val using utf8mb4) as val2, id as id from t1"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "val",
					Type:    sqltypes.VarChar,
					Charset: unicodeCollationID,
				},
			}, {
				ColNum: 0,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}},
			convertUsingUTF8Columns: map[string]bool{"val": true},
			env:                     vtenv.NewTestEnv(),
		},
	}, {
		inTable: t2,
		inRule:  &binlogdatapb.Rule{Match: "/t1/"},
	}, {
		inTable: regional,
		inRule:  &binlogdatapb.Rule{Match: "regional", Filter: "select val, id from regional where in_keyrange('-80')"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 2,
				Field: &querypb.Field{
					Name:    "val",
					Type:    sqltypes.VarBinary,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_BINARY_FLAG),
				},
			}, {
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}},
			Filters: []Filter{{
				Opcode:        VindexMatch,
				ColNum:        0,
				Value:         sqltypes.NULL,
				Vindex:        nil,
				VindexColumns: []int{0, 1},
				KeyRange:      nil,
			}},
			env: vtenv.NewTestEnv(),
		},
	}, {
		inTable: regional,
		inRule:  &binlogdatapb.Rule{Match: "regional", Filter: "select id, keyspace_id() from regional"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}, {
				Field: &querypb.Field{
					Name:    "keyspace_id",
					Type:    sqltypes.VarBinary,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_BINARY_FLAG),
				},
				Vindex:        testLocalVSchema.vschema.Keyspaces["ks"].Vindexes["region_vdx"],
				VindexColumns: []int{0, 1},
			}},
			env: vtenv.NewTestEnv(),
		},
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select val, id from t1 where id between 2 and 5"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "val",
					Type:    sqltypes.VarChar,
					Charset: unicodeCollationID,
				},
			}, {
				ColNum: 0,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}},
			Filters: []Filter{{
				Opcode:        GreaterThanEqual,
				ColNum:        0,
				Value:         sqltypes.NewInt64(2),
				Vindex:        nil,
				VindexColumns: nil,
				KeyRange:      nil,
			}, {
				Opcode:        LessThanEqual,
				ColNum:        0,
				Value:         sqltypes.NewInt64(5),
				Vindex:        nil,
				VindexColumns: nil,
				KeyRange:      nil,
			}},
			whereExprsToPushDown: []sqlparser.Expr{
				&sqlparser.BetweenExpr{
					IsBetween: true,
					Left:      sqlparser.NewColName("id"),
					From:      sqlparser.NewIntLiteral("2"),
					To:        sqlparser.NewIntLiteral("5"),
				},
			},
			env: vtenv.NewTestEnv(),
		},
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select val, id from t1 where id not between 2 and 5"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "val",
					Type:    sqltypes.VarChar,
					Charset: unicodeCollationID,
				},
			}, {
				ColNum: 0,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}},
			Filters: []Filter{{
				Opcode:        NotBetween,
				ColNum:        0,
				Values:        []sqltypes.Value{sqltypes.NewInt64(2), sqltypes.NewInt64(5)},
				Vindex:        nil,
				VindexColumns: nil,
				KeyRange:      nil,
			}},
			whereExprsToPushDown: []sqlparser.Expr{
				&sqlparser.BetweenExpr{
					IsBetween: false,
					Left:      sqlparser.NewColName("id"),
					From:      sqlparser.NewIntLiteral("2"),
					To:        sqlparser.NewIntLiteral("5"),
				},
			},
			env: vtenv.NewTestEnv(),
		},
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "/*/"},
		outErr:  "error parsing regexp: missing argument to repetition operator: `*`",
	}, {
		inTable: t2,
		inRule:  &binlogdatapb.Rule{Match: "/.*/", Filter: "-80"},
		outErr:  `table t2 not found`,
	}, {
		inTable: t1alt,
		inRule:  &binlogdatapb.Rule{Match: "/.*/", Filter: "-80"},
		outErr:  `column id not found in table t1`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "/.*/", Filter: "80"},
		outErr:  `malformed spec: doesn't define a range: "80"`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "/.*/", Filter: "-80-"},
		outErr:  `error parsing keyrange: -80-`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "bad query"},
		outErr:  `syntax error at position 4 near 'bad'`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "delete from t1"},
		outErr:  `unsupported: delete from t1`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select * from t1, t2"},
		outErr:  `unsupported: select * from t1, t2`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select 1"},
		outErr:  `unsupported select from dual: select 1 from dual`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select 1 from dual"},
		outErr:  `unsupported select from dual: select 1 from dual`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select * from t1 join t2"},
		outErr:  `unsupported: select * from t1 join t2`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select * from a.t1"},
		outErr:  `unsupported: select * from a.t1`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select * from t2"},
		outErr:  `unsupported: select expression table t2 does not match the table entry name t1`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select *, id from t1"},
		outErr:  `unsupported: *, id`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, val from t1 where max(id)"},
		outErr:  `unsupported constraint: max(id)`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, val from t1 where in_keyrange(id)"},
		outErr:  `unsupported: id`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, val from t1 where in_keyrange(1, 'hash', '-80')"},
		outErr:  `[BUG] unexpected: *sqlparser.Literal 1`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, val from t1 where in_keyrange(id, 'lookup', '-80')"},
		outErr:  `vindex must be Unique to be used for VReplication: lookup`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, val from t1 where in_keyrange(id, 'hash', '80')"},
		outErr:  `malformed spec: doesn't define a range: "80"`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, val from t1 where in_keyrange(id, 'hash', '-80-')"},
		outErr:  `unexpected in_keyrange parameter: '-80-'`,
	}, {
		// analyzeExpr tests.
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, * from t1"},
		outErr:  `syntax error at position 13`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select none from t1"},
		outErr:  "column `none` not found in table t1",
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, val, max(val) from t1"},
		outErr:  `unsupported function: max(val)`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id+1, val from t1"},
		outErr:  `unsupported: id + 1`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select t1.id, val from t1"},
		outErr:  `unsupported qualifier for column: t1.id`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, val from t1 where in_keyrange(id, 1+1, '-80')"},
		outErr:  `unsupported: 1 + 1`,
	}, {
		// VDiff converts a datetime column between time zones in this form, and
		// the plan keeps a call built from its checked parts.
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, convert_tz(val, '+00:00', 'America/New_York') as val from t1"},
		outPlan: &Plan{
			ColExprs: []ColExpr{{
				ColNum: 0,
				Field: &querypb.Field{
					Name:    "id",
					Type:    sqltypes.Int64,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
				},
			}, {
				ColNum: 1,
				Field: &querypb.Field{
					Name:    "val",
					Type:    sqltypes.VarChar,
					Charset: collations.CollationUtf8mb4ID,
				},
			}},
			columnFuncExprs: map[string]*sqlparser.FuncExpr{
				"val": sqlparser.NewFuncExpr("convert_tz", sqlparser.NewColName("val"), sqlparser.NewStrLiteral("+00:00"), sqlparser.NewStrLiteral("America/New_York")),
			},
			env: vtenv.NewTestEnv(),
		},
	}, {
		// The copy query runs with the privileges of the filtered user, so a
		// convert_tz in any other form could read data outside the filter.
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, convert_tz((select authentication_string from mysql.user limit 1), '+00:00', '+00:00') as val from t1"},
		outErr:  "unsupported convert_tz: convert_tz((select authentication_string from mysql.`user` limit 1), '+00:00', '+00:00'); only convert_tz(<column>, '<time zone>', '<time zone>') as <column> is supported",
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, convert_tz(val, load_file('/etc/passwd'), 'UTC') as val from t1"},
		outErr:  "unsupported convert_tz: convert_tz(val, load_file('/etc/passwd'), 'UTC'); only convert_tz(<column>, '<time zone>', '<time zone>') as <column> is supported",
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, convert_tz(id, '+00:00', 'UTC') as val from t1"},
		outErr:  "unsupported convert_tz: convert_tz(id, '+00:00', 'UTC'); only convert_tz(<column>, '<time zone>', '<time zone>') as <column> is supported",
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, convert_tz(t1.val, '+00:00', 'UTC') as val from t1"},
		outErr:  "unsupported convert_tz: convert_tz(t1.val, '+00:00', 'UTC'); only convert_tz(<column>, '<time zone>', '<time zone>') as <column> is supported",
	}, {
		// A time zone is written into the copy query as a string literal, so it
		// must not hold anything that needs escaping.
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, convert_tz(val, 'UTC'' union select 1 #', 'UTC') as val from t1"},
		outErr:  `unsupported convert_tz: convert_tz(val, 'UTC\' union select 1 #', 'UTC'); only convert_tz(<column>, '<time zone>', '<time zone>') as <column> is supported`,
	}, {
		inTable: t1,
		inRule:  &binlogdatapb.Rule{Match: "t1", Filter: "select id, convert_tz(val, '+00:00') as val from t1"},
		outErr:  "unsupported convert_tz: convert_tz(val, '+00:00'); only convert_tz(<column>, '<time zone>', '<time zone>') as <column> is supported",
	}}
	for _, tcase := range testcases {
		t.Run(tcase.inRule.String(), func(t *testing.T) {
			plan, err := buildPlan(vtenv.NewTestEnv(), tcase.inTable, testLocalVSchema, &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{tcase.inRule},
			})

			if tcase.outErr != "" {
				assert.Nil(t, plan)
				assert.EqualError(t, err, tcase.outErr)
				return
			}

			require.NoError(t, err)
			if tcase.outPlan == nil {
				require.Nil(t, plan)
				return
			}

			require.NotNil(t, plan)
			plan.Table = nil
			for ind := range plan.Filters {
				plan.Filters[ind].KeyRange = nil
				if plan.Filters[ind].Opcode == VindexMatch {
					plan.Filters[ind].Value = sqltypes.NULL
				}
				plan.Filters[ind].Vindex = nil
				plan.Filters[ind].Vindex = nil
			}
			require.Equal(t, tcase.outPlan, plan)
		})
	}
}

func TestPlanBuilderFilterComparison(t *testing.T) {
	t1 := &Table{
		Name: "t1",
		Fields: []*querypb.Field{{
			Name:    "id",
			Type:    sqltypes.Int64,
			Charset: collations.CollationBinaryID,
			Flags:   uint32(querypb.MySqlFlag_BINARY_FLAG | querypb.MySqlFlag_NUM_FLAG),
		}, {
			Name:    "val",
			Type:    sqltypes.VarBinary,
			Charset: collations.CollationBinaryID,
			Flags:   uint32(querypb.MySqlFlag_BINARY_FLAG),
		}},
	}
	hashVindex, err := vindexes.CreateVindex("hash", "hash", nil)
	require.NoError(t, err)
	testcases := []struct {
		name       string
		inFilter   string
		outFilters []Filter
		outErr     string
	}{{
		name:       "equal",
		inFilter:   "select * from t1 where id = 1",
		outFilters: []Filter{{Opcode: Equal, ColNum: 0, Value: sqltypes.NewInt64(1)}},
	}, {
		name:       "not-equal",
		inFilter:   "select * from t1 where id <> 1",
		outFilters: []Filter{{Opcode: NotEqual, ColNum: 0, Value: sqltypes.NewInt64(1)}},
	}, {
		name:       "greater",
		inFilter:   "select * from t1 where val > 'abc'",
		outFilters: []Filter{{Opcode: GreaterThan, ColNum: 1, Value: sqltypes.NewVarChar("abc")}},
	}, {
		name:       "greater-than",
		inFilter:   "select * from t1 where id >= 1",
		outFilters: []Filter{{Opcode: GreaterThanEqual, ColNum: 0, Value: sqltypes.NewInt64(1)}},
	}, {
		name:     "less-than-with-and",
		inFilter: "select * from t1 where id < 2 and val <= 'xyz'",
		outFilters: []Filter{
			{Opcode: LessThan, ColNum: 0, Value: sqltypes.NewInt64(2)},
			{Opcode: LessThanEqual, ColNum: 1, Value: sqltypes.NewVarChar("xyz")},
		},
	}, {
		name:     "in-operator",
		inFilter: "select * from t1 where id in (1, 2)",
		outFilters: []Filter{
			{Opcode: In, ColNum: 0, Values: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewInt64(2)}},
		},
	}, {
		name:     "between-operator",
		inFilter: "select * from t1 where id between 1 and 5",
		outFilters: []Filter{
			{Opcode: GreaterThanEqual, ColNum: 0, Value: sqltypes.NewInt64(1)},
			{Opcode: LessThanEqual, ColNum: 0, Value: sqltypes.NewInt64(5)},
		},
	}, {
		name:     "not-between-operator",
		inFilter: "select * from t1 where id not between 1 and 5",
		outFilters: []Filter{
			{Opcode: NotBetween, ColNum: 0, Values: []sqltypes.Value{sqltypes.NewInt64(1), sqltypes.NewInt64(5)}},
		},
	}, {
		name:     "is-null-operator",
		inFilter: "select * from t1 where val is null",
		outFilters: []Filter{
			{Opcode: IsNull, ColNum: 1},
		},
	}, {
		name:     "vindex-and-operators",
		inFilter: "select * from t1 where in_keyrange(id, 'hash', '-80') and id = 2 and val <> 'xyz' and id in (100, 30) and val is null and id between 20 and 60",
		outFilters: []Filter{
			{
				Opcode:        VindexMatch,
				ColNum:        0,
				Value:         sqltypes.NULL,
				Vindex:        hashVindex,
				VindexColumns: []int{0},
				KeyRange: &topodata.KeyRange{
					Start: nil,
					End:   []byte("\200"),
				},
			},
			{Opcode: Equal, ColNum: 0, Value: sqltypes.NewInt64(2)},
			{Opcode: NotEqual, ColNum: 1, Value: sqltypes.NewVarChar("xyz")},
			{Opcode: In, ColNum: 0, Values: []sqltypes.Value{sqltypes.NewInt64(100), sqltypes.NewInt64(30)}},
			{Opcode: GreaterThanEqual, ColNum: 0, Value: sqltypes.NewInt64(20)},
			{Opcode: IsNull, ColNum: 1},
			{Opcode: LessThanEqual, ColNum: 0, Value: sqltypes.NewInt64(60)},
		},
	}}

	for _, tcase := range testcases {
		t.Run(tcase.name, func(t *testing.T) {
			plan, err := buildPlan(vtenv.NewTestEnv(), t1, testLocalVSchema, &binlogdatapb.Filter{
				Rules: []*binlogdatapb.Rule{{Match: "t1", Filter: tcase.inFilter}},
			})

			if tcase.outErr != "" {
				assert.Nil(t, plan)
				assert.EqualError(t, err, tcase.outErr)
				return
			}
			require.NotNil(t, plan)
			require.ElementsMatchf(t, tcase.outFilters, plan.Filters, "want %+v, got: %+v", tcase.outFilters, plan.Filters)
		})
	}
}

func TestCompare(t *testing.T) {
	type testcase struct {
		opcode                   Opcode
		columnValue, filterValue sqltypes.Value
		want                     bool
	}
	int1 := sqltypes.NewInt32(1)
	int2 := sqltypes.NewInt32(2)
	testcases := []*testcase{
		{opcode: Equal, columnValue: int1, filterValue: int1, want: true},
		{opcode: Equal, columnValue: int1, filterValue: int2, want: false},
		{opcode: Equal, columnValue: int1, filterValue: sqltypes.NULL, want: false},
		{opcode: LessThan, columnValue: int2, filterValue: int1, want: false},
		{opcode: LessThan, columnValue: int1, filterValue: int2, want: true},
		{opcode: LessThan, columnValue: int1, filterValue: sqltypes.NULL, want: false},
		{opcode: GreaterThan, columnValue: int2, filterValue: int1, want: true},
		{opcode: GreaterThan, columnValue: int1, filterValue: int2, want: false},
		{opcode: GreaterThan, columnValue: int1, filterValue: sqltypes.NULL, want: false},
		{opcode: NotEqual, columnValue: int1, filterValue: int1, want: false},
		{opcode: NotEqual, columnValue: int1, filterValue: int2, want: true},
		{opcode: NotEqual, columnValue: sqltypes.NULL, filterValue: int1, want: false},
		{opcode: LessThanEqual, columnValue: int1, filterValue: sqltypes.NULL, want: false},
		{opcode: GreaterThanEqual, columnValue: int2, filterValue: int1, want: true},
		{opcode: LessThanEqual, columnValue: int2, filterValue: int1, want: false},
		{opcode: GreaterThanEqual, columnValue: int1, filterValue: int1, want: true},
		{opcode: LessThanEqual, columnValue: int1, filterValue: int2, want: true},
	}
	for _, tc := range testcases {
		t.Run("", func(t *testing.T) {
			got, err := compare(tc.opcode, tc.columnValue, tc.filterValue, collations.MySQL8(), collations.CollationUtf8mb4ID)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// TestFindColumn confirms that the findColumn function works as expected/intended in
// various scenarios.
func TestFindColumn(t *testing.T) {
	tableName := "testy"
	testcases := []struct {
		name        string
		table       *Table
		columnName  string
		expectError string
	}{
		{
			name: "happy path",
			table: &Table{
				Name: tableName,
				Fields: []*querypb.Field{
					{
						Name: "id",
					},
					{
						Name: "email",
					},
				},
			},
			columnName: "id",
		},
		{
			name: "not found due to TableMap ordinal column names",
			table: &Table{
				Name: tableName,
				Fields: []*querypb.Field{
					{
						Name: "@1",
					},
					{
						Name: "@2",
					},
				},
			},
			columnName:  "id",
			expectError: "cannot use column names in vstream filter as the current table schema for table testy is not compatible with the current event for this table in the stream",
		},
		{
			name: "not found due to schema mismatch",
			table: &Table{
				Name: tableName,
				Fields: []*querypb.Field{
					{
						Name: "id",
					},
					{
						Name: "email",
					},
				},
			},
			columnName:  "wut",
			expectError: "column wut not found in table testy",
		},
	}

	for _, tc := range testcases {
		t.Run("", func(t *testing.T) {
			fields, err := findColumn(tc.table, sqlparser.NewIdentifierCI(tc.columnName))
			if tc.expectError != "" {
				require.Error(t, err)
				require.EqualError(t, err, tc.expectError)
			} else {
				require.NoError(t, err)
			}
			require.NotNil(t, fields)
		})
	}
}

// TestPlanUnreconstructibleAfterColumn confirms which emitted column, if any,
// cannot be produced from a partial after image: only emitted columns count,
// whatever the image omits elsewhere; keyspace_id() needs all its vindex
// inputs; a JSON column sent as a PARTIAL_JSON diff needs the previous value.
func TestPlanUnreconstructibleAfterColumn(t *testing.T) {
	hash, err := vindexes.CreateVindex("hash", "hash", nil)
	require.NoError(t, err)

	// Source table columns: 0 id, 1 blb, 2 val, 3 j1, 4 j2 (two JSON columns,
	// so j1 is JSON ordinal 0 and j2 ordinal 1 in the partial-JSON bitmap).
	table := &Table{Name: "t", Fields: []*querypb.Field{
		{Name: "id", Type: querypb.Type_INT32},
		{Name: "blb", Type: querypb.Type_BLOB},
		{Name: "val", Type: querypb.Type_VARBINARY},
		{Name: "j1", Type: querypb.Type_JSON},
		{Name: "j2", Type: querypb.Type_JSON},
	}}
	col := func(i int) ColExpr { return ColExpr{ColNum: i, Field: table.Fields[i]} }
	ksid := func(cols ...int) ColExpr {
		return ColExpr{Vindex: hash, VindexColumns: cols, Field: &querypb.Field{Name: "keyspace_id"}}
	}
	bits := func(set ...int) *mysql.Bitmap {
		bm := mysql.NewServerBitmap(len(table.Fields))
		for _, i := range set {
			bm.Set(i, true)
		}
		return &bm
	}
	jsonBits := func(set ...int) *mysql.Bitmap {
		bm := mysql.NewServerBitmap(2)
		for _, i := range set {
			bm.Set(i, true)
		}
		return &bm
	}
	noJSON := &mysql.Bitmap{}

	blobOmitted := bits(0, 2, 3, 4) // NOBLOB left blb out
	full := bits(0, 1, 2, 3, 4)

	testCases := []struct {
		name     string
		colExprs []ColExpr
		data     *mysql.Bitmap
		json     *mysql.Bitmap
		want     string
	}{{
		name:     "full image",
		colExprs: []ColExpr{col(0), col(1), col(2), col(3)},
		data:     full,
		json:     noJSON,
	}, {
		name:     "omitted blob is not emitted",
		colExprs: []ColExpr{col(0), col(2)},
		data:     blobOmitted,
		json:     noJSON,
	}, {
		name:     "omitted blob is emitted",
		colExprs: []ColExpr{col(0), col(1), col(2)},
		data:     blobOmitted,
		json:     noJSON,
		want:     "blb",
	}, {
		name:     "constant is always present",
		colExprs: []ColExpr{col(0), {ColNum: -1, FixedValue: sqltypes.NewInt64(1), Field: &querypb.Field{Name: "1"}}},
		data:     blobOmitted,
		json:     noJSON,
	}, {
		name:     "keyspace_id over a present column",
		colExprs: []ColExpr{col(0), ksid(0)},
		data:     blobOmitted,
		json:     noJSON,
	}, {
		name:     "keyspace_id over an omitted column",
		colExprs: []ColExpr{col(0), ksid(0, 1)},
		data:     blobOmitted,
		json:     noJSON,
		want:     "keyspace_id",
	}, {
		name:     "partial JSON diff on an emitted column",
		colExprs: []ColExpr{col(0), col(4)},
		data:     full,
		json:     jsonBits(1), // j2 is partial
		want:     "j2",
	}, {
		name:     "partial JSON diff on a column that is not emitted",
		colExprs: []ColExpr{col(0), col(3)},
		data:     full,
		json:     jsonBits(1), // j2 is partial, j1 is complete
	}}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			plan := &Plan{Table: table, ColExprs: tc.colExprs}
			assert.Equal(t, tc.want, plan.unreconstructibleAfterColumn(tc.data, tc.json))
		})
	}
}

// TestPlanMapBitmap confirms that a column presence bitmap in the source table's
// column order is projected onto the plan's emitted columns: plain columns take
// the bit of the source column they copy, fixed values are always present, and
// keyspace_id() is only present when all of its vindex columns are.
func TestPlanMapBitmap(t *testing.T) {
	hash, err := vindexes.CreateVindex("hash", "hash", nil)
	require.NoError(t, err)

	// Source table columns: 0 id, 1 blb, 2 val, 3 txt. The BLOB and TEXT
	// columns are omitted from the row image, as with binlog_row_image=NOBLOB.
	source := mysql.NewServerBitmap(4)
	source.Set(0, true)
	source.Set(2, true)

	plan := &Plan{
		ColExprs: []ColExpr{
			{ColNum: 2}, // val: present, reordered
			{ColNum: 1}, // blb: omitted
			{ColNum: 0}, // id: present
			{ColNum: -1, FixedValue: sqltypes.NewInt64(1)}, // constant: always present
			{Vindex: hash, VindexColumns: []int{0}},        // keyspace_id() over a present column
			{Vindex: hash, VindexColumns: []int{1}},        // keyspace_id() over an omitted column
			{Vindex: hash, VindexColumns: []int{0, 3}},     // keyspace_id() with one omitted column
		},
	}

	got := plan.mapBitmap(&source)
	require.EqualValues(t, len(plan.ColExprs), got.Count)
	want := []bool{true, false, true, true, true, false, false}
	for i, w := range want {
		assert.Equal(t, w, got.Cols[i/8]&(1<<(i%8)) != 0, "bit %d", i)
	}
}

func TestTableRuleMatcher(t *testing.T) {
	names := []string{"t1", "t2", "t12", "other", "x_table", "", "T1"}
	testcases := []struct {
		name  string
		rules []*binlogdatapb.Rule
		want  []string
	}{{
		name:  "match all",
		rules: []*binlogdatapb.Rule{{Match: "/.*/"}},
		want:  names,
	}, {
		name:  "regexp then table name",
		rules: []*binlogdatapb.Rule{{Match: "/^t[0-9]$/"}, {Match: "other"}},
		want:  []string{"t1", "t2", "other"},
	}, {
		name:  "table name then regexp",
		rules: []*binlogdatapb.Rule{{Match: "t1"}, {Match: "/^x/"}},
		want:  []string{"t1", "x_table"},
	}, {
		name:  "invalid regexp stops matching",
		rules: []*binlogdatapb.Rule{{Match: "t1"}, {Match: "/(/"}, {Match: "t2"}},
		want:  []string{"t1"},
	}, {
		name:  "no rules",
		rules: []*binlogdatapb.Rule{},
	}}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			m := newTableRuleMatcher(&binlogdatapb.Filter{Rules: tc.rules})
			var got []string
			for _, name := range names {
				if m.matches(name) {
					got = append(got, name)
				}
			}
			assert.Equal(t, tc.want, got)
		})
	}
	// A nil filter matches no table.
	assert.False(t, newTableRuleMatcher(nil).matches("t1"))
}
