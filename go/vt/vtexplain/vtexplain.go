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

// Package vtexplain analyzes a set of sql statements and returns the
// corresponding vtgate and vttablet query plans that will be executed
// on the given statements
package vtexplain

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vtenv"

	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/vtgate"

	"vitess.io/vitess/go/jsonutil"
	"vitess.io/vitess/go/sync2"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/engine"

	querypb "vitess.io/vitess/go/vt/proto/query"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
)

var batchInterval = 10 * time.Millisecond

func init() {
	servenv.OnParseFor("vtexplain", func(fs *pflag.FlagSet) {
		fs.DurationVar(&batchInterval, "batch-interval", 10*time.Millisecond, "Interval between logical time slots.")
	})
}

const (
	Cell = "explainCell"

	// ModeMulti is the default mode with autocommit implemented at vtgate
	ModeMulti = "multi"

	// ModeTwoPC enables the twopc feature
	ModeTwoPC = "twopc"
)

type (
	// ExecutorMode controls the mode of operation for the vtexplain simulator
	ExecutorMode string

	// Options to control the explain process
	Options struct {
		// NumShards indicates the number of shards in the topology
		NumShards int

		// PlannerVersion indicates whether or not we should use the Gen4 planner
		PlannerVersion querypb.ExecuteOptions_PlannerVersion

		// ReplicationMode must be set to either "ROW" or "STATEMENT" before
		// initialization
		ReplicationMode string

		// Normalize controls whether or not vtgate does query normalization
		Normalize bool

		// ExecutionMode must be set to one of the modes above
		ExecutionMode string

		// StrictDDL is used in unit tests only to verify that the schema
		// is parsed properly.
		StrictDDL bool

		// Target is used to override the "database" target in the
		// vtgate session to simulate `USE <target>`
		Target string
	}

	// TabletQuery defines a query that was sent to a given tablet and how it was
	// processed in mysql
	TabletQuery struct {
		// Logical time of the query
		Time int

		// SQL command sent to the given tablet
		SQL string

		// BindVars sent with the command
		BindVars map[string]*querypb.BindVariable
	}

	// MysqlQuery defines a query that was sent to a given tablet and how it was
	// processed in mysql
	MysqlQuery struct {
		// Sequence number of the query
		Time int

		// SQL command sent to the given tablet
		SQL string
	}

	// Explain defines how vitess will execute a given sql query, including the vtgate
	// query plans and all queries run on each tablet.
	Explain struct {
		// original sql statement
		SQL string

		// the vtgate plan(s)
		Plans []*engine.Plan

		// list of queries / bind vars sent to each tablet
		TabletActions map[string]*TabletActions
	}

	outputQuery struct {
		tablet string
		Time   int
		sql    string
	}

	VTExplain struct {
		explainTopo    *ExplainTopo
		vtgateExecutor *vtgate.Executor
		healthCheck    *discovery.FakeHealthCheck
		vtgateSession  *vtgatepb.Session
		spMap          map[string]string
		spCount        int

		// time simulator
		batchTime       *sync2.Batcher
		globalTabletEnv *tabletEnv

		env *vtenv.Environment
	}
)

// MarshalJSON renders the json structure
func (tq *TabletQuery) MarshalJSON() ([]byte, error) {
	// Convert Bindvars to strings for nicer output
	bindVars := make(map[string]string)
	var buf strings.Builder
	for k, v := range tq.BindVars {
		buf.Reset()
		sqlparser.EncodeValue(&buf, v)
		bindVars[k] = buf.String()
	}

	return jsonutil.MarshalNoEscape(&struct {
		Time     int
		SQL      string
		BindVars map[string]string
	}{
		Time:     tq.Time,
		SQL:      tq.SQL,
		BindVars: bindVars,
	})
}

// TabletActions contains the set of operations done by a given tablet
type TabletActions struct {
	// Queries sent from vtgate to the tablet
	TabletQueries []*TabletQuery

	// Queries that were run on mysql
	MysqlQueries []*MysqlQuery
}

// Init sets up the fake execution environment
func Init(ctx context.Context, env *vtenv.Environment, ts *topo.Server, vSchemaStr, sqlSchema, ksShardMapStr string, opts *Options, srvTopoCounts *stats.CountersWithSingleLabel) (*VTExplain, error) {
	// Verify options
	if opts.ReplicationMode != "ROW" && opts.ReplicationMode != "STATEMENT" {
		return nil, fmt.Errorf("invalid replication mode \"%s\"", opts.ReplicationMode)
	}

	parsedDDLs, err := parseSchema(sqlSchema, opts, env.Parser())
	if err != nil {
		return nil, fmt.Errorf("parseSchema: %v", err)
	}

	tabletEnv, err := newTabletEnvironment(parsedDDLs, opts, env.CollationEnv())
	if err != nil {
		return nil, fmt.Errorf("initTabletEnvironment: %v", err)
	}
	vte := &VTExplain{
		vtgateSession: &vtgatepb.Session{
			TargetString: "",
			Autocommit:   true,
			// Ask the tablets for full field metadata, as VTGate does for
			// MySQL protocol clients. Without it the tablets strip the
			// collation from text fields, and merging the column types of a
			// UNION fails when a text column meets a NULL or numeric one.
			Options: &querypb.ExecuteOptions{
				IncludedFields: querypb.ExecuteOptions_ALL,
			},
		},
		env: env,
	}
	vte.setGlobalTabletEnv(tabletEnv)
	err = vte.initVtgateExecutor(ctx, ts, vSchemaStr, ksShardMapStr, opts, srvTopoCounts)
	if err != nil {
		return nil, fmt.Errorf("initVtgateExecutor: %v", err.Error())
	}

	return vte, nil
}

// Stop and cleans up fake execution environment
func (vte *VTExplain) Stop() {
	if vte.vtgateExecutor != nil {
		vte.vtgateExecutor.Close()
	}

	// Cleanup all created fake dbs.
	if vte.explainTopo != nil {
		for _, conn := range vte.explainTopo.TabletConns {
			conn.tsv.StopService()
			conn.tsv.Close(context.Background())
		}
		for _, conn := range vte.explainTopo.TabletConns {
			conn.db.Close()
		}
	}
}

func parseSchema(sqlSchema string, opts *Options, parser *sqlparser.Parser) ([]sqlparser.DDLStatement, error) {
	parsedDDLs := make([]sqlparser.DDLStatement, 0, 16)
	for {
		sql, rem, err := parser.SplitStatement(sqlSchema)
		sqlSchema = rem
		if err != nil {
			return nil, err
		}
		if sql == "" {
			break
		}
		sql, _ = parser.SplitMarginComments(sql)
		if sql == "" {
			continue
		}

		var stmt sqlparser.Statement
		if opts.StrictDDL {
			stmt, err = parser.ParseStrictDDL(sql)
			if err != nil {
				return nil, err
			}
		} else {
			stmt, err = parser.Parse(sql)
			if err != nil {
				log.Error("ERROR: failed to parse sql",
					slog.String("query", sql),
					slog.Any("error", err),
					slog.String("error_code", vterrors.Code(err).String()))
				continue
			}
		}
		ddl, ok := stmt.(sqlparser.DDLStatement)
		if !ok {
			log.Info("ignoring non-DDL statement", slog.String("query", sql))
			continue
		}
		if ddl.GetAction() != sqlparser.CreateDDLAction {
			log.Info("ignoring table statement", slog.String("ddl_action", ddl.GetAction().ToString()))
			continue
		}
		if ddl.GetTableSpec() == nil && ddl.GetOptLike() == nil {
			log.Error("invalid create table statement", slog.String("query", sql))
			continue
		}
		parsedDDLs = append(parsedDDLs, ddl)
	}
	return parsedDDLs, nil
}

// Run the explain analysis on the given queries
func (vte *VTExplain) Run(sql string) ([]*Explain, error) {
	explains := make([]*Explain, 0, 16)

	var (
		rem string
		err error
	)

	for {
		// Need to strip comments in a loop to handle multiple comments
		// in a row.
		for {
			s := sqlparser.StripLeadingComments(sql)
			if s == sql {
				break
			}
			sql = s
		}

		sql, rem, err = vte.env.Parser().SplitStatement(sql)
		if err != nil {
			return nil, err
		}

		if sql != "" {
			// Reset the global time simulator unless there's an open transaction
			// in the session from the previous statement.
			if vte.vtgateSession == nil || !vte.vtgateSession.GetInTransaction() {
				vte.batchTime = sync2.NewBatcher(batchInterval)
			}
			e, err := vte.explain(sql)
			if err != nil {
				return nil, err
			}
			explains = append(explains, e)
		}

		sql = rem
		if sql == "" {
			break
		}
	}

	return explains, nil
}

func (vte *VTExplain) explain(sql string) (*Explain, error) {
	plans, tabletActions, err := vte.vtgateExecute(sql)
	if err != nil {
		return nil, err
	}

	return &Explain{
		SQL:           sql,
		Plans:         plans,
		TabletActions: tabletActions,
	}, nil
}

// ExplainsAsText returns a text representation of the explains in logical time
// order
func (vte *VTExplain) ExplainsAsText(explains []*Explain) (string, error) {
	var b strings.Builder
	for _, explain := range explains {
		fmt.Fprintf(&b, "----------------------------------------------------------------------\n")
		fmt.Fprintf(&b, "%s\n\n", explain.SQL)

		queries := make([]outputQuery, 0, 4)
		for tablet, actions := range explain.TabletActions {
			for _, q := range actions.MysqlQueries {
				// change savepoint for printing out, that are internal to vitess.
				err := vte.specialHandlingOfSavepoints(q)
				if err != nil {
					return "", err
				}
				queries = append(queries, outputQuery{
					tablet: tablet,
					Time:   q.Time,
					sql:    q.SQL,
				})
			}
		}

		// Make sure to sort first by the batch time and then by the
		// shard to avoid flakiness in the tests for parallel queries
		sort.SliceStable(queries, func(i, j int) bool {
			if queries[i].Time == queries[j].Time {
				return queries[i].tablet < queries[j].tablet
			}
			return queries[i].Time < queries[j].Time
		})

		for _, q := range queries {
			fmt.Fprintf(&b, "%d %s: %s\n", q.Time, q.tablet, q.sql)
		}
		fmt.Fprintf(&b, "\n")
	}
	fmt.Fprintf(&b, "----------------------------------------------------------------------\n")
	return b.String(), nil
}

func (vte *VTExplain) specialHandlingOfSavepoints(q *MysqlQuery) error {
	if !strings.HasPrefix(q.SQL, "savepoint") {
		return nil
	}

	stmt, err := vte.env.Parser().Parse(q.SQL)
	if err != nil {
		return err
	}

	sp, ok := stmt.(*sqlparser.Savepoint)
	if !ok {
		return fmt.Errorf("savepoint expected, got: %s", q.SQL)
	}
	if !strings.Contains(sp.Name.String(), "_vt") {
		return nil
	}

	if vte.spMap == nil {
		vte.spMap = map[string]string{}
	}
	spName := vte.spMap[sp.Name.String()]
	if spName == "" {
		spName = fmt.Sprintf("x%d", vte.spCount+1)
		vte.spMap[sp.Name.String()] = spName
		vte.spCount++
	}
	sp.Name = sqlparser.NewIdentifierCI(spName)
	q.SQL = sqlparser.String(sp)

	return nil
}

// ExplainsAsJSON returns a json representation of the explains
func ExplainsAsJSON(explains []*Explain) string {
	explainJSON, _ := jsonutil.MarshalIndentNoEscape(explains, "", "    ")
	return string(explainJSON)
}
