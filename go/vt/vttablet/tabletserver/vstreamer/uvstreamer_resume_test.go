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

package vstreamer

import (
	"context"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/vttablet/tabletserver/throttle/throttlerapp"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
)

// copyClient is a VStream client that applies every event. It keeps the position and the TablePKs as VTGate does.
type copyClient struct {
	pos           string
	tablePKs      []*binlogdatapb.TableLastPK
	rows          map[string]map[string]bool // the ids in each table
	copyCompleted bool

	options *binlogdatapb.VStreamOptions
}

func (c *copyClient) apply(ev *binlogdatapb.VEvent) {
	switch ev.Type {
	case binlogdatapb.VEventType_GTID:
		c.pos = ev.Gtid
	case binlogdatapb.VEventType_COPY_COMPLETED:
		c.copyCompleted = true
	case binlogdatapb.VEventType_LASTPK:
		tablePK := ev.LastPKEvent.TableLastPK.CloneVT()
		c.tablePKs = slices.DeleteFunc(c.tablePKs, func(pk *binlogdatapb.TableLastPK) bool {
			return pk.TableName == tablePK.TableName
		})
		if !ev.LastPKEvent.Completed {
			c.tablePKs = append(c.tablePKs, tablePK)
		}
	case binlogdatapb.VEventType_ROW:
		rows := c.rows[ev.RowEvent.TableName]
		if rows == nil {
			rows = make(map[string]bool)
			c.rows[ev.RowEvent.TableName] = rows
		}
		for _, rc := range ev.RowEvent.RowChanges {
			if rc.Before != nil {
				delete(rows, string(rc.Before.Values[:rc.Before.Lengths[0]]))
			}
			if rc.After != nil {
				rows[string(rc.After.Values[:rc.After.Lengths[0]])] = true
			}
		}
	}
}

func newCopyClient() *copyClient {
	return &copyClient{
		rows: make(map[string]map[string]bool),
		// Send each row in its own transaction, so that we can interrupt the copy in the middle of a table.
		options: &binlogdatapb.VStreamOptions{ConfigOverrides: map[string]string{
			"vstream-dynamic-packet-size": "false",
			"vstream-packet-size":         "1",
		}},
	}
}

// streamUntil starts a stream from the position and TablePKs of the client, and interrupts it once done returns true.
func (c *copyClient) streamUntil(t *testing.T, done func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	reached := false
	filter := &binlogdatapb.Filter{Rules: []*binlogdatapb.Rule{{Match: "/resume_.*"}}}
	err := engine.Stream(ctx, c.pos, c.tablePKs, filter, throttlerapp.VStreamerName, func(evs []*binlogdatapb.VEvent) error {
		if reached {
			return io.EOF
		}
		for _, ev := range evs {
			c.apply(ev)
		}
		if done() {
			reached = true
			cancel()
			return io.EOF
		}
		return nil
	}, c.options)
	require.True(t, reached, "the stream ended early: %v", err)
}

func ids(ids ...string) map[string]bool {
	rows := make(map[string]bool)
	for _, id := range ids {
		rows[id] = true
	}
	return rows
}

// TestVStreamCopyResume interrupts the copy of several tables, makes changes, and resumes it. The client must end up
// with the same rows as MySQL, and without TablePKs.
func TestVStreamCopyResume(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	middleOfB := func(c *copyClient) bool { return len(c.rows["resume_b"]) == 1 }
	afterA := func(c *copyClient) bool {
		return len(c.rows["resume_a"]) == 3 && !slices.ContainsFunc(c.tablePKs, func(pk *binlogdatapb.TableLastPK) bool {
			return pk.TableName == "resume_a"
		})
	}

	testCases := []struct {
		name        string
		interruptAt func(c *copyClient) bool
		// changes to the tables while the client is away
		changes []string
		// changes to what the client resumes with
		client func(t *testing.T, c *copyClient)
		// if set, where to interrupt the resumed copy again, and the changes to make then
		interruptAgainAt func(c *copyClient) bool
		changesAgain     []string
		want             map[string]map[string]bool
	}{{
		name:        "in the middle of a table",
		interruptAt: middleOfB,
		changes: []string{
			"delete from resume_a where id = 1",
			"insert into resume_aa values (4)",
			"delete from resume_b where id = 1",
			"delete from resume_c where id = 1",
		},
		want: map[string]map[string]bool{
			"resume_a": ids("2", "3"), "resume_aa": ids("1", "2", "3", "4"), "resume_b": ids("2", "3"), "resume_c": ids("2", "3"),
		},
	}, {
		name:        "between two tables",
		interruptAt: afterA,
		changes:     []string{"delete from resume_a where id = 1"},
		want: map[string]map[string]bool{
			"resume_a": ids("2", "3"), "resume_aa": ids("1", "2", "3"), "resume_b": ids("1", "2", "3"), "resume_c": ids("1", "2", "3"),
		},
	}, {
		// An empty Lastpk must have the same effect as none, also for the events of the next table.
		name:        "between two tables, with an empty Lastpk instead of none, and the next table is altered",
		interruptAt: afterA,
		changes: []string{
			"delete from resume_a where id = 1",
			"alter table resume_aa add column x int first",
			"insert into resume_aa values (104, 4)",
			"alter table resume_aa modify column id int first",
		},
		client: func(t *testing.T, c *copyClient) {
			require.Nil(t, c.tablePKs[0].Lastpk)
			c.tablePKs[0].Lastpk = &querypb.QueryResult{}
		},
		want: map[string]map[string]bool{
			"resume_a": ids("2", "3"), "resume_aa": ids("1", "2", "3", "4"), "resume_b": ids("1", "2", "3"), "resume_c": ids("1", "2", "3"),
		},
	}, {
		// The copy of resume_a is repeated, so the TablePKs are resume_b and then resume_aa, which is also complete.
		name:        "in the middle of a table, and again before that table",
		interruptAt: middleOfB,
		changes:     []string{"delete from resume_a where id = 1"},
		interruptAgainAt: func(c *copyClient) bool {
			return len(c.tablePKs) == 2 && c.tablePKs[1].TableName == "resume_aa"
		},
		changesAgain: []string{"delete from resume_aa where id = 1"},
		want: map[string]map[string]bool{
			"resume_a": ids("2", "3"), "resume_aa": ids("2", "3"), "resume_b": ids("1", "2", "3"), "resume_c": ids("1", "2", "3"),
		},
	}, {
		// The insert has the columns in the old order, so its event would give the client a row with id 104.
		name:        "in the middle of a table, and a later table is altered",
		interruptAt: middleOfB,
		changes: []string{
			"alter table resume_c add column x int first",
			"insert into resume_c values (104, 4)",
			"alter table resume_c modify column id int first",
		},
		want: map[string]map[string]bool{
			"resume_a": ids("1", "2", "3"), "resume_aa": ids("1", "2", "3"), "resume_b": ids("1", "2", "3"), "resume_c": ids("1", "2", "3", "4"),
		},
	}, {
		name:        "between two tables, and the next table is altered",
		interruptAt: afterA,
		changes: []string{
			"alter table resume_aa add column x int first",
			"insert into resume_aa values (104, 4)",
			"alter table resume_aa modify column id int first",
		},
		want: map[string]map[string]bool{
			"resume_a": ids("1", "2", "3"), "resume_aa": ids("1", "2", "3", "4"), "resume_b": ids("1", "2", "3"), "resume_c": ids("1", "2", "3"),
		},
	}}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(func() {
				execStatement(t, "drop table resume_a, resume_aa, resume_b, resume_c")
			})
			for _, table := range []string{"resume_a", "resume_aa", "resume_b", "resume_c"} {
				execStatements(t, []string{
					"create table " + table + "(id int, primary key(id))",
					"insert into " + table + " values (1), (2), (3)",
				})
			}
			require.NoError(t, engine.se.Reload(t.Context()))

			c := newCopyClient()
			c.streamUntil(t, func() bool { return tc.interruptAt(c) })
			require.NotEmpty(t, c.tablePKs)

			execStatements(t, tc.changes)
			require.NoError(t, engine.se.Reload(t.Context()))
			if tc.client != nil {
				tc.client(t, c)
			}
			if tc.interruptAgainAt != nil {
				c.streamUntil(t, func() bool { return tc.interruptAgainAt(c) })
				execStatements(t, tc.changesAgain)
			}
			c.streamUntil(t, func() bool { return c.copyCompleted })
			assert.Equal(t, tc.want, c.rows)
			assert.Empty(t, c.tablePKs)
		})
	}
}

// TestVStreamCopyResumeDroppedTable drops a partly copied table. Its TablePK stays in the vgtid, so each stream that
// resumes from it copies the other tables again. The client must still get the deletes in those.
func TestVStreamCopyResumeDroppedTable(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	for _, table := range []string{"resume_a", "resume_b", "resume_c", "resume_d"} {
		execStatements(t, []string{
			"create table " + table + "(id int, primary key(id))",
			"insert into " + table + " values (1), (2), (3)",
		})
	}
	defer execStatement(t, "drop table resume_a, resume_c, resume_d")
	require.NoError(t, engine.se.Reload(t.Context()))

	c := newCopyClient()
	c.streamUntil(t, func() bool { return len(c.rows["resume_b"]) == 1 })
	execStatement(t, "drop table resume_b")
	require.NoError(t, engine.se.Reload(t.Context()))
	c.streamUntil(t, func() bool { return c.copyCompleted })

	execStatements(t, []string{"delete from resume_a where id = 1", "delete from resume_c where id = 1"})
	c.copyCompleted = false
	// Interrupt this copy too. The client has the rows of resume_d, although resume_c is now the last TablePK.
	c.streamUntil(t, func() bool {
		return slices.ContainsFunc(c.tablePKs, func(pk *binlogdatapb.TableLastPK) bool {
			return pk.TableName == "resume_c"
		})
	})
	execStatement(t, "delete from resume_d where id = 1")
	c.streamUntil(t, func() bool { return c.copyCompleted })
	assert.Equal(t, ids("2", "3"), c.rows["resume_a"])
	assert.Equal(t, ids("2", "3"), c.rows["resume_c"])
	assert.Equal(t, ids("2", "3"), c.rows["resume_d"])
}
