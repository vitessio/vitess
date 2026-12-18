/*
Copyright 2024 The Vitess Authors.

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

package engine

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
)

func TestRecurseDualQuery(t *testing.T) {
	// Test that the RecurseCTE primitive works as expected.
	// The test is testing something like this:
	// WITH RECURSIVE cte AS (SELECT 1 as col1 UNION SELECT col1+1 FROM cte WHERE col1 < 5) SELECT * FROM cte;
	leftPrim := &fakePrimitive{
		results: []*sqltypes.Result{
			sqltypes.MakeTestResult(
				sqltypes.MakeTestFields(
					"col1",
					"int64",
				),
				"1",
			),
		},
	}
	rightFields := sqltypes.MakeTestFields(
		"col4",
		"int64",
	)

	rightPrim := &fakePrimitive{
		results: []*sqltypes.Result{
			sqltypes.MakeTestResult(
				rightFields,
				"2",
			),
			sqltypes.MakeTestResult(
				rightFields,
				"3",
			),
			sqltypes.MakeTestResult(
				rightFields,
				"4",
			), sqltypes.MakeTestResult(
				rightFields,
			),
		},
	}
	bv := map[string]*querypb.BindVariable{}

	cte := &RecurseCTE{
		Seed: leftPrim,
		Term: rightPrim,
		Vars: map[string]int{"col1": 0},
	}

	r, err := cte.TryExecute(t.Context(), &noopVCursor{}, bv, true)
	require.NoError(t, err)

	rightPrim.ExpectLog(t, []string{
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(1)),
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(2)),
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(3)),
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(4)),
	})

	wantRes := sqltypes.MakeTestResult(
		sqltypes.MakeTestFields(
			"col1",
			"int64",
		),
		"1",
		"2",
		"3",
		"4",
	)
	expectResult(t, r, wantRes)

	// testing the streaming mode.

	leftPrim.rewind()
	rightPrim.rewind()

	r, err = wrapStreamExecute(cte, &noopVCursor{}, bv, true)
	require.NoError(t, err)

	rightPrim.ExpectLog(t, []string{
		fmt.Sprintf(`StreamExecute col1: %v false`, sqltypes.Int64BindVariable(1)),
		fmt.Sprintf(`StreamExecute col1: %v false`, sqltypes.Int64BindVariable(2)),
		fmt.Sprintf(`StreamExecute col1: %v false`, sqltypes.Int64BindVariable(3)),
		fmt.Sprintf(`StreamExecute col1: %v false`, sqltypes.Int64BindVariable(4)),
	})
	expectResult(t, r, wantRes)

	// testing the streaming mode with transaction

	leftPrim.rewind()
	rightPrim.rewind()

	r, err = wrapStreamExecute(cte, &noopVCursor{inTx: true}, bv, true)
	require.NoError(t, err)

	rightPrim.ExpectLog(t, []string{
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(1)),
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(2)),
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(3)),
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(4)),
	})
	expectResult(t, r, wantRes)
}

// TestRecurseCTERecursionLimit verifies that the recursion-depth guard is
// enforced on both the buffered and streaming execution paths. The buffered
// path aborts after 1000 iterations with VT09030 ("Recursive query aborted
// after 1000 iterations."); the streaming path must enforce the same guard
// rather than recursing unbounded.
func TestRecurseCTERecursionLimit(t *testing.T) {
	fields := sqltypes.MakeTestFields("col1", "int64")

	// The Term keeps returning a single row well past the 1000-iteration guard,
	// so an unguarded recursion would run all the way to the end of the results.
	const iterations = 1100
	results := make([]*sqltypes.Result, 0, iterations)
	for i := range iterations {
		results = append(results, sqltypes.MakeTestResult(fields, strconv.Itoa(i+2)))
	}

	seed := &fakePrimitive{
		results: []*sqltypes.Result{sqltypes.MakeTestResult(fields, "1")},
	}
	term := &fakePrimitive{results: results, noLog: true}

	cte := &RecurseCTE{
		Seed: seed,
		Term: term,
		Vars: map[string]int{"col1": 0},
	}
	bv := map[string]*querypb.BindVariable{}

	// Buffered path aborts at the guard.
	_, err := cte.TryExecute(t.Context(), &noopVCursor{}, bv, true)
	require.ErrorContains(t, err, "Recursive query aborted")

	// Streaming path must enforce the same guard. Streamed rows cannot be
	// unsent, so the guard must fire before the over-limit Term stream starts:
	// the client receives the seed row plus one row per allowed iteration, and
	// nothing from iteration 1001.
	seed.rewind()
	term.rewind()
	var streamed []sqltypes.Row
	err = cte.TryStreamExecute(t.Context(), &noopVCursor{}, bv, true, func(r *sqltypes.Result) error {
		streamed = append(streamed, r.Rows...)
		return nil
	})
	require.ErrorContains(t, err, "Recursive query aborted")
	require.Len(t, streamed, 1001)
}

// TestRecurseCTEStreamConcurrentDelivery verifies that the streaming path is
// safe when a source delivers its result chunks concurrently, as a multi-shard
// scatter does (StreamExecuteMulti fans out one goroutine per shard, each
// invoking the callback without serialization). Run with -race to catch
// unsynchronized access to the shared recursion frontier.
func TestRecurseCTEStreamConcurrentDelivery(t *testing.T) {
	fields := sqltypes.MakeTestFields("col1", "int64")

	// The seed delivers many chunks concurrently, mimicking a scatter.
	const seedChunks = 64
	seedResults := make([]*sqltypes.Result, 0, seedChunks)
	for i := range seedChunks {
		seedResults = append(seedResults, sqltypes.MakeTestResult(fields, strconv.Itoa(i)))
	}
	seed := &fakePrimitive{results: seedResults, async: true, noLog: true}
	// The Term returns no rows, so recursion stops after the seed level.
	term := &fakePrimitive{results: []*sqltypes.Result{sqltypes.MakeTestResult(fields)}, noLog: true}

	cte := &RecurseCTE{
		Seed: seed,
		Term: term,
		Vars: map[string]int{"col1": 0},
	}
	bv := map[string]*querypb.BindVariable{}

	res, err := wrapStreamExecute(cte, &noopVCursor{}, bv, true)
	require.NoError(t, err)
	require.Len(t, res.Rows, seedChunks)
}

// requireRecurseCTERows checks the rows that the CTE returns, both buffered and streamed.
func requireRecurseCTERows(t *testing.T, cte *RecurseCTE, want ...string) {
	t.Helper()
	res, err := cte.TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{}, true)
	require.NoError(t, err)
	require.Equal(t, want, rowStrings(res.Rows))

	cte.Seed.(*fakePrimitive).rewind()
	cte.Term.(*fakePrimitive).rewind()
	res, err = wrapStreamExecute(cte, &noopVCursor{}, map[string]*querypb.BindVariable{}, true)
	require.NoError(t, err)
	require.Equal(t, want, rowStrings(res.Rows))
}

func rowStrings(rows []sqltypes.Row) []string {
	var values []string
	for _, row := range rows {
		var cols []string
		for _, col := range row {
			cols = append(cols, col.ToString())
		}
		values = append(values, strings.Join(cols, "|"))
	}
	return values
}

// TestRecurseCTEDistinct checks that UNION DISTINCT discards rows already
// produced, so a cycle terminates instead of hitting the recursion limit.
func TestRecurseCTEDistinct(t *testing.T) {
	fields := sqltypes.MakeTestFields("name|id", "varchar|int64")

	// (a,1) leads to (b,2) and back to itself; (b,2) leads only to seen rows.
	termResults := []*sqltypes.Result{
		sqltypes.MakeTestResult(fields, "b|2", "a|1"),
		sqltypes.MakeTestResult(fields, "B|2", "a|1"),
	}
	for range maxRecurseDepth {
		termResults = append(termResults, sqltypes.MakeTestResult(fields, "a|1"))
	}

	checkCols := []CheckCol{
		{Col: 0, Type: evalengine.NewType(sqltypes.VarChar, collations.CollationUtf8mb4ID)},
		{Col: 1, Type: evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)},
	}
	requireRecurseCTERows(t, &RecurseCTE{
		// "A" duplicates "a" under the case-insensitive collation.
		Seed:          &fakePrimitive{results: []*sqltypes.Result{sqltypes.MakeTestResult(fields, "a|1", "A|1")}, noLog: true},
		Term:          &fakePrimitive{results: termResults, noLog: true},
		CheckCols:     checkCols,
		TermCheckCols: checkCols,
	}, "a|1", "b|2")
}

// TestRecurseCTEDistinctWeightStrings checks how UNION DISTINCT compares columns that vtgate can't
// type: by the weight string on each side, by the previous row's for a column that the term only
// passes on, or by the bytes for a term column whose weight string is the column itself.
func TestRecurseCTEDistinctWeightStrings(t *testing.T) {
	ws := func(col, wsCol int) CheckCol {
		return CheckCol{Col: col, WsCol: &wsCol, Type: evalengine.NewUnknownType()}
	}
	id := func(col int) CheckCol {
		return CheckCol{Col: col, Type: evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)}
	}

	testcases := []struct {
		name        string
		seedTypes   string
		seed        []string
		termTypes   string
		term        []string // one row for each level
		checkCols   []CheckCol
		termCols    []CheckCol
		termFromCTE []int
		want        []string
	}{{
		name:      "at another offset in the term",
		seedTypes: "varchar|varbinary",
		seed:      []string{"a|1", "A|1"},
		termTypes: "varchar|int64|varbinary",
		term:      []string{"b|7|2", "A|7|1"},
		checkCols: []CheckCol{ws(0, 1)},
		termCols:  []CheckCol{ws(0, 2)},
		want:      []string{"a", "b"},
	}, {
		// the term's own weight string is in the connection's collation
		name:        "passed on over three levels",
		seedTypes:   "varchar|int64|varbinary",
		seed:        []string{"ABC|1|S"},
		termTypes:   "varchar|int64|varbinary|varbinary",
		term:        []string{"ABC|2|o|C", "ABC|3|o|C", "ABC|2|o|C"},
		checkCols:   []CheckCol{ws(0, 2), id(1)},
		termCols:    []CheckCol{ws(0, 3), id(1)},
		termFromCTE: []int{0},
		want:        []string{"ABC|1", "ABC|2", "ABC|3"},
	}, {
		name:        "passed on for the second column",
		seedTypes:   "varchar|varchar|varbinary|varbinary",
		seed:        []string{"p|ABC|P|S"},
		termTypes:   "varchar|varchar|varbinary|varbinary",
		term:        []string{"p|ABC|P|C"},
		checkCols:   []CheckCol{ws(0, 2), ws(1, 3)},
		termCols:    []CheckCol{ws(0, 2), ws(1, 3)},
		termFromCTE: []int{1},
		want:        []string{"p|ABC"},
	}, {
		// MySQL returns the date in a bind variable as text
		name:        "passed on for a date",
		seedTypes:   "date|varbinary",
		seed:        []string{"2023-01-01|W"},
		termTypes:   "varchar|varbinary",
		term:        []string{"2023-01-01|T"},
		checkCols:   []CheckCol{ws(0, 1)},
		termCols:    []CheckCol{ws(0, 1)},
		termFromCTE: []int{0},
		want:        []string{"2023-01-01"},
	}, {
		name:      "a date by its bytes",
		seedTypes: "date|varbinary",
		seed:      []string{"2023-01-01|W"},
		termTypes: "varchar",
		term:      []string{"2023-01-01"},
		checkCols: []CheckCol{ws(0, 1)},
		termCols:  []CheckCol{ws(0, 0)},
		want:      []string{"2023-01-01"},
	}, {
		// as for a utf8mb4_bin column, and the repeated rows still end the recursion
		name:      "by the bytes",
		seedTypes: "varchar|varbinary",
		seed:      []string{"a|a", "A|A"},
		termTypes: "varchar",
		term:      []string{"ax", "Ax", "ax", "Ax"},
		checkCols: []CheckCol{ws(0, 1)},
		termCols:  []CheckCol{ws(0, 0)},
		want:      []string{"a", "A", "ax", "Ax"},
	}, {
		name:      "by the bytes, repeating the seed's row",
		seedTypes: "int64|varchar|varbinary",
		seed:      []string{"1|x|WX"},
		termTypes: "int64|varchar",
		term:      []string{"2|x", "1|x"},
		checkCols: []CheckCol{id(0), ws(1, 2)},
		termCols:  []CheckCol{id(0), ws(1, 1)},
		want:      []string{"1|x", "2|x"},
	}, {
		name:      "by the bytes, which match the seed's weight string",
		seedTypes: "varchar|varbinary",
		seed:      []string{"a|Z"},
		termTypes: "varchar",
		term:      []string{"Z", "a"},
		checkCols: []CheckCol{ws(0, 1)},
		termCols:  []CheckCol{ws(0, 0)},
		want:      []string{"a", "Z"},
	}}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			fields := func(types string) []*querypb.Field {
				return sqltypes.MakeTestFields(types, types)
			}
			term := &fakePrimitive{noLog: true}
			for _, row := range tc.term {
				term.results = append(term.results, sqltypes.MakeTestResult(fields(tc.termTypes), row))
			}
			term.results = append(term.results, &sqltypes.Result{})

			requireRecurseCTERows(t, &RecurseCTE{
				Seed:          &fakePrimitive{results: []*sqltypes.Result{sqltypes.MakeTestResult(fields(tc.seedTypes), tc.seed...)}, noLog: true},
				Term:          term,
				CheckCols:     tc.checkCols,
				TermCheckCols: tc.termCols,
				Truncate:      len(tc.checkCols),
				TermFromCTE:   tc.termFromCTE,
			}, tc.want...)
		})
	}
}

// TestRecurseCTEDistinctStoredValues checks that the term's values under an integer column are
// compared and returned the way MySQL stores them. TestCastToIntegral covers the conversion itself.
func TestRecurseCTEDistinctStoredValues(t *testing.T) {
	newCTE := func(typ sqltypes.Type, termType, termRow string) *RecurseCTE {
		checkCols := []CheckCol{{Col: 0, WsCol: new(1), Type: evalengine.NewType(typ, collations.Unknown)}}
		return &RecurseCTE{
			Seed: &fakePrimitive{results: []*sqltypes.Result{
				sqltypes.MakeTestResult(sqltypes.MakeTestFields("n|ws", "int64|varbinary"), "2|"),
			}, noLog: true},
			Term: &fakePrimitive{results: []*sqltypes.Result{
				sqltypes.MakeTestResult(sqltypes.MakeTestFields("n|ws", termType+"|varbinary"), termRow), {},
			}, noLog: true},
			CheckCols:     checkCols,
			TermCheckCols: checkCols,
			Truncate:      1,
		}
	}

	requireRecurseCTERows(t, newCTE(sqltypes.Int64, "float64", "1.5|"), "2")
	requireRecurseCTERows(t, newCTE(sqltypes.Int64, "varchar", "2.5|"), "2", "3")
	requireRecurseCTERows(t, newCTE(sqltypes.Int64, "int64", "null|"), "2", "")
	// an integer is kept as it is, also out of the column's range
	requireRecurseCTERows(t, newCTE(sqltypes.Int8, "int64", "300|"), "2", "300")
	// nothing is converted under a column that vtgate can't type
	requireRecurseCTERows(t, newCTE(sqltypes.Unknown, "varchar", "carol|C"), "2", "carol")

	// MySQL fails this with error 1366
	cte := newCTE(sqltypes.Int64, "varchar", "abc|")
	_, err := cte.TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{}, true)
	require.ErrorContains(t, err, "Incorrect integer value: 'abc'")
	cte = newCTE(sqltypes.Int64, "varchar", "abc|")
	_, err = wrapStreamExecute(cte, &noopVCursor{}, map[string]*querypb.BindVariable{}, true)
	require.ErrorContains(t, err, "Incorrect integer value: 'abc'")
}

// TestRecurseCTEGetFieldsTruncated checks that the fields don't include the weight strings
// that are dropped from the rows.
func TestRecurseCTEGetFieldsTruncated(t *testing.T) {
	cte := &RecurseCTE{
		Seed: &fakePrimitive{
			results: []*sqltypes.Result{sqltypes.MakeTestResult(sqltypes.MakeTestFields("n|ws", "varchar|varbinary"))},
			noLog:   true,
		},
		Truncate: 1,
	}

	res, err := cte.GetFields(t.Context(), &noopVCursor{}, nil)
	require.NoError(t, err)
	require.Len(t, res.Fields, 1)
	require.Equal(t, "n", res.Fields[0].Name)
}

// TestRecurseCTEDistinctUnderConcatenate checks that the weight strings used for the
// deduplication don't reach a parent that expects the CTE's own columns.
func TestRecurseCTEDistinctUnderConcatenate(t *testing.T) {
	checkCols := []CheckCol{{Col: 0, WsCol: new(1), Type: evalengine.NewUnknownType()}}
	cte := &RecurseCTE{
		Seed: &fakePrimitive{
			results: []*sqltypes.Result{sqltypes.MakeTestResult(sqltypes.MakeTestFields("n|ws", "varchar|varbinary"), "a|A", "a|A")},
			noLog:   true,
		},
		Term:          &fakePrimitive{results: []*sqltypes.Result{{}}, noLog: true},
		CheckCols:     checkCols,
		TermCheckCols: checkCols,
		Truncate:      1,
	}
	other := &fakePrimitive{results: []*sqltypes.Result{sqltypes.MakeTestResult(sqltypes.MakeTestFields("n", "varchar"), "b")}, noLog: true}

	res, err := NewConcatenate([]Primitive{cte, other}, nil).TryExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{}, true)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, rowStrings(res.Rows))
}

// TestRecurseCTEDistinctStreamParentAppends checks that a parent appending to the streamed rows,
// as InsertSelect does for an auto-increment value, doesn't overwrite the hidden weight strings
// that the next level copies, which would stop the deduplication of a cycle.
func TestRecurseCTEDistinctStreamParentAppends(t *testing.T) {
	fields := sqltypes.MakeTestFields("n|id|ws", "varchar|int64|varbinary")
	checkCols := []CheckCol{
		{Col: 0, WsCol: new(2), Type: evalengine.NewUnknownType()},
		{Col: 1, Type: evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)},
	}
	cte := &RecurseCTE{
		Seed: &fakePrimitive{results: []*sqltypes.Result{sqltypes.MakeTestResult(fields, "a|1|S")}, noLog: true},
		// the second level leads back to the seed's row
		Term: &fakePrimitive{results: []*sqltypes.Result{
			sqltypes.MakeTestResult(fields, "a|2|C"),
			sqltypes.MakeTestResult(fields, "a|1|C"),
		}, noLog: true},
		CheckCols:     checkCols,
		TermCheckCols: checkCols,
		Truncate:      2,
		TermFromCTE:   []int{0},
	}

	var got []string
	err := cte.TryStreamExecute(t.Context(), &noopVCursor{}, map[string]*querypb.BindVariable{}, true, func(res *sqltypes.Result) error {
		got = append(got, rowStrings(res.Rows)...)
		for i, row := range res.Rows {
			res.Rows[i] = append(row, sqltypes.NewInt64(int64(len(got))))
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"a|1", "a|2"}, got)
}
