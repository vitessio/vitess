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

	"github.com/stretchr/testify/assert"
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

// TestRecurseCTEDistinct verifies that a UNION DISTINCT recursion returns a row,
// and recurses on it, only the first time it is seen: duplicates are dropped from
// the seed, from within one result of the Term and across them, and a cycle in
// the data ends the recursion.
func TestRecurseCTEDistinct(t *testing.T) {
	fields := sqltypes.MakeTestFields("col1", "int64")
	seed := &fakePrimitive{
		results: []*sqltypes.Result{sqltypes.MakeTestResult(fields, "1", "1")},
	}
	term := &fakePrimitive{
		results: []*sqltypes.Result{
			sqltypes.MakeTestResult(fields, "2", "2", "3"),
			sqltypes.MakeTestResult(fields, "3", "4"),
			sqltypes.MakeTestResult(fields, "1"),
			sqltypes.MakeTestResult(fields, "2"),
		},
	}
	bv := map[string]*querypb.BindVariable{}

	cte := &RecurseCTE{
		Seed:      seed,
		Term:      term,
		Vars:      map[string]int{"col1": 0},
		CheckCols: []CheckCol{{Col: 0, Type: evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)}},
	}

	r, err := cte.TryExecute(t.Context(), &noopVCursor{}, bv, true)
	require.NoError(t, err)

	term.ExpectLog(t, []string{
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(1)),
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(2)),
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(3)),
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(4)),
	})

	wantRes := sqltypes.MakeTestResult(fields, "1", "2", "3", "4")
	expectResult(t, r, wantRes)

	// testing the streaming mode.

	seed.rewind()
	term.rewind()

	r, err = wrapStreamExecute(cte, &noopVCursor{}, bv, true)
	require.NoError(t, err)

	term.ExpectLog(t, []string{
		fmt.Sprintf(`StreamExecute col1: %v false`, sqltypes.Int64BindVariable(1)),
		fmt.Sprintf(`StreamExecute col1: %v false`, sqltypes.Int64BindVariable(2)),
		fmt.Sprintf(`StreamExecute col1: %v false`, sqltypes.Int64BindVariable(3)),
		fmt.Sprintf(`StreamExecute col1: %v false`, sqltypes.Int64BindVariable(4)),
	})
	expectResult(t, r, wantRes)

	// testing the streaming mode with transaction

	seed.rewind()
	term.rewind()

	r, err = wrapStreamExecute(cte, &noopVCursor{inTx: true}, bv, true)
	require.NoError(t, err)

	term.ExpectLog(t, []string{
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(1)),
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(2)),
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(3)),
		fmt.Sprintf(`Execute col1: %v false`, sqltypes.Int64BindVariable(4)),
	})
	expectResult(t, r, wantRes)
}

// TestRecurseCTEDistinctComparison verifies that a UNION DISTINCT recursion
// compares rows by the types of its columns, with NULL equal to NULL. A value
// of another kind than its column is stored as another value by MySQL, which
// nothing does here, so it fails the query.
func TestRecurseCTEDistinctComparison(t *testing.T) {
	testCases := []struct {
		testName      string
		types         []evalengine.Type
		seed          *sqltypes.Result
		term          []*sqltypes.Result
		carriedCols   map[int]int
		expectedRows  []string
		expectedError string
	}{{
		testName: "text by its collation",
		types:    []evalengine.Type{evalengine.NewType(sqltypes.VarChar, collations.CollationUtf8mb4ID)},
		seed:     r("col1", "varchar", "a", "A"),
		term: []*sqltypes.Result{
			r("col1", "char", "A", "b", "B"),
			r("col1", "varchar"),
		},
		expectedRows: []string{"a", "b"},
	}, {
		// MySQL returns text in a binary collation as a binary string too
		testName: "binary strings by their bytes",
		types:    []evalengine.Type{evalengine.NewType(sqltypes.VarBinary, collations.CollationBinaryID)},
		seed:     r("col1", "varbinary", "a", "A"),
		term: []*sqltypes.Result{
			r("col1", "blob", "A", "b", "B"),
			r("col1", "varbinary"),
			r("col1", "varbinary"),
			r("col1", "varbinary"),
		},
		expectedRows: []string{"a", "A", "b", "B"},
	}, {
		testName: "integers of any type",
		types:    []evalengine.Type{evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)},
		seed:     r("col1", "int32", "2023", "2024"),
		term: []*sqltypes.Result{
			r("col1", "uint64", "2024", "2025"),
			r("col1", "year", "2025", "2026"),
			r("col1", "int64"),
			r("col1", "int64"),
		},
		expectedRows: []string{"2023", "2024", "2025", "2026"},
	}, {
		testName: "DATETIME and TIMESTAMP",
		types:    []evalengine.Type{evalengine.NewType(sqltypes.Datetime, collations.CollationBinaryID)},
		seed:     r("col1", "datetime", "2024-01-01 10:00:00"),
		term: []*sqltypes.Result{
			r("col1", "timestamp", "2024-01-01 10:00:00", "2024-01-01 11:00:00"),
			r("col1", "timestamp"),
		},
		expectedRows: []string{"2024-01-01 10:00:00", "2024-01-01 11:00:00"},
	}, {
		testName: "nulls",
		types: []evalengine.Type{
			evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID),
			evalengine.NewType(sqltypes.VarChar, collations.CollationUtf8mb4ID),
		},
		seed: r("col1|col2", "int64|varchar", "1|null", "1|null", "null|a"),
		term: []*sqltypes.Result{
			r("col1|col2", "int64|varchar", "null|A", "null|null"),
			r("col1|col2", "int64|varchar", "null|null", "1|null"),
			r("col1|col2", "int64|varchar"),
		},
		expectedRows: []string{"1|null", "null|a", "null|null"},
	}, {
		// the bind variables of these come back with the types of their literals
		testName: "columns carried from the row that is recursed on",
		types: []evalengine.Type{
			evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID),
			evalengine.NewType(sqltypes.Date, collations.CollationBinaryID),
			evalengine.NewType(sqltypes.Datetime, collations.CollationBinaryID),
			evalengine.NewType(sqltypes.Time, collations.CollationBinaryID),
			evalengine.NewType(sqltypes.Decimal, collations.CollationBinaryID),
			evalengine.NewType(sqltypes.Float64, collations.CollationBinaryID),
			evalengine.NewType(sqltypes.Float64, collations.CollationBinaryID),
		},
		seed: r("col1|col2|col3|col4|col5|col6|col7", "int64|date|datetime|time|decimal|float64|float64", "1|2024-01-01|2024-01-01 02:03:04|01:02:03|7|0.5|2", "2|null|null|null|null|0.5|2"),
		term: []*sqltypes.Result{
			r("col1|col2|col3|col4|col5|col6|col7", "int64|varchar|varchar|varchar|int64|int64|decimal", "3|2024-01-01|2024-01-01 02:03:04|01:02:03|7|2|0.5", "3|2024-01-01|2024-01-01 02:03:04|01:02:03|7|2|0.5"),
			r("col1|col2|col3|col4|col5|col6|col7", "int64|null_type|null_type|null_type|null_type|int64|decimal", "3|null|null|null|null|2|0.5"),
			r("col1|col2|col3|col4|col5|col6|col7", "int64|varchar|varchar|varchar|int64|decimal|int64", "1|2024-01-01|2024-01-01 02:03:04|01:02:03|7|0.5|2"),
			r("col1|col2|col3|col4|col5|col6|col7", "int64|null_type|null_type|null_type|null_type|decimal|int64"),
		},
		carriedCols:  map[int]int{1: 1, 2: 2, 3: 3, 4: 4, 5: 6, 6: 5},
		expectedRows: []string{"1|2024-01-01|2024-01-01 02:03:04|01:02:03|7|0.5|2", "2|null|null|null|null|0.5|2", "3|2024-01-01|2024-01-01 02:03:04|01:02:03|7|2|0.5", "3|null|null|null|null|2|0.5"},
	}, {
		testName:      "DECIMAL in an integer column",
		types:         []evalengine.Type{evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)},
		seed:          r("col1", "int64", "1"),
		term:          []*sqltypes.Result{r("col1", "decimal", "1.5")},
		expectedError: "VT12001: unsupported: cross-shard recursive CTE with UNION DISTINCT and a value of type DECIMAL in column 1 of type INT64",
	}, {
		testName:      "DATETIME in a DATE column",
		types:         []evalengine.Type{evalengine.NewType(sqltypes.Date, collations.CollationBinaryID)},
		seed:          r("col1", "datetime", "2024-01-01 10:00:00"),
		expectedError: "VT12001: unsupported: cross-shard recursive CTE with UNION DISTINCT and a value of type DATETIME in column 1 of type DATE",
	}, {
		testName:      "TIME in a DATETIME column",
		types:         []evalengine.Type{evalengine.NewType(sqltypes.Datetime, collations.CollationBinaryID)},
		seed:          r("col1", "datetime", "2024-01-01 10:00:00"),
		term:          []*sqltypes.Result{r("col1", "time", "10:00:00")},
		expectedError: "VT12001: unsupported: cross-shard recursive CTE with UNION DISTINCT and a value of type TIME in column 1 of type DATETIME",
	}, {
		testName:      "FLOAT in a DOUBLE column",
		types:         []evalengine.Type{evalengine.NewType(sqltypes.Float64, collations.CollationBinaryID)},
		seed:          r("col1", "float64", "1.5"),
		term:          []*sqltypes.Result{r("col1", "float32", "1.5")},
		expectedError: "VT12001: unsupported: cross-shard recursive CTE with UNION DISTINCT and a value of type FLOAT32 in column 1 of type FLOAT64",
	}, {
		testName: "binary string in a text column",
		types: []evalengine.Type{
			evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID),
			evalengine.NewType(sqltypes.VarChar, collations.CollationUtf8mb4ID),
		},
		seed:          r("col1|col2", "int64|varchar", "1|a"),
		term:          []*sqltypes.Result{r("col1|col2", "int64|varbinary", "2|a")},
		expectedError: "VT12001: unsupported: cross-shard recursive CTE with UNION DISTINCT and a value of type VARBINARY in column 2 of type VARCHAR",
	}, {
		testName:      "value that cannot be compared",
		types:         []evalengine.Type{evalengine.NewType(sqltypes.Date, collations.CollationBinaryID)},
		seed:          r("col1", "date", "2024-01-01"),
		term:          []*sqltypes.Result{r("col1", "date", "2024-00-00")},
		expectedError: "Incorrect DATE value: '2024-00-00'",
	}}

	for _, tc := range testCases {
		cte := &RecurseCTE{
			Seed:        &fakePrimitive{results: []*sqltypes.Result{tc.seed}},
			Term:        &fakePrimitive{results: tc.term},
			Vars:        map[string]int{"col1": 0},
			CarriedCols: tc.carriedCols,
		}
		for i, typ := range tc.types {
			cte.CheckCols = append(cte.CheckCols, CheckCol{Col: i, Type: typ, CollationEnv: collations.MySQL8()})
		}

		check := func(t *testing.T, qr *sqltypes.Result, err error) {
			if tc.expectedError != "" {
				require.EqualError(t, err, tc.expectedError)
				return
			}
			require.NoError(t, err)
			// the rows keep the types of their values, so they are compared as text
			rows := make([]string, 0, len(qr.Rows))
			for _, row := range qr.Rows {
				values := make([]string, 0, len(row))
				for _, value := range row {
					if value.IsNull() {
						values = append(values, "null")
						continue
					}
					values = append(values, value.ToString())
				}
				rows = append(rows, strings.Join(values, "|"))
			}
			require.Equal(t, tc.expectedRows, rows)
		}
		t.Run(tc.testName+"-Execute", func(t *testing.T) {
			cte.Seed.(*fakePrimitive).rewind()
			cte.Term.(*fakePrimitive).rewind()
			qr, err := cte.TryExecute(t.Context(), &noopVCursor{}, nil, true)
			check(t, qr, err)
		})
		t.Run(tc.testName+"-StreamExecute", func(t *testing.T) {
			cte.Seed.(*fakePrimitive).rewind()
			cte.Term.(*fakePrimitive).rewind()
			qr, err := wrapStreamExecute(cte, &noopVCursor{}, nil, true)
			check(t, qr, err)
		})
		t.Run(tc.testName+"-StreamExecute in a transaction", func(t *testing.T) {
			cte.Seed.(*fakePrimitive).rewind()
			cte.Term.(*fakePrimitive).rewind()
			qr, err := wrapStreamExecute(cte, &noopVCursor{inTx: true}, nil, true)
			check(t, qr, err)
		})
	}
}

// TestRecurseCTEKindUnsupported verifies that the types whose values a UNION
// DISTINCT recursion would not compare as MySQL does have no kind.
func TestRecurseCTEKindUnsupported(t *testing.T) {
	for _, typ := range []sqltypes.Type{
		sqltypes.Unknown, sqltypes.Null, sqltypes.Float32, sqltypes.Bit, sqltypes.Enum, sqltypes.Set, sqltypes.TypeJSON,
		sqltypes.Geometry, sqltypes.Vector, sqltypes.HexNum, sqltypes.HexVal, sqltypes.BitNum,
	} {
		assert.Equal(t, sqltypes.Unknown, RecurseCTEKind(typ), typ.String())
	}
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

// TestRecurseCTEDistinctStreamConcurrentDelivery verifies that the streaming
// path drops duplicates across the result chunks that the Seed and the Term
// each deliver concurrently.
func TestRecurseCTEDistinctStreamConcurrentDelivery(t *testing.T) {
	fields := sqltypes.MakeTestFields("col1", "int64")

	const chunks, distinctRows = 64, 8
	seedResults := make([]*sqltypes.Result, 0, chunks)
	termResults := make([]*sqltypes.Result, 0, chunks)
	for i := range chunks {
		seedResults = append(seedResults, sqltypes.MakeTestResult(fields, strconv.Itoa(i%distinctRows)))
		termResults = append(termResults, sqltypes.MakeTestResult(fields, strconv.Itoa(distinctRows+i%distinctRows)))
	}
	seed := &fakePrimitive{results: seedResults, async: true, noLog: true}
	// The Term delivers the same chunks each time it runs, so only its first run returns rows.
	term := &fakePrimitive{results: termResults, async: true, noLog: true}

	cte := &RecurseCTE{
		Seed:      seed,
		Term:      term,
		Vars:      map[string]int{"col1": 0},
		CheckCols: []CheckCol{{Col: 0, Type: evalengine.NewType(sqltypes.Int64, collations.CollationBinaryID)}},
	}
	bv := map[string]*querypb.BindVariable{}

	res, err := wrapStreamExecute(cte, &noopVCursor{}, bv, true)
	require.NoError(t, err)
	require.Len(t, res.Rows, 2*distinctRows)
}
