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

package operators

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/sqlparser"
)

func TestMergeOffsetExpressions(t *testing.T) {
	tests := []struct {
		name           string
		offset1        sqlparser.Expr
		offset2        sqlparser.Expr
		expectedExpr   sqlparser.Expr
		expectedFailed bool
	}{
		{
			name:           "both offsets are integers",
			offset1:        sqlparser.NewIntLiteral("5"),
			offset2:        sqlparser.NewIntLiteral("3"),
			expectedExpr:   sqlparser.NewIntLiteral("8"),
			expectedFailed: false,
		},
		{
			name:           "offsets beyond BIGINT UNSIGNED saturate",
			offset1:        sqlparser.NewIntLiteral("18446744073709551615"),
			offset2:        sqlparser.NewIntLiteral("1"),
			expectedExpr:   sqlparser.NewIntLiteral("18446744073709551615"),
			expectedFailed: false,
		},
		{
			name:         "offset sum above signed range remains exact",
			offset1:      sqlparser.NewIntLiteral("9223372036854775807"),
			offset2:      sqlparser.NewIntLiteral("1"),
			expectedExpr: sqlparser.NewIntLiteral("9223372036854775808"),
		},
		{
			name:           "offset beyond BIGINT UNSIGNED",
			offset1:        sqlparser.NewIntLiteral("18446744073709551616"),
			offset2:        sqlparser.NewIntLiteral("1"),
			expectedExpr:   nil,
			expectedFailed: true,
		},
		{
			name:           "second offset beyond BIGINT UNSIGNED",
			offset1:        sqlparser.NewIntLiteral("1"),
			offset2:        sqlparser.NewIntLiteral("18446744073709551616"),
			expectedFailed: true,
		},
		{
			name:           "string offset",
			offset1:        sqlparser.NewStrLiteral("5"),
			offset2:        sqlparser.NewIntLiteral("1"),
			expectedFailed: true,
		},
		{
			name:           "hexadecimal offset",
			offset1:        sqlparser.NewHexNumLiteral("0x1"),
			offset2:        sqlparser.NewIntLiteral("1"),
			expectedFailed: true,
		},
		{
			name:           "fractional offset",
			offset1:        sqlparser.NewFloatLiteral("1.5"),
			offset2:        sqlparser.NewIntLiteral("1"),
			expectedFailed: true,
		},
		{
			name:           "first offset is nil",
			offset1:        nil,
			offset2:        sqlparser.NewIntLiteral("3"),
			expectedExpr:   sqlparser.NewIntLiteral("3"),
			expectedFailed: false,
		},
		{
			name:           "second offset is nil",
			offset1:        sqlparser.NewIntLiteral("5"),
			offset2:        nil,
			expectedExpr:   sqlparser.NewIntLiteral("5"),
			expectedFailed: false,
		},
		{
			name:           "both offsets are nil",
			offset1:        nil,
			offset2:        nil,
			expectedExpr:   nil,
			expectedFailed: false,
		},
		{
			name:           "first offset is argument",
			offset1:        sqlparser.NewArgument("offset1"),
			offset2:        sqlparser.NewIntLiteral("3"),
			expectedExpr:   nil,
			expectedFailed: true,
		},
		{
			name:           "second offset is argument",
			offset1:        sqlparser.NewIntLiteral("5"),
			offset2:        sqlparser.NewArgument("offset2"),
			expectedExpr:   nil,
			expectedFailed: true,
		},
		{
			name:           "both offsets are arguments",
			offset1:        sqlparser.NewArgument("offset1"),
			offset2:        sqlparser.NewArgument("offset2"),
			expectedExpr:   nil,
			expectedFailed: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			expr, failed := mergeOffsetExpressions(tt.offset1, tt.offset2)
			assert.Equal(t, tt.expectedExpr, expr)
			assert.Equal(t, tt.expectedFailed, failed, "failed")
		})
	}
}

func TestMergeLimitExpressions(t *testing.T) {
	tests := []struct {
		name           string
		limit1         sqlparser.Expr
		limit2         sqlparser.Expr
		offset2        sqlparser.Expr
		expectedExpr   sqlparser.Expr
		expectedFailed bool
	}{
		{
			name:           "valid limits and offset",
			limit1:         sqlparser.NewIntLiteral("10"),
			limit2:         sqlparser.NewIntLiteral("7"),
			offset2:        sqlparser.NewIntLiteral("3"),
			expectedExpr:   sqlparser.NewIntLiteral("7"),
			expectedFailed: false,
		},
		{
			name:           "remaining rows after offset2 is zero",
			limit1:         sqlparser.NewIntLiteral("3"),
			limit2:         sqlparser.NewIntLiteral("7"),
			offset2:        sqlparser.NewIntLiteral("5"),
			expectedExpr:   sqlparser.NewIntLiteral("0"),
			expectedFailed: false,
		},
		{
			name:           "first limit is nil",
			limit1:         nil,
			limit2:         sqlparser.NewIntLiteral("7"),
			offset2:        sqlparser.NewIntLiteral("3"),
			expectedExpr:   sqlparser.NewIntLiteral("7"),
			expectedFailed: false,
		},
		{
			name:           "second limit is nil",
			limit1:         sqlparser.NewIntLiteral("10"),
			limit2:         nil,
			offset2:        sqlparser.NewIntLiteral("3"),
			expectedExpr:   sqlparser.NewIntLiteral("7"),
			expectedFailed: false,
		},
		{
			name:           "first limit exceeds uint64 and second limit is nil",
			limit1:         sqlparser.NewIntLiteral("18446744073709551616"),
			offset2:        sqlparser.NewIntLiteral("3"),
			expectedFailed: true,
		},
		{
			name:           "offset2 exceeds uint64 and second limit is nil",
			limit1:         sqlparser.NewIntLiteral("18446744073709551615"),
			offset2:        sqlparser.NewIntLiteral("18446744073709551616"),
			expectedFailed: true,
		},
		{
			name:           "offset2 exceeds uint64 with both limits",
			limit1:         sqlparser.NewIntLiteral("18446744073709551615"),
			limit2:         sqlparser.NewIntLiteral("18446744073709551615"),
			offset2:        sqlparser.NewIntLiteral("18446744073709551616"),
			expectedFailed: true,
		},
		{
			name:           "offset2 is nil",
			limit1:         sqlparser.NewIntLiteral("10"),
			limit2:         sqlparser.NewIntLiteral("7"),
			offset2:        nil,
			expectedExpr:   sqlparser.NewIntLiteral("7"),
			expectedFailed: false,
		},
		{
			// Do not replace an invalid count with the other LIMIT, even when it is 1.
			name:           "first limit exceeds uint64 and second limit is one",
			limit1:         sqlparser.NewIntLiteral("18446744073709551616"),
			limit2:         sqlparser.NewIntLiteral("1"),
			offset2:        sqlparser.NewIntLiteral("9223372036854775807"),
			expectedFailed: true,
		},
		{
			name:           "first limit exceeds uint64 and second limit is one without offset",
			limit1:         sqlparser.NewIntLiteral("18446744073709551616"),
			limit2:         sqlparser.NewIntLiteral("1"),
			expectedFailed: true,
		},
		{
			name:           "first limit is one and second limit exceeds uint64",
			limit1:         sqlparser.NewIntLiteral("1"),
			limit2:         sqlparser.NewIntLiteral("18446744073709551616"),
			expectedFailed: true,
		},
		{
			name:         "first limit is zero and second limit is one",
			limit1:       sqlparser.NewIntLiteral("0"),
			limit2:       sqlparser.NewIntLiteral("1"),
			expectedExpr: sqlparser.NewIntLiteral("0"),
		},
		{
			name:         "first limit is one with non-zero offset2",
			limit1:       sqlparser.NewIntLiteral("1"),
			limit2:       sqlparser.NewIntLiteral("10"),
			offset2:      sqlparser.NewIntLiteral("3"),
			expectedExpr: sqlparser.NewIntLiteral("0"),
		},
		{
			name:         "unsigned limits remain exact after offset",
			limit1:       sqlparser.NewIntLiteral("18446744073709551615"),
			limit2:       sqlparser.NewIntLiteral("18446744073709551615"),
			offset2:      sqlparser.NewIntLiteral("3"),
			expectedExpr: sqlparser.NewIntLiteral("18446744073709551612"),
		},
		{
			name:         "unsigned first limit and no second limit",
			limit1:       sqlparser.NewIntLiteral("18446744073709551615"),
			offset2:      sqlparser.NewIntLiteral("3"),
			expectedExpr: sqlparser.NewIntLiteral("18446744073709551612"),
		},
		{
			name:         "offset exhausts first limit and no second limit",
			limit1:       sqlparser.NewIntLiteral("3"),
			offset2:      sqlparser.NewIntLiteral("18446744073709551615"),
			expectedExpr: sqlparser.NewIntLiteral("0"),
		},
		{
			name:         "first limit is one and second limit is argument",
			limit1:       sqlparser.NewIntLiteral("1"),
			limit2:       sqlparser.NewArgument("limit2"),
			expectedExpr: sqlparser.NewIntLiteral("1"),
		},
		{
			name:         "first limit is argument and second limit is one",
			limit1:       sqlparser.NewArgument("limit1"),
			limit2:       sqlparser.NewIntLiteral("1"),
			expectedExpr: sqlparser.NewIntLiteral("1"),
		},
		{
			name:           "first limit is non-canonical one and second limit is argument",
			limit1:         sqlparser.NewIntLiteral("01"),
			limit2:         sqlparser.NewArgument("limit2"),
			expectedFailed: true,
		},
		{
			name:           "first limit is argument and second limit is non-canonical one",
			limit1:         sqlparser.NewArgument("limit1"),
			limit2:         sqlparser.NewIntLiteral("01"),
			expectedFailed: true,
		},
		{
			name:           "first limit is one and second limit is argument with offset2",
			limit1:         sqlparser.NewIntLiteral("1"),
			limit2:         sqlparser.NewArgument("limit2"),
			offset2:        sqlparser.NewIntLiteral("5"),
			expectedFailed: true,
		},
		{
			name:           "first limit is argument and second limit is one with offset2",
			limit1:         sqlparser.NewArgument("limit1"),
			limit2:         sqlparser.NewIntLiteral("1"),
			offset2:        sqlparser.NewIntLiteral("5"),
			expectedFailed: true,
		},
		{
			name:           "first limit is argument",
			limit1:         sqlparser.NewArgument("limit1"),
			limit2:         sqlparser.NewIntLiteral("7"),
			offset2:        sqlparser.NewIntLiteral("3"),
			expectedExpr:   nil,
			expectedFailed: true,
		},
		{
			name:           "second limit is argument",
			limit1:         sqlparser.NewIntLiteral("10"),
			limit2:         sqlparser.NewArgument("limit2"),
			offset2:        sqlparser.NewIntLiteral("3"),
			expectedExpr:   nil,
			expectedFailed: true,
		},
		{
			name:           "offset2 is argument",
			limit1:         sqlparser.NewIntLiteral("10"),
			limit2:         sqlparser.NewIntLiteral("7"),
			offset2:        sqlparser.NewArgument("offset2"),
			expectedExpr:   nil,
			expectedFailed: true,
		},
		{
			name:           "all are arguments",
			limit1:         sqlparser.NewArgument("limit1"),
			limit2:         sqlparser.NewArgument("limit2"),
			offset2:        sqlparser.NewArgument("offset2"),
			expectedExpr:   nil,
			expectedFailed: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			expr, failed := mergeLimitExpressions(tt.limit1, tt.limit2, tt.offset2)
			assert.Equal(t, tt.expectedExpr, expr)
			assert.Equal(t, tt.expectedFailed, failed, "failed")
		})
	}
}

func TestTryPushLimitFoldedRowcount(t *testing.T) {
	t.Run("folded inner limit 1 does not absorb outer bind variable", func(t *testing.T) {
		inner := newLimit(&fakeOp{}, &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("2")}, true)
		mid := newLimit(inner, &sqlparser.Limit{
			Rowcount: sqlparser.NewIntLiteral("2"),
			Offset:   sqlparser.NewIntLiteral("1"),
		}, true)
		foldedOp, res := tryPushLimit(nil, mid)
		require.NotEqual(t, NoRewrite, res)
		folded, ok := foldedOp.(*Limit)
		require.True(t, ok)
		assert.Equal(t, sqlparser.NewIntLiteral("1"), folded.AST.Rowcount)
		assert.Equal(t, sqlparser.NewIntLiteral("1"), folded.AST.Offset)

		outer := newLimit(folded, &sqlparser.Limit{Rowcount: sqlparser.NewArgument("n")}, true)
		got, res := tryPushLimit(nil, outer)
		assert.Equal(t, NoRewrite, res)
		outerLim, ok := got.(*Limit)
		require.True(t, ok)
		assert.Equal(t, sqlparser.NewArgument("n"), outerLim.AST.Rowcount)
		assert.Same(t, folded, outerLim.Source)
	})

	t.Run("folded outer limit 1 does not absorb inner bind variable", func(t *testing.T) {
		mid := newLimit(&fakeOp{}, &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("2")}, true)
		outer := newLimit(mid, &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("01")}, true)
		foldedOp, res := tryPushLimit(nil, outer)
		require.NotEqual(t, NoRewrite, res)
		folded, ok := foldedOp.(*Limit)
		require.True(t, ok)
		assert.Equal(t, sqlparser.NewIntLiteral("1"), folded.AST.Rowcount)

		inner := newLimit(&fakeOp{}, &sqlparser.Limit{Rowcount: sqlparser.NewArgument("n")}, true)
		folded.Source = inner
		got, res := tryPushLimit(nil, folded)
		assert.Equal(t, NoRewrite, res)
		lim, ok := got.(*Limit)
		require.True(t, ok)
		assert.Same(t, inner, lim.Source)
	})

	t.Run("pushed literal upper limit 1 does not absorb inner bind variable", func(t *testing.T) {
		inner := newLimit(&fakeOp{}, &sqlparser.Limit{Rowcount: sqlparser.NewArgument("n")}, true)
		orig := newLimit(&fakeOp{}, &sqlparser.Limit{
			Rowcount: sqlparser.NewIntLiteral("1"),
			Offset:   sqlparser.NewIntLiteral("0"),
		}, true)
		pushed, ok := createPushedLimit(nil, inner, orig).(*Limit)
		require.True(t, ok)
		assert.Equal(t, sqlparser.NewIntLiteral("1"), pushed.AST.Rowcount)

		got, res := tryPushLimit(nil, pushed)
		assert.Equal(t, NoRewrite, res)
		lim, ok := got.(*Limit)
		require.True(t, ok)
		assert.Same(t, inner, lim.Source)
	})

	t.Run("pushed folded limit 1 preserves folded state across createPushedLimit", func(t *testing.T) {
		mid := newLimit(&fakeOp{}, &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("2")}, true)
		outer := newLimit(mid, &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("01")}, true)
		foldedOp, res := tryPushLimit(nil, outer)
		require.NotEqual(t, NoRewrite, res)
		folded := foldedOp.(*Limit)

		inner := newLimit(&fakeOp{}, &sqlparser.Limit{Rowcount: sqlparser.NewArgument("n")}, true)
		pushed, ok := createPushedLimit(nil, inner, folded).(*Limit)
		require.True(t, ok)
		got, res := tryPushLimit(nil, pushed)
		assert.Equal(t, NoRewrite, res)
		assert.Same(t, inner, got.(*Limit).Source)
	})

	t.Run("nil rowcount offset fold marks rowcount folded and preserves folded state", func(t *testing.T) {
		inner := newLimit(&fakeOp{}, &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("2")}, true)
		offOnly := newLimit(inner, &sqlparser.Limit{Offset: sqlparser.NewIntLiteral("1")}, true)
		foldedOp, res := tryPushLimit(nil, offOnly)
		require.NotEqual(t, NoRewrite, res)
		folded := foldedOp.(*Limit)
		assert.Equal(t, sqlparser.NewIntLiteral("1"), folded.AST.Rowcount)

		// Merge nil-rowcount inner with folded outer -> keeps folded state.
		nilInner := newLimit(&fakeOp{}, &sqlparser.Limit{}, true)
		folded.Source = nilInner
		keptOp, res := tryPushLimit(nil, folded)
		require.NotEqual(t, NoRewrite, res)
		kept := keptOp.(*Limit)

		outer := newLimit(kept, &sqlparser.Limit{Rowcount: sqlparser.NewArgument("n")}, true)
		got, res := tryPushLimit(nil, outer)
		assert.Equal(t, NoRewrite, res)
		assert.Same(t, kept, got.(*Limit).Source)
	})

	t.Run("unfolded literal 1 keeps merging across chained bind variables", func(t *testing.T) {
		inner1 := newLimit(&fakeOp{}, &sqlparser.Limit{Rowcount: sqlparser.NewArgument("vtg1")}, true)
		inner2 := newLimit(inner1, &sqlparser.Limit{Rowcount: sqlparser.NewArgument("vtg2")}, true)
		existsLim := newLimit(inner2, &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("1")}, true)

		step1Op, res := tryPushLimit(nil, existsLim)
		require.NotEqual(t, NoRewrite, res)
		step1 := step1Op.(*Limit)
		assert.Equal(t, sqlparser.NewIntLiteral("1"), step1.AST.Rowcount)
		assert.Same(t, inner1, step1.Source)

		step2Op, res := tryPushLimit(nil, step1)
		require.NotEqual(t, NoRewrite, res)
		step2 := step2Op.(*Limit)
		assert.Equal(t, sqlparser.NewIntLiteral("1"), step2.AST.Rowcount)
		assert.IsType(t, &fakeOp{}, step2.Source)
	})
}

func TestTryPushDistinctWithWindow(t *testing.T) {
	tests := []struct {
		name                     string
		distinctRequired         bool
		sourceAlreadyHasDistinct bool
		expectRewrite            bool
	}{
		{
			name:                     "required distinct pushes performance distinct under window and keeps original",
			distinctRequired:         true,
			sourceAlreadyHasDistinct: false,
			expectRewrite:            true,
		},
		{
			name:                     "performance distinct pushes under window and returns window",
			distinctRequired:         false,
			sourceAlreadyHasDistinct: false,
			expectRewrite:            true,
		},
		{
			name:                     "no rewrite when window source already has distinct",
			distinctRequired:         true,
			sourceAlreadyHasDistinct: true,
			expectRewrite:            false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var windowSource Operator = &fakeOp{}
			if tt.sourceAlreadyHasDistinct {
				windowSource = newDistinct(windowSource, nil, false)
			}
			window := newWindow(windowSource, nil)
			distinct := newDistinct(window, nil, tt.distinctRequired)

			result, rewriteResult := tryPushDistinct(distinct)

			if !tt.expectRewrite {
				assert.Equal(t, NoRewrite, rewriteResult)
				assert.Same(t, distinct, result, "expected the exact same Distinct object to be returned")
				resultDistinct := result.(*Distinct)
				assert.Same(t, window, resultDistinct.Source, "expected Window to be unchanged")
				assert.Same(t, windowSource, window.Source, "expected Window source to be unchanged")
				return
			}

			assert.NotEqual(t, NoRewrite, rewriteResult)

			var resultWindow *Window
			if tt.distinctRequired {
				resultDistinct, ok := result.(*Distinct)
				assert.True(t, ok, "expected Distinct to be returned")
				assert.True(t, resultDistinct.Required)
				assert.True(t, resultDistinct.PushedPerformance)
				resultWindow, ok = resultDistinct.Source.(*Window)
				assert.True(t, ok, "expected Window under Distinct")
			} else {
				var ok bool
				resultWindow, ok = result.(*Window)
				assert.True(t, ok, "expected Window to be returned")
			}

			underWindow, ok := resultWindow.Source.(*Distinct)
			assert.True(t, ok, "expected Distinct under Window")
			assert.False(t, underWindow.Required, "pushed distinct should not be required")
		})
	}
}
