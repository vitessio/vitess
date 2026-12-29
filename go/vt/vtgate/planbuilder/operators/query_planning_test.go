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
	"vitess.io/vitess/go/vt/vtgate/engine"
)

// TestTryPushLimit checks that tryPushLimit merges top-level canonical LIMIT 1
// (without an outer offset) over an argument row count, and merges two valid
// uint64 integer literal limits regardless of Top (preserving in.Top || src.Top
// and combining literal offsets with saturating addition), while leaving all
// other nested limits separate.
func TestTryPushLimit(t *testing.T) {
	t.Run("merges top literal 1 over argument rowcount and preserves inner offset", func(t *testing.T) {
		for _, innerOffset := range []sqlparser.Expr{nil, sqlparser.NewArgument("off")} {
			inner := newLimit(&fakeOp{}, &sqlparser.Limit{
				Rowcount: sqlparser.NewArgument("vtg1"),
				Offset:   innerOffset,
			}, true)
			outerAST := &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("1")}
			outer := newLimit(inner, outerAST, true)

			gotOp, res := tryPushLimit(nil, outer)
			require.NotEqual(t, NoRewrite, res)
			got := gotOp.(*Limit)
			assert.Equal(t, sqlparser.NewIntLiteral("1"), got.AST.Rowcount)
			assert.Equal(t, innerOffset, got.AST.Offset)
			assert.True(t, got.Top)
			assert.Nil(t, outerAST.Offset, "merge must not mutate original AST")
			assert.IsType(t, &fakeOp{}, got.Source)
		}
	})

	t.Run("merges literal rowcounts without outer offset and preserves Top", func(t *testing.T) {
		tests := []struct {
			name        string
			outerTop    bool
			innerTop    bool
			outer       sqlparser.Expr
			outerOffset sqlparser.Expr
			inner       sqlparser.Expr
			innerOffset sqlparser.Expr
			wantOuter   bool
			wantOffset  sqlparser.Expr
			wantTop     bool
		}{
			{
				name:      "outer smaller than inner",
				outerTop:  true,
				innerTop:  true,
				outer:     sqlparser.NewIntLiteral("2"),
				inner:     sqlparser.NewIntLiteral("1000000"),
				wantOuter: true,
				wantTop:   true,
			},
			{
				name:        "outer smaller than inner preserves inner literal offset",
				outerTop:    true,
				innerTop:    true,
				outer:       sqlparser.NewIntLiteral("2"),
				inner:       sqlparser.NewIntLiteral("1000000"),
				innerOffset: sqlparser.NewIntLiteral("5"),
				wantOuter:   true,
				wantOffset:  sqlparser.NewIntLiteral("5"),
				wantTop:     true,
			},
			{
				name:        "outer smaller than inner preserves inner argument offset",
				outerTop:    true,
				innerTop:    true,
				outer:       sqlparser.NewIntLiteral("2"),
				inner:       sqlparser.NewIntLiteral("1000000"),
				innerOffset: sqlparser.NewArgument("off"),
				wantOuter:   true,
				wantOffset:  sqlparser.NewArgument("off"),
				wantTop:     true,
			},
			{
				name:        "inner smaller than outer preserves inner offset",
				outerTop:    true,
				innerTop:    true,
				outer:       sqlparser.NewIntLiteral("1000000"),
				inner:       sqlparser.NewIntLiteral("2"),
				innerOffset: sqlparser.NewIntLiteral("5"),
				wantOuter:   false,
				wantOffset:  sqlparser.NewIntLiteral("5"),
				wantTop:     true,
			},
			{
				name:      "non-top outer over top inner keeps Top true",
				outerTop:  false,
				innerTop:  true,
				outer:     sqlparser.NewIntLiteral("2"),
				inner:     sqlparser.NewIntLiteral("1000000"),
				wantOuter: true,
				wantTop:   true,
			},
			{
				name:      "non-top outer over non-top inner keeps Top false",
				outerTop:  false,
				innerTop:  false,
				outer:     sqlparser.NewIntLiteral("2"),
				inner:     sqlparser.NewIntLiteral("1000000"),
				wantOuter: true,
				wantTop:   false,
			},
			{
				name:        "outer literal offset 0 with nil inner offset keeps outer offset 0",
				outerTop:    true,
				innerTop:    true,
				outer:       sqlparser.NewIntLiteral("2"),
				outerOffset: sqlparser.NewIntLiteral("0"),
				inner:       sqlparser.NewIntLiteral("1000000"),
				wantOuter:   true,
				wantOffset:  sqlparser.NewIntLiteral("0"),
				wantTop:     true,
			},
			{
				name:        "outer literal offset 0 preserves inner argument offset",
				outerTop:    true,
				innerTop:    true,
				outer:       sqlparser.NewIntLiteral("2"),
				outerOffset: sqlparser.NewIntLiteral("0"),
				inner:       sqlparser.NewIntLiteral("1000000"),
				innerOffset: sqlparser.NewArgument("off"),
				wantOuter:   true,
				wantOffset:  sqlparser.NewArgument("off"),
				wantTop:     true,
			},
			{
				name:      "outer literal 1 over larger literal inner",
				outerTop:  true,
				innerTop:  true,
				outer:     sqlparser.NewIntLiteral("1"),
				inner:     sqlparser.NewIntLiteral("1000"),
				wantOuter: true,
				wantTop:   true,
			},
			{
				name:      "outer literal 1 over literal 0 keeps 0",
				outerTop:  true,
				innerTop:  true,
				outer:     sqlparser.NewIntLiteral("1"),
				inner:     sqlparser.NewIntLiteral("0"),
				wantOuter: false,
				wantTop:   true,
			},
			{
				name:      "outer non-canonical 01 over larger literal keeps original node",
				outerTop:  true,
				innerTop:  true,
				outer:     sqlparser.NewIntLiteral("01"),
				inner:     sqlparser.NewIntLiteral("2"),
				wantOuter: true,
				wantTop:   true,
			},
			{
				name:      "equal values with non-canonical inner 01 keep inner node",
				outerTop:  true,
				innerTop:  true,
				outer:     sqlparser.NewIntLiteral("1"),
				inner:     sqlparser.NewIntLiteral("01"),
				wantOuter: false,
				wantTop:   true,
			},
			{
				name:      "outer uint64 max over smaller inner",
				outerTop:  true,
				innerTop:  true,
				outer:     sqlparser.NewIntLiteral("18446744073709551615"),
				inner:     sqlparser.NewIntLiteral("2"),
				wantOuter: false,
				wantTop:   true,
			},
			{
				name:      "smaller outer over inner uint64 max",
				outerTop:  true,
				innerTop:  true,
				outer:     sqlparser.NewIntLiteral("2"),
				inner:     sqlparser.NewIntLiteral("18446744073709551615"),
				wantOuter: true,
				wantTop:   true,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				inner := newLimit(&fakeOp{}, &sqlparser.Limit{
					Rowcount: tt.inner,
					Offset:   tt.innerOffset,
				}, tt.innerTop)
				outerAST := &sqlparser.Limit{Rowcount: tt.outer, Offset: tt.outerOffset}
				outer := newLimit(inner, outerAST, tt.outerTop)

				gotOp, res := tryPushLimit(nil, outer)
				require.NotEqual(t, NoRewrite, res)
				got := gotOp.(*Limit)
				if tt.wantOuter {
					assert.Same(t, tt.outer, got.AST.Rowcount)
				} else {
					assert.Same(t, tt.inner, got.AST.Rowcount)
				}
				assert.Equal(t, tt.wantOffset, got.AST.Offset)
				assert.Equal(t, tt.wantTop, got.Top)
				assert.Equal(t, tt.outerOffset, outerAST.Offset, "merge must not mutate original AST")
				assert.IsType(t, &fakeOp{}, got.Source)
			})
		}
	})

	t.Run("merges literal limits with positive outer offset", func(t *testing.T) {
		tests := []struct {
			name       string
			outerTop   bool
			innerTop   bool
			outer      *sqlparser.Limit
			inner      *sqlparser.Limit
			wantCount  string
			wantOffset string
			wantTop    bool
		}{
			{
				name:       "two literal limits with offsets apply inner before outer",
				outerTop:   true,
				innerTop:   true,
				outer:      &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("7"), Offset: sqlparser.NewIntLiteral("3")},
				inner:      &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("10"), Offset: sqlparser.NewIntLiteral("5")},
				wantCount:  "7",
				wantOffset: "8",
				wantTop:    true,
			},
			{
				name:       "outer offset without inner offset",
				outerTop:   true,
				innerTop:   true,
				outer:      &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("10"), Offset: sqlparser.NewIntLiteral("5")},
				inner:      &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("20000")},
				wantCount:  "10",
				wantOffset: "5",
				wantTop:    true,
			},
			{
				name:       "outer offset consumes all inner rows",
				outerTop:   false,
				innerTop:   true,
				outer:      &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("10"), Offset: sqlparser.NewIntLiteral("15")},
				inner:      &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("10"), Offset: sqlparser.NewIntLiteral("2")},
				wantCount:  "0",
				wantOffset: "17",
				wantTop:    true,
			},
			{
				name:       "offset sum saturates at uint64 max",
				outerTop:   true,
				innerTop:   true,
				outer:      &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("10"), Offset: sqlparser.NewIntLiteral("18446744073709551615")},
				inner:      &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("20"), Offset: sqlparser.NewIntLiteral("5")},
				wantCount:  "0",
				wantOffset: "18446744073709551615",
				wantTop:    true,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				inner := newLimit(&fakeOp{}, tt.inner, tt.innerTop)
				outer := newLimit(inner, tt.outer, tt.outerTop)

				gotOp, res := tryPushLimit(nil, outer)
				require.NotEqual(t, NoRewrite, res)
				got := gotOp.(*Limit)
				assert.Equal(t, sqlparser.NewIntLiteral(tt.wantCount), got.AST.Rowcount)
				assert.Equal(t, sqlparser.NewIntLiteral(tt.wantOffset), got.AST.Offset)
				assert.Equal(t, tt.wantTop, got.Top)
				assert.IsType(t, &fakeOp{}, got.Source)
			})
		}
	})

	t.Run("declines merge for non-top bind shortcut, invalid literal, or unmergeable bind limits", func(t *testing.T) {
		tests := []struct {
			name     string
			outerTop bool
			outer    *sqlparser.Limit
			inner    *sqlparser.Limit
		}{
			{
				name:     "non-top outer limit over argument",
				outerTop: false,
				outer:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("1")},
				inner:    &sqlparser.Limit{Rowcount: sqlparser.NewArgument("vtg1")},
			},
			{
				name:     "outer literal 1 with offset over argument",
				outerTop: true,
				outer:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("1"), Offset: sqlparser.NewIntLiteral("0")},
				inner:    &sqlparser.Limit{Rowcount: sqlparser.NewArgument("vtg1")},
			},
			{
				name:     "outer non-canonical 01 over argument",
				outerTop: true,
				outer:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("01")},
				inner:    &sqlparser.Limit{Rowcount: sqlparser.NewArgument("vtg1")},
			},
			{
				name:     "outer string literal 1 over argument",
				outerTop: true,
				outer:    &sqlparser.Limit{Rowcount: sqlparser.NewStrLiteral("1")},
				inner:    &sqlparser.Limit{Rowcount: sqlparser.NewArgument("vtg1")},
			},
			{
				name:     "outer argument over inner literal 1",
				outerTop: true,
				outer:    &sqlparser.Limit{Rowcount: sqlparser.NewArgument("n")},
				inner:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("1")},
			},
			{
				name:     "outer out-of-range literal over valid literal",
				outerTop: true,
				outer:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("18446744073709551616")},
				inner:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("2")},
			},
			{
				name:     "valid outer literal over out-of-range literal",
				outerTop: true,
				outer:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("2")},
				inner:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("18446744073709551616")},
			},
			{
				name:     "valid outer literal over non-int literal",
				outerTop: true,
				outer:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("2")},
				inner:    &sqlparser.Limit{Rowcount: sqlparser.NewStrLiteral("5")},
			},
			{
				name:     "outer argument offset over literal inner",
				outerTop: true,
				outer:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("10"), Offset: sqlparser.NewArgument("off")},
				inner:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("20")},
			},
			{
				name:     "outer out-of-range offset over literal inner",
				outerTop: true,
				outer:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("10"), Offset: sqlparser.NewIntLiteral("18446744073709551616")},
				inner:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("20")},
			},
			{
				name:     "outer string offset over literal inner",
				outerTop: true,
				outer:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("10"), Offset: sqlparser.NewStrLiteral("0")},
				inner:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("20")},
			},
			{
				name:     "positive outer offset over inner argument offset",
				outerTop: true,
				outer:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("10"), Offset: sqlparser.NewIntLiteral("5")},
				inner:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("20"), Offset: sqlparser.NewArgument("off")},
			},
			{
				name:     "positive outer offset over inner out-of-range offset",
				outerTop: true,
				outer:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("10"), Offset: sqlparser.NewIntLiteral("5")},
				inner:    &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("20"), Offset: sqlparser.NewIntLiteral("18446744073709551616")},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				inner := newLimit(&fakeOp{}, tt.inner, true)
				outer := newLimit(inner, tt.outer, tt.outerTop)

				gotOp, res := tryPushLimit(nil, outer)
				assert.Equal(t, NoRewrite, res)
				assert.Same(t, inner, gotOp.(*Limit).Source)
			})
		}
	})

	t.Run("declines promoting non-top literal 1 over top limit when argument limit is underneath", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			source Operator
		}{
			{
				name: "direct argument limit underneath",
				source: newLimit(&fakeOp{}, &sqlparser.Limit{
					Rowcount: sqlparser.NewArgument("n"),
				}, true),
			},
			{
				name: "argument limit under intervening unary operator",
				source: &Projection{
					unaryOperator: newUnaryOp(newLimit(&fakeOp{}, &sqlparser.Limit{
						Rowcount: sqlparser.NewArgument("n"),
					}, true)),
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				inner := newLimit(tc.source, &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("2")}, true)
				outer := newLimit(inner, &sqlparser.Limit{Rowcount: sqlparser.NewIntLiteral("1")}, false)

				gotOp, res := tryPushLimit(nil, outer)
				assert.Equal(t, NoRewrite, res)
				assert.Same(t, inner, gotOp.(*Limit).Source)
				assert.False(t, gotOp.(*Limit).Top)
			})
		}
	})
}

// TestCreatePushedLimit checks that pushed limits fold valid unsigned integer
// literal sums (clamping only above uint64 max) and fall back to :__upper_limit
// for arguments or non-uint64 expressions so sqlparser.Clone never produces nil.
func TestCreatePushedLimit(t *testing.T) {
	tests := []struct {
		name     string
		rowcount sqlparser.Expr
		offset   sqlparser.Expr
		want     sqlparser.Expr
	}{
		{
			name:     "valid literals",
			rowcount: sqlparser.NewIntLiteral("10"),
			offset:   sqlparser.NewIntLiteral("5"),
			want:     sqlparser.NewIntLiteral("15"),
		},
		{
			name:     "zero count needs no rows even with an offset",
			rowcount: sqlparser.NewIntLiteral("0"),
			offset:   sqlparser.NewIntLiteral("18446744073709551615"),
			want:     sqlparser.NewIntLiteral("0"),
		},
		{
			name:     "sum above MaxInt64 remains exact",
			rowcount: sqlparser.NewIntLiteral("1"),
			offset:   sqlparser.NewIntLiteral("9223372036854775807"),
			want:     sqlparser.NewIntLiteral("9223372036854775808"),
		},
		{
			name:     "sum above MaxUint64 saturates",
			rowcount: sqlparser.NewIntLiteral("18446744073709551615"),
			offset:   sqlparser.NewIntLiteral("1"),
			want:     sqlparser.NewIntLiteral("18446744073709551615"),
		},
		{
			name:     "offset beyond MaxUint64 falls back to upper_limit argument",
			rowcount: sqlparser.NewIntLiteral("5"),
			offset:   sqlparser.NewIntLiteral("18446744073709551616"),
			want:     sqlparser.NewArgument(engine.UpperLimitStr),
		},
		{
			name:     "count beyond MaxUint64 falls back to upper_limit argument",
			rowcount: sqlparser.NewIntLiteral("18446744073709551616"),
			offset:   sqlparser.NewIntLiteral("5"),
			want:     sqlparser.NewArgument(engine.UpperLimitStr),
		},
		{
			name:     "negative offset falls back to upper_limit argument",
			rowcount: sqlparser.NewIntLiteral("5"),
			offset:   &sqlparser.UnaryExpr{Operator: sqlparser.UMinusOp, Expr: sqlparser.NewIntLiteral("1")},
			want:     sqlparser.NewArgument(engine.UpperLimitStr),
		},
		{
			name:     "string literal offset falls back to upper_limit argument",
			rowcount: sqlparser.NewIntLiteral("5"),
			offset:   sqlparser.NewStrLiteral("5"),
			want:     sqlparser.NewArgument(engine.UpperLimitStr),
		},
		{
			name:     "hex literal offset falls back to upper_limit argument",
			rowcount: sqlparser.NewIntLiteral("5"),
			offset:   sqlparser.NewHexNumLiteral("0x1"),
			want:     sqlparser.NewArgument(engine.UpperLimitStr),
		},
		{
			name:     "float literal offset falls back to upper_limit argument",
			rowcount: sqlparser.NewIntLiteral("5"),
			offset:   sqlparser.NewFloatLiteral("1.5"),
			want:     sqlparser.NewArgument(engine.UpperLimitStr),
		},
		{
			name:     "argument offset falls back to upper_limit argument",
			rowcount: sqlparser.NewIntLiteral("5"),
			offset:   sqlparser.NewArgument("v1"),
			want:     sqlparser.NewArgument(engine.UpperLimitStr),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			orig := newLimit(&fakeOp{}, &sqlparser.Limit{
				Rowcount: tt.rowcount,
				Offset:   tt.offset,
			}, true)

			pushed := createPushedLimit(&fakeOp{}, orig).(*Limit)
			assert.False(t, pushed.Top)
			assert.Nil(t, pushed.AST.Offset)
			assert.Equal(t, tt.want, pushed.AST.Rowcount)

			cloned := sqlparser.Clone(pushed.AST)
			require.NotNil(t, cloned.Rowcount)
			assert.Equal(t, sqlparser.String(pushed.AST), sqlparser.String(cloned))
		})
	}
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
