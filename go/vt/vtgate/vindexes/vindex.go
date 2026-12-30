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

package vindexes

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"

	querypb "vitess.io/vitess/go/vt/proto/query"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// This file defines interfaces and registration for vindexes.

type (
	// A VCursor is an interface that allows you to execute queries
	// in the current context and session of a VTGate request. Vindexes
	// can use this interface to execute lookup queries.
	VCursor interface {
		Execute(ctx context.Context, method string, query string, bindvars map[string]*querypb.BindVariable, rollbackOnError bool, co vtgatepb.CommitOrder) (*sqltypes.Result, error)
		ExecuteKeyspaceID(ctx context.Context, keyspace string, ksid []byte, query string, bindVars map[string]*querypb.BindVariable, rollbackOnError, autocommit bool) (*sqltypes.Result, error)
		InTransactionAndIsDML() bool
		LookupRowLockShardSession() vtgatepb.CommitOrder
		ConnCollation() collations.ID
		Environment() *vtenv.Environment
	}

	// Vindex defines the interface required to register a vindex.
	Vindex interface {
		// String returns the name of the Vindex instance.
		// It's used for testing and diagnostics. Use pointer
		// comparison to see if two objects refer to the same
		// Vindex.
		String() string

		// Cost is used by planbuilder to prioritize vindexes.
		// The cost can be 0 if the id is basically a keyspace id.
		// The cost can be 1 if the id can be hashed to a keyspace id.
		// The cost can be 2 or above if the id needs to be looked up
		// from an external data source. These guidelines are subject
		// to change in the future.
		Cost() int

		// IsUnique returns true if the Vindex is unique.
		// A Unique Vindex is allowed to return non-unique values like
		// a keyrange. This is in situations where the vindex does not
		// have enough information to map to a keyspace id. If so, such
		// a vindex cannot be primary.
		IsUnique() bool

		// NeedsVCursor returns true if the Vindex makes calls into the
		// VCursor. Such vindexes cannot be used by vreplication.
		NeedsVCursor() bool
	}

	// ParamValidating is an optional interface that Vindexes may implement to
	// report errors about unknown params encountered during Vindex creation.
	ParamValidating interface {
		// UnknownParams returns a slice of param names that were provided
		// during Vindex creation, but were not known and therefore ignored by
		// the Vindex.
		UnknownParams() []string
	}

	// ParamValidationOpts may be used by Vindexes that accept params to
	// validate params with ValidateParams(params, opts).
	ParamValidationOpts struct {
		// Params contains param names known by the vindex.
		Params []string
	}

	// SingleColumn defines the interface for a single column vindex.
	SingleColumn interface {
		Vindex
		// Map can map ids to key.ShardDestination objects.
		// If the Vindex is unique, each id would map to either
		// a KeyRange, or a single KeyspaceID.
		// If the Vindex is non-unique, each id would map to either
		// a KeyRange, or a list of KeyspaceID.
		Map(ctx context.Context, vcursor VCursor, ids []sqltypes.Value) ([]key.ShardDestination, error)

		// Verify returns true for every id that successfully maps to the
		// specified keyspace id.
		Verify(ctx context.Context, vcursor VCursor, ids []sqltypes.Value, ksids [][]byte) ([]bool, error)
	}

	// MultiColumn defines the interface for a multi-column vindex.
	MultiColumn interface {
		Vindex
		Map(ctx context.Context, vcursor VCursor, rowsColValues [][]sqltypes.Value) ([]key.ShardDestination, error)
		Verify(ctx context.Context, vcursor VCursor, rowsColValues [][]sqltypes.Value, ksids [][]byte) ([]bool, error)
		// PartialVindex returns true if subset of columns can be passed in to the vindex Map and Verify function.
		PartialVindex() bool
	}

	// Hashing defined the interface for the vindexes that export the Hash function to be used by multi-column vindex.
	Hashing interface {
		Hash(id sqltypes.Value) ([]byte, error)
	}
	// A Reversible vindex is one that can perform a
	// reverse lookup from a keyspace id to an id. This
	// is optional. If present, VTGate can use it to
	// fill column values based on the target keyspace id.
	// Reversible is supported only for SingleColumn vindexes.
	Reversible interface {
		SingleColumn
		ReverseMap(vcursor VCursor, ks [][]byte) ([]sqltypes.Value, error)
	}

	// A Sequential vindex is an optional interface one that maps to a keyspace range
	// instead of a single keyspace id. It's being used to reduce the fan out for
	// 'BETWEEN' expressions.
	Sequential interface {
		RangeMap(ctx context.Context, vcursor VCursor, startId sqltypes.Value, endId sqltypes.Value) ([]key.ShardDestination, error)
	}

	// A Prefixable vindex is one that maps the prefix of a id to a keyspace range
	// instead of a single keyspace id. It's being used to reduced the fan out for
	// 'LIKE' expressions.
	Prefixable interface {
		SingleColumn
		PrefixVindex() SingleColumn
	}

	// A Lookup vindex is one that needs to lookup
	// a previously stored map to compute the keyspace
	// id from an id. This means that the creation of
	// a lookup vindex entry requires a keyspace id as
	// input.
	// A Lookup vindex need not be unique because the
	// keyspace_id, which must be supplied, can be used
	// to determine the target shard for an insert operation.
	Lookup interface {
		// Create creates an association between ids and ksids. If ignoreMode
		// is true, then the Create should ignore dup key errors.
		Create(ctx context.Context, vcursor VCursor, rowsColValues [][]sqltypes.Value, ksids [][]byte, ignoreMode bool) error

		Delete(ctx context.Context, vcursor VCursor, rowsColValues [][]sqltypes.Value, ksid []byte) error

		// Update replaces the mapping of old values with new values for a keyspace id.
		Update(ctx context.Context, vcursor VCursor, oldValues []sqltypes.Value, ksid []byte, newValues []sqltypes.Value) error
	}

	// LookupPlanable are for lookup vindexes where we can extract the lookup query at plan time
	LookupPlanable interface {
		String() string
		Query() (selQuery string, arguments []string)
		MapResult(ids []sqltypes.Value, results []*sqltypes.Result) ([]key.ShardDestination, error)
		AllowBatch() bool
		GetCommitOrder() vtgatepb.CommitOrder
		AutoCommitEnabled() bool
	}

	// LookupBackfill interfaces all lookup vindexes that can backfill rows, such as LookupUnique.
	LookupBackfill interface {
		IsBackfilling() bool
	}

	// WantOwnerInfo defines the interface that a vindex must
	// satisfy to request info about the owner table. This information can
	// be used to query the owner's table for the owning row's presence.
	WantOwnerInfo interface {
		SetOwnerInfo(keyspace, table string, cols []sqlparser.IdentifierCI) error
	}

	// A NewVindexFunc is a function that creates a Vindex based on the
	// properties specified in the input map. Every vindex must
	// register a NewVindexFunc under a unique vindexType.
	NewVindexFunc func(string, map[string]string) (Vindex, error)
)

var registry = make(map[string]NewVindexFunc)

// Register registers a vindex factory under the specified vindexType.
// A duplicate vindexType will generate a panic.
// New vindexes will be created using these functions at the
// time of vschema loading.
func Register(vindexType string, newVindexFunc NewVindexFunc) {
	if _, ok := registry[vindexType]; ok {
		panic(vindexType + " is already registered")
	}
	registry[vindexType] = newVindexFunc
}

// CreateVindex creates a vindex of the specified type using the
// supplied params. The type must have been previously registered.
func CreateVindex(vindexType, name string, params map[string]string) (vindex Vindex, err error) {
	f, ok := registry[vindexType]
	if !ok {
		return nil, fmt.Errorf("vindexType %q not found", vindexType)
	}
	return f(name, params)
}

// Map invokes the Map implementation supplied by the vindex.
func Map(ctx context.Context, vindex Vindex, vcursor VCursor, rowsColValues [][]sqltypes.Value) ([]key.ShardDestination, error) {
	switch vindex := vindex.(type) {
	case MultiColumn:
		return vindex.Map(ctx, vcursor, rowsColValues)
	case SingleColumn:
		return vindex.Map(ctx, vcursor, firstColsOnly(rowsColValues))
	}
	return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "vindex '%T' does not have Map function", vindex)
}

// Verify invokes the Verify implementation supplied by the vindex.
func Verify(ctx context.Context, vindex Vindex, vcursor VCursor, rowsColValues [][]sqltypes.Value, ksids [][]byte) ([]bool, error) {
	switch vindex := vindex.(type) {
	case MultiColumn:
		return vindex.Verify(ctx, vcursor, rowsColValues, ksids)
	case SingleColumn:
		return vindex.Verify(ctx, vcursor, firstColsOnly(rowsColValues), ksids)
	}
	return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "vindex '%T' does not have Verify function", vindex)
}

func firstColsOnly(rowsColValues [][]sqltypes.Value) []sqltypes.Value {
	firstCols := make([]sqltypes.Value, 0, len(rowsColValues))
	for _, val := range rowsColValues {
		firstCols = append(firstCols, val[0])
	}
	return firstCols
}

// numericKeyToUint64 converts a key for the vindexes that read it as an
// integer (hash, numeric, numeric_static_map, reverse_bits and the region
// vindexes). MySQL compares an integer column equal to the same integer
// given as a DECIMAL (1.00), a FLOAT/DOUBLE (1e0) or text ('-13', as
// produced by e.g. IF(0, 'x', -13)), so those forms must map to the same
// shard as the integer itself instead of to no shard.
//
// Only hash accepts a negative key, keeping the bit pattern of the signed
// value as it has always done, with the same caveat as below: a newly
// accepted form such as -13.0 or '-13' routes by -13 while MySQL stores 0
// in a BIGINT UNSIGNED column, and the vindex does not know the column
// type. The other vindexes refuse negative keys
// (allowNegative false), as they did before this conversion existed. A
// table whose primary vindex is one of those cannot have received a
// negative key through vtgate, and accepting one would route it by its
// signed bit pattern to a shard where MySQL would store a different value
// (e.g. INSERT IGNORE of -13 into a BIGINT UNSIGNED column stores 0, on a
// different shard), making the row unreachable by routed queries.
//
// A key that is not an integer in the range [0, math.MaxUint64] (or
// [math.MinInt64, math.MaxUint64] when allowNegative) is an error, and the
// caller maps it to no destination. Byte-based vindexes and lookups do
// not use this conversion: their keys keep their original encoding.
func numericKeyToUint64(id sqltypes.Value, allowNegative bool) (uint64, error) {
	// A key the legacy conversion already accepts keeps its legacy
	// value: a FLOAT key whose text is the integer MySQL printed (e.g.
	// 1152921504606847000 for a DOUBLE(20,0) column) must route by that
	// integer, not by the float64 it parses to, or rows copied through
	// vtgate land on a different shard than queries for the stored ID.
	// ToCastUint64 rejects a leading '-', so negative keys still fall
	// through to the allowNegative handling below.
	if num, err := id.ToCastUint64(); err == nil {
		return num, nil
	}
	switch {
	case id.IsSigned():
		num, err := strconv.ParseInt(id.ToString(), 10, 64)
		if err != nil || (num < 0 && !allowNegative) {
			return 0, fmt.Errorf("cannot parse uint64 from %q", id.ToString())
		}
		return uint64(num), nil
	case id.IsUnsigned():
		num, err := strconv.ParseUint(id.ToString(), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("cannot parse uint64 from %q", id.ToString())
		}
		return num, nil
	case id.IsFloat():
		// Convert from the float64 value, not its text: integral values
		// large enough to print in exponent form (2e15, 1<<60) must hash
		// as the integer the float represents.
		f, err := id.ToFloat64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f ||
			f < math.MinInt64 || f >= 1<<64 || (f < 0 && !allowNegative) {
			return 0, fmt.Errorf("cannot parse uint64 from %q", id.ToString())
		}
		if f < 0 {
			return uint64(int64(f)), nil
		}
		return uint64(f), nil
	default:
		// DECIMAL and text keys: parse the exact decimal text so that
		// 1.00 and -13.0 are the integers 1 and -13, while 1.5 is not
		// an integer key at all.
		return parseIntegralDecimal(id.ToString(), allowNegative)
	}
}

// parseIntegralDecimal parses s as an exact decimal number and returns it
// as a uint64 bit pattern if it is an integer in [0, math.MaxUint64], or
// in [math.MinInt64, math.MaxUint64] when allowNegative.
func parseIntegralDecimal(s string, allowNegative bool) (uint64, error) {
	orig := s
	// Trim only spaces and tabs, like ToCastUint64: MySQL does not
	// skip other whitespace before a number, so a key such as
	// "\u00a01" or "\n1" is not the integer 1 and must map to no
	// shard, as it did before this conversion existed.
	s = strings.Trim(s, " \t")
	neg := false
	if strings.HasPrefix(s, "+") || strings.HasPrefix(s, "-") {
		neg = s[0] == '-'
		s = s[1:]
	}
	exp := 0
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		var err error
		exp, err = strconv.Atoi(s[i+1:])
		if err != nil {
			return 0, fmt.Errorf("cannot parse uint64 from %q", orig)
		}
		s = s[:i]
	}
	intPart, fracPart, _ := strings.Cut(s, ".")
	digits := intPart + fracPart
	if digits == "" || strings.IndexFunc(digits, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return 0, fmt.Errorf("cannot parse uint64 from %q", orig)
	}
	digits = strings.TrimLeft(digits, "0")
	if digits == "" {
		return 0, nil
	}
	// Bound the exponent before deriving shift from it: a text key can
	// carry an exponent near math.MinInt64/math.MaxInt64, where the shift
	// arithmetic below would overflow into a negative slice index or an
	// enormous allocation. A shift above 20 makes the value wider than
	// any uint64, and a shift at or below -len(digits) makes it a
	// non-zero fraction; both are rejected here with comparisons that
	// cannot overflow, since the lengths are bounded by the input.
	if exp > 20+len(fracPart) || exp <= len(fracPart)-len(digits) {
		return 0, fmt.Errorf("cannot parse uint64 from %q", orig)
	}
	// The value is digits * 10^shift, with -len(digits) < shift <= 20.
	shift := exp - len(fracPart)
	switch {
	case shift > 0:
		if len(digits)+shift > 20 {
			return 0, fmt.Errorf("cannot parse uint64 from %q", orig)
		}
		digits += strings.Repeat("0", shift)
	case shift < 0:
		// Integral only if the fractional digits are all zero.
		if -shift >= len(digits) || strings.TrimRight(digits[len(digits)+shift:], "0") != "" {
			return 0, fmt.Errorf("cannot parse uint64 from %q", orig)
		}
		digits = digits[:len(digits)+shift]
	}
	if neg {
		if !allowNegative {
			return 0, fmt.Errorf("cannot parse uint64 from %q", orig)
		}
		num, err := strconv.ParseInt("-"+digits, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("cannot parse uint64 from %q", orig)
		}
		return uint64(num), nil
	}
	num, err := strconv.ParseUint(digits, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("cannot parse uint64 from %q", orig)
	}
	return num, nil
}

// canonicalNumericKey returns the form of a key that numericKeyToUint64
// converted to num, for byte-based hashing of the key. A key the legacy
// ToCastUint64 conversion already accepted (integers, and text such as
// "02" or " 2") is returned unchanged, preserving the byte encoding it
// has always hashed with: rewriting it would move existing rows to a
// different keyspace ID, and resharding filters using the same mapping
// would then skip them. Only newly accepted forms (2.00, "2.00", 2e0)
// are rewritten as the integer they represent, so equivalent forms of
// the same integer hash identically.
func canonicalNumericKey(id sqltypes.Value, num uint64) sqltypes.Value {
	if _, err := id.ToCastUint64(); err == nil {
		return id
	}
	return sqltypes.NewUint64(num)
}

// FindUnknownParams a sorted slice of keys in params that are not present in knownParams.
func FindUnknownParams(params map[string]string, knownParams []string) []string {
	var unknownParams []string
	knownParamsByName := make(map[string]struct{})
	for _, knownParam := range knownParams {
		knownParamsByName[knownParam] = struct{}{}
	}
	for name := range params {
		if _, ok := knownParamsByName[name]; !ok {
			unknownParams = append(unknownParams, name)
		}
	}
	sort.Strings(unknownParams)
	return unknownParams
}
