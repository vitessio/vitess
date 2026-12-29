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

// Package rowhash computes a canonical 128-bit hash of a table row.
//
// The same row hashes the same whether it was read by a SELECT or decoded from
// a binlog row image, so a hash kept up to date from the binlog can be checked
// against a fresh scan. Values are hashed by their column's schema type, never
// by the type tag of the value, and by value rather than by text: a FLOAT reads
// as "1.5" from a SELECT but as "1.5E+00" from a row image.
//
// Two modes are offered:
//   - ModeExact hashes text by its bytes. Use it to detect any difference
//     between copies of one table, such as a primary and its replicas.
//   - ModeCollated hashes text by its collation, so two rows hash alike exactly
//     when evalengine.NullsafeCompare finds every column equal. This is the
//     equality VDiff uses.
//
// Values must be in their column's own character set. Row images always are. A
// SELECT is too when the connection sets character_set_results to binary (see
// SessionQueries), and FLOAT columns must be read through SelectExprs, because
// MySQL prints a FLOAT with too few digits to recover its value.
package rowhash

import (
	"encoding/binary"
	"encoding/hex"
	"math"
	"strconv"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vthash"
)

// Version identifies how rows are hashed. Change it with any change that
// hashes some row differently, so that hashes from before and after the
// change are never compared, or added together, as if they were alike.
const Version = 1

// Mode selects how text values are compared.
type Mode uint8

const (
	// ModeExact hashes text and binary values by their bytes.
	ModeExact Mode = iota
	// ModeCollated hashes text values by their column's collation.
	ModeCollated
)

// String returns the mode's name.
func (m Mode) String() string {
	switch m {
	case ModeExact:
		return "exact"
	case ModeCollated:
		return "collated"
	}
	return "unknown"
}

// SessionQueries are the statements a connection must run before its SELECT
// results can be hashed. They make text values arrive in their column's own
// character set, as row images carry them.
var SessionQueries = []string{"set @@session.character_set_results = binary"}

// Column describes one column of the rows being hashed.
type Column struct {
	// Name is the column name.
	Name string
	// Type is the column's schema type.
	Type querypb.Type
	// Collation is the column's collation. It is used for text columns in
	// ModeCollated.
	Collation collations.ID
}

// ColumnsFromFields describes the columns of fields, which must carry each
// column's schema type and collation, as the fields of a binlog stream's FIELD
// event do. The fields of a SELECT made after SessionQueries carry the binary
// collation instead, so they are not suitable.
func ColumnsFromFields(fields []*querypb.Field) []Column {
	cols := make([]Column, len(fields))
	for i, f := range fields {
		cols[i] = Column{Name: f.Name, Type: f.Type, Collation: collations.ID(f.Charset)}
	}
	return cols
}

// Hasher hashes rows of one shape. It is not safe for concurrent use.
type Hasher struct {
	cols []Column
	mode Mode
	row  vthash.Hasher
	col  vthash.Hasher
}

// New returns a Hasher for rows with the given columns. It returns an error
// naming the first column whose type can't be hashed.
func New(cols []Column, mode Mode) (*Hasher, error) {
	if mode != ModeExact && mode != ModeCollated {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "unknown row hash mode %d", mode)
	}
	for _, c := range cols {
		if err := checkType(c, mode); err != nil {
			return nil, err
		}
	}
	return &Hasher{
		cols: append([]Column(nil), cols...),
		mode: mode,
		row:  vthash.New(),
		col:  vthash.New(),
	}, nil
}

// Supported reports whether a column of type typ can be hashed.
func Supported(typ querypb.Type) bool {
	return checkType(Column{Type: typ, Collation: collations.CollationBinaryID}, ModeExact) == nil
}

func checkType(c Column, mode Mode) error {
	switch {
	case c.Type == sqltypes.Geometry, c.Type == sqltypes.Vector:
		return vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "column %s: type %v can't be hashed yet", c.Name, c.Type)
	case sqltypes.IsIntegral(c.Type), sqltypes.IsFloat(c.Type), c.Type == sqltypes.Decimal,
		c.Type == sqltypes.Bit, c.Type == sqltypes.Enum, c.Type == sqltypes.Set,
		c.Type == sqltypes.Date, c.Type == sqltypes.Time, c.Type == sqltypes.Datetime, c.Type == sqltypes.Timestamp,
		c.Type == sqltypes.TypeJSON, sqltypes.IsBinary(c.Type):
		return nil
	case sqltypes.IsText(c.Type):
		if mode == ModeCollated && c.Collation == collations.Unknown {
			return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "column %s: text column needs a collation", c.Name)
		}
		return nil
	}
	return vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "column %s: type %v can't be hashed", c.Name, c.Type)
}

// Columns returns the columns the Hasher was built for.
func (h *Hasher) Columns() []Column {
	return h.cols
}

// Mode returns the Hasher's mode.
func (h *Hasher) Mode() Mode {
	return h.mode
}

// SelectExprs returns a SELECT expression for each column, in order, that reads
// the column in a form Hash accepts. Most are the bare column name. A FLOAT is
// read as a DOUBLE, which MySQL prints with enough digits to recover the
// stored value exactly.
func (h *Hasher) SelectExprs() []string {
	exprs := make([]string, len(h.cols))
	for i, c := range h.cols {
		name := sqlparser.String(sqlparser.NewIdentifierCI(c.Name))
		if c.Type == sqltypes.Float32 {
			exprs[i] = "cast(" + name + " as double) as " + name
		} else {
			exprs[i] = name
		}
	}
	return exprs
}

// Hash returns the hash of row, whose values are in column order.
func (h *Hasher) Hash(row []sqltypes.Value) (Sum, error) {
	if len(row) != len(h.cols) {
		return Sum{}, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "row has %d values, want %d", len(row), len(h.cols))
	}
	h.row.Reset()
	for i := range h.cols {
		h.col.Reset()
		if err := h.hashValue(&h.col, &h.cols[i], row[i]); err != nil {
			return Sum{}, vterrors.Wrapf(err, "column %s", h.cols[i].Name)
		}
		// Each column is hashed on its own and its digest written into the row
		// hash, because the value hashes are not length-framed: unframed,
		// ("ab", "c") and ("a", "bc") would collide.
		d := h.col.Sum128()
		_, _ = h.row.Write(d[:])
	}
	return sumFromDigest(h.row.Sum128()), nil
}

// Float hash prefix, matching evalengine's, so that a FLOAT and a DOUBLE of
// equal value hash alike.
const hashPrefixFloat = 0xAAAA

func (h *Hasher) hashValue(hasher *vthash.Hasher, c *Column, v sqltypes.Value) error {
	if v.IsNull() {
		return evalengine.NullsafeHashcode128(hasher, v, collations.Unknown, sqltypes.Null, 0, nil)
	}
	switch {
	case c.Type == sqltypes.Float32 || c.Type == sqltypes.Float64:
		// Parse at the column's own width. A FLOAT's row image prints the
		// float32 ("3.4028235E+38") and its SELECT prints the float32 widened
		// to a double ("3.4028234663852886e38"); both round to the same
		// float32.
		bits := 64
		if c.Type == sqltypes.Float32 {
			bits = 32
		}
		f, err := strconv.ParseFloat(v.ToString(), bits)
		if err != nil {
			return vterrors.Wrapf(err, "invalid %v value", c.Type)
		}
		if h.mode == ModeCollated && f == 0 {
			f = 0 // -0 compares equal to 0.
		}
		hasher.Write16(hashPrefixFloat)
		hasher.Write64(math.Float64bits(f))
		return nil
	case c.Type == sqltypes.Bit:
		return evalengine.NullsafeHashcode128(hasher, v, collations.CollationBinaryID, sqltypes.VarBinary, 0, nil)
	case sqltypes.IsText(c.Type) || c.Type == sqltypes.Enum || c.Type == sqltypes.Set:
		if h.mode == ModeExact {
			return evalengine.NullsafeHashcode128(hasher, v, collations.CollationBinaryID, sqltypes.VarBinary, 0, nil)
		}
		if c.Type != sqltypes.Enum && c.Type != sqltypes.Set {
			return evalengine.NullsafeHashcode128(hasher, v, c.Collation, sqltypes.VarChar, 0, nil)
		}
		// ENUM and SET values are hashed by their text: without the column's
		// definition, evalengine falls back to that anyway.
		return evalengine.NullsafeHashcode128(hasher, v, c.Collation, c.Type, 0, nil)
	}
	// Integers, DECIMAL, temporal types, JSON and binary strings. An sqlmode of
	// 0 allows zero dates, so a zero date never hashes as NULL.
	return evalengine.NullsafeHashcode128(hasher, v, collations.CollationBinaryID, c.Type, 0, nil)
}

// Sum is a 128-bit row hash, or a sum of row hashes modulo 2^128.
type Sum struct {
	Hi, Lo uint64
}

func sumFromDigest(d vthash.Hash) Sum {
	return Sum{Hi: binary.BigEndian.Uint64(d[:8]), Lo: binary.BigEndian.Uint64(d[8:])}
}

// Add returns s + o modulo 2^128.
func (s Sum) Add(o Sum) Sum {
	lo := s.Lo + o.Lo
	carry := uint64(0)
	if lo < s.Lo {
		carry = 1
	}
	return Sum{Hi: s.Hi + o.Hi + carry, Lo: lo}
}

// Sub returns s - o modulo 2^128.
func (s Sum) Sub(o Sum) Sum {
	lo := s.Lo - o.Lo
	borrow := uint64(0)
	if s.Lo < o.Lo {
		borrow = 1
	}
	return Sum{Hi: s.Hi - o.Hi - borrow, Lo: lo}
}

// IsZero reports whether s is zero.
func (s Sum) IsZero() bool {
	return s.Hi == 0 && s.Lo == 0
}

// String returns s as 32 hexadecimal digits.
func (s Sum) String() string {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], s.Hi)
	binary.BigEndian.PutUint64(b[8:], s.Lo)
	return hex.EncodeToString(b[:])
}
