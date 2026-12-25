/*
Copyright 2023 The Vitess Authors.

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

package evalengine

import (
	"encoding/binary"

	"vitess.io/vitess/go/hack"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/charset"
	"vitess.io/vitess/go/mysql/collations/colldata"
	"vitess.io/vitess/go/mysql/datetime"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/vthash"
)

type evalBytes struct {
	tt   int16
	flag typeFlag
	// encoded marks bytes that the evalengine itself produced in the
	// character set of col: a character set introducer, CONVERT ... USING
	// or CAST ... CHARACTER SET. Only those bytes are known to be in that
	// character set. Values read from a tablet are typed with the column's
	// schema collation, but MySQL sends them in the connection character
	// set, so their bytes must not be decoded by col.
	encoded bool
	col     collations.TypedCollation
	bytes   []byte
}

var (
	_ eval     = (*evalBytes)(nil)
	_ hashable = (*evalBytes)(nil)
)

func newEvalRaw(typ sqltypes.Type, raw []byte, col collations.TypedCollation) *evalBytes {
	return &evalBytes{tt: int16(typ), col: col, bytes: raw}
}

func newEvalBytesHex(raw []byte) eval {
	return &evalBytes{tt: int16(sqltypes.VarBinary), flag: flagHex, col: collationBinary, bytes: raw}
}

// newEvalBytesBit creates a new evalBytes for a bit literal.
// Turns out that a bit literal is not actually typed with
// sqltypes.Bit, but with sqltypes.VarBinary.
func newEvalBytesBit(raw []byte) eval {
	return &evalBytes{tt: int16(sqltypes.VarBinary), flag: flagBit, col: collationBinary, bytes: raw}
}

func newEvalBinary(raw []byte) *evalBytes {
	return newEvalRaw(sqltypes.VarBinary, raw, collationBinary)
}

func newEvalText(raw []byte, col collations.TypedCollation) *evalBytes {
	return newEvalRaw(sqltypes.VarChar, raw, col)
}

func newEvalVector(raw []byte) *evalBytes {
	return newEvalRaw(sqltypes.Vector, raw, collationBinary)
}

func evalToBinary(e eval) *evalBytes {
	if e, ok := e.(*evalBytes); ok && e.isBinary() && !e.isHexOrBitLiteral() {
		return e
	}
	return newEvalBinary(e.ToRawBytes())
}

func evalToVarchar(e eval, col collations.ID, convert bool) (*evalBytes, error) {
	var bytes []byte
	var typedcol collations.TypedCollation

	if b, ok := e.(*evalBytes); ok && convert {
		if b.isVarChar() && b.col.Collation == col {
			return b, nil
		}

		bytes = b.bytes
		typedcol = b.col
		typedcol.Collation = col

		if col != collations.CollationBinaryID {
			fromCollation := colldata.Lookup(b.col.Collation)
			toCollation := colldata.Lookup(col)

			var err error
			bytes, err = charset.Convert(nil, toCollation.Charset(), bytes, fromCollation.Charset())
			if err != nil {
				return nil, err
			}
			out := newEvalText(bytes, typedcol)
			out.encoded = true
			return out, nil
		}
	} else {
		bytes = e.ToRawBytes()
		typedcol = collations.TypedCollation{
			Collation:    col,
			Coercibility: collations.CoerceCoercible,
			Repertoire:   collations.RepertoireASCII,
		}
	}
	return newEvalText(bytes, typedcol), nil
}

func (e *evalBytes) Hash(h *vthash.Hasher) {
	switch tt := e.SQLType(); tt {
	case sqltypes.VarBinary:
		h.Write16(hashPrefixBytes)
		_, _ = h.Write(e.bytes)
	default:
		h.Write16(hashPrefixBytes)
		col := colldata.Lookup(e.col.Collation)
		col.Hash(h, e.bytes, 0)
	}
}

func (e *evalBytes) isBinary() bool {
	return e.SQLType() == sqltypes.VarBinary || e.SQLType() == sqltypes.Binary || e.SQLType() == sqltypes.Blob
}

func (e *evalBytes) isHexLiteral() bool {
	return e.flag&flagHex != 0
}

func (e *evalBytes) isBitLiteral() bool {
	return e.flag&flagBit != 0
}

func (e *evalBytes) isHexOrBitLiteral() bool {
	return e.isHexLiteral() || e.isBitLiteral()
}

func (e *evalBytes) isVarChar() bool {
	return e.SQLType() == sqltypes.VarChar
}

func (e *evalBytes) SQLType() sqltypes.Type {
	return sqltypes.Type(e.tt)
}

func (e *evalBytes) Size() int32 {
	return 0
}

func (e *evalBytes) Scale() int32 {
	return 0
}

func (e *evalBytes) ToRawBytes() []byte {
	return e.bytes
}

func (e *evalBytes) string() string {
	return hack.String(e.bytes)
}

// maxNumericTextBytes is how many bytes of multi-byte text MySQL decodes
// before it reads a DOUBLE or an integer from it: my_strntod_mb2_or_mb4 and
// my_strntoull10rnd_mb2_or_mb4 copy the characters into a 256 byte buffer and
// cut longer input to 255 bytes.
const maxNumericTextBytes = 255

// numericText returns the characters MySQL reads when it converts this value
// to a DOUBLE or an integer, including in a boolean context.
func (e *evalBytes) numericText() string {
	return e.decodeNumeric(maxNumericTextBytes, 'e')
}

// decimalText returns the characters MySQL reads when it converts this value
// to a DECIMAL. str2my_decimal converts all of the text, without the 255 byte
// cut of the DOUBLE and integer paths.
func (e *evalBytes) decimalText() string {
	return e.decodeNumeric(len(e.bytes), 'e')
}

// convText returns the characters MySQL reads in CONV. my_strntoll and
// my_strntoull read digits up to base 36, so letters past 'e' are digits too.
func (e *evalBytes) convText() string {
	return e.decodeNumeric(len(e.bytes), 0x7f)
}

// decodeNumeric returns the text a number is read from. MySQL decodes text in
// a character set whose smallest character is wider than one byte (the UTF-16
// variants, UCS-2 and UTF-32) character by character before it reads a number,
// and stops at the first character that cannot be part of one. Every other
// character set is read as raw bytes. Only bytes the evalengine encoded itself
// are decoded; see evalBytes.encoded.
func (e *evalBytes) decodeNumeric(maxBytes int, last rune) string {
	if !e.encoded {
		return hack.String(e.bytes)
	}
	col := colldata.Lookup(e.col.Collation)
	if col == nil {
		return hack.String(e.bytes)
	}
	cs := col.Charset()
	switch cs.(type) {
	case charset.Charset_utf16, charset.Charset_utf16le, charset.Charset_ucs2, charset.Charset_utf32:
	default:
		return hack.String(e.bytes)
	}

	src := e.bytes
	if len(src) > maxBytes {
		src = src[:maxBytes]
	}
	var out []byte
	for len(src) > 0 {
		cp, width, ok := cs.DecodeRune(src)
		if !ok || cp == 0 || cp > last {
			break
		}
		out = append(out, byte(cp))
		src = src[width:]
	}
	return hack.String(out)
}

func (e *evalBytes) withCollation(col collations.TypedCollation) *evalBytes {
	out := newEvalRaw(e.SQLType(), e.bytes, col)
	out.encoded = e.encoded
	return out
}

// derivedText returns new text computed from e's bytes in e's character set,
// such as a substring or a case conversion. It keeps e's encoding provenance,
// as the compiler does when it rewrites the value in place.
func (e *evalBytes) derivedText(b []byte, col collations.TypedCollation) *evalBytes {
	out := newEvalText(b, col)
	out.encoded = e.encoded
	return out
}

func (e *evalBytes) truncateInPlace(size int) {
	switch tt := e.SQLType(); {
	case sqltypes.IsBinary(tt):
		if size > len(e.bytes) {
			pad := make([]byte, size)
			copy(pad, e.bytes)
			e.bytes = pad
		} else {
			e.bytes = e.bytes[:size]
		}
	case sqltypes.IsText(tt):
		collation := colldata.Lookup(e.col.Collation)
		e.bytes = charset.Slice(collation.Charset(), e.bytes, 0, size)
	default:
		panic("called EvalResult.truncate on non-quoted")
	}
}

func (e *evalBytes) toDateBestEffort() datetime.DateTime {
	if t, _, _ := datetime.ParseDateTime(e.string(), -1); !t.IsZero() {
		return t
	}
	if t, _ := datetime.ParseDate(e.string()); !t.IsZero() {
		return datetime.DateTime{Date: t}
	}
	return datetime.DateTime{}
}

func (e *evalBytes) parseNumericBytes(number *[8]byte) bool {
	raw := e.bytes
	if l := len(raw); l > 8 {
		for _, b := range raw[:l-8] {
			if b != 0 {
				return false // overflow
			}
		}
		raw = raw[l-8:]
	}
	for i, b := range raw {
		number[8-len(raw)+i] = b
	}
	return true
}

func (e *evalBytes) toNumericHex() (*evalUint64, bool) {
	var number [8]byte
	if !e.parseNumericBytes(&number) {
		return nil, false
	}

	hex := newEvalUint64(binary.BigEndian.Uint64(number[:]))
	hex.hexLiteral = true
	return hex, true
}

func (e *evalBytes) toNumericBit() (*evalInt64, bool) {
	var number [8]byte
	if !e.parseNumericBytes(&number) {
		return nil, false
	}
	bit := newEvalInt64(int64(binary.BigEndian.Uint64(number[:])))
	bit.bitLiteral = true
	return bit, true
}
