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

package binlog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"strconv"

	"vitess.io/vitess/go/hack"
	"vitess.io/vitess/go/mysql/format"
	"vitess.io/vitess/go/mysql/json"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"

	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

/*
References:

* Docs for MySQL JSON binary format:
https://dev.mysql.com/doc/dev/mysql-server/latest/json__binary_8h.html

* nice description of MySQL's json representation
https://lafengnan.gitbooks.io/blog/content/mysql/chapter2.html

* java/python connector links: useful for test cases and reverse engineering
https://github.com/shyiko/mysql-binlog-connector-java/pull/119/files
https://github.com/noplay/python-mysql-replication/blob/175df28cc8b536a68522ff9b09dc5440adad6094/pymysqlreplication/packet.py
*/

type jsonDiffOp uint8

const (
	jsonDiffOpReplace = jsonDiffOp(iota)
	jsonDiffOpInsert
	jsonDiffOpRemove
)

// ParseBinaryJSON provides the parsing function from the mysql binary json
// representation to a JSON value instance.
func ParseBinaryJSON(data []byte) (*json.Value, error) {
	var err error
	var node *json.Value
	if len(data) == 0 {
		node = json.ValueNull
	} else {
		node, err = binparserNode(jsonDataType(data[0]), data, 1)
		if err != nil {
			return nil, err
		}
	}
	return node, nil
}

// ParseBinaryJSONDiff provides the parsing function from the binary MySQL
// JSON diff representation to an SQL expression. These diffs are included
// in the AFTER image of PartialUpdateRows events which exist in MySQL 8.0
// and later when the --binlog-row-value-options=PARTIAL_JSON is used. You
// can read more about these here:
// https://dev.mysql.com/blog-archive/efficient-json-replication-in-mysql-8-0/
// https://dev.mysql.com/worklog/task/?id=2955
// https://github.com/mysql/mysql-server/blob/trunk/sql-common/json_diff.h
// https://github.com/mysql/mysql-server/blob/trunk/sql-common/json_diff.cc
//
// The binary format for the partial JSON column or JSON diff is:
// +--------+--------+--------+     +--------+
// | length | diff_1 | diff_2 | ... | diff_N |
// +--------+--------+--------+     +--------+
//
// Each diff_i represents a single JSON diff. It has the following
// format:
// +-----------+-------------+------+    +-------------+------+
// | operation | path_length | path |  ( | data_length | data | )?
// +-----------+-------------+------+    +-------------+------+
//
// The fields are:
//
//  1. operation: a single byte containing the JSON diff operation.
//     The possible values are defined by enum_json_diff_operation:
//     REPLACE=0
//     INSERT=1
//     REMOVE=2
//
//  2. path_length: an unsigned integer in net_field_length() format.
//
//  3. path: a string of 'path_length' bytes containing the JSON path
//     of the update.
//
//  4. data_length: an unsigned integer in net_field_length() format.
//
//  5. data: a string of 'data_length' bytes containing the JSON
//     document that will be inserted at the position specified by
//     'path'.
//
// data_length and data are omitted if and only if operation=REMOVE.
//
// Examples of the resulting SQL expression are:
//   - "" for an empty diff when the column was not updated
//   - "null" for a JSON null
//   - "JSON_REMOVE(%s, _utf8mb4'$.salary')" for a REMOVE operation
//   - "JSON_INSERT(%s, _utf8mb4'$.role', CAST(JSON_QUOTE(_utf8mb4'manager') as JSON))" for an INSERT operation
//   - "JSON_INSERT(JSON_REMOVE(JSON_REPLACE(%s, _utf8mb4'$.day', CAST(JSON_QUOTE(_utf8mb4'tuesday') as JSON)), _utf8mb4'$.favorite_color'), _utf8mb4'$.hobby', CAST(JSON_QUOTE(_utf8mb4'skiing') as JSON))" for a more complex example
func ParseBinaryJSONDiff(data []byte) (sqltypes.Value, error) {
	if len(data) == 0 {
		// An empty diff is used as a way to elide the column from
		// the AFTER image when it was not updated in the row event.
		return sqltypes.MakeTrusted(sqltypes.Expression, data), nil
	}

	diff := bytes.Buffer{}
	// Reasonable estimate of the space we'll need to build the SQL
	// expression in order to try and avoid reallocations w/o
	// overallocating too much.
	diff.Grow(len(data) + 80)
	pos := 0
	outer := false
	innerStr := ""

	// Create the SQL expression from the data which will consist of
	// a sequence of JSON_X(col/json, path[, value]) clauses where X
	// is REPLACE, INSERT, or REMOVE. The data can also be a JSON
	// null, which is a special case we handle here as well. We take
	// a binary representation of a vector of JSON diffs, for example:
	// (REPLACE, '$.a', '7')
	// (REMOVE, '$.d[0]')
	// (INSERT, '$.e', '"ee"')
	// (INSERT, '$.f[1]', '"ff"')
	// (INSERT, '$.g', '"gg"')
	// And build an SQL expression from it:
	// JSON_INSERT(
	//   JSON_INSERT(
	//     JSON_INSERT(
	//       JSON_REMOVE(
	//         JSON_REPLACE(
	//         col, '$.a', 7),
	//       '$.d[0]'),
	//     '$.e', 'ee'),
	//   '$.f[3]', 'ff'),
	// '$.g', 'gg')
	for pos < len(data) {
		opType := jsonDiffOp(data[pos])
		pos++
		if outer {
			// We process the bytes sequentially but build the SQL
			// expression from the inner most function to the outer most
			// and thus need to wrap any subsequent functions around the
			// previous one(s). For example:
			//  - inner: JSON_REPLACE(%s, '$.a', 7)
			//  - outer: JSON_REMOVE(<inner>, '$.b')
			innerStr = diff.String()
			diff.Reset()
		}
		switch opType {
		case jsonDiffOpReplace:
			diff.WriteString("JSON_REPLACE(")
		case jsonDiffOpInsert:
			diff.WriteString("JSON_INSERT(")
		case jsonDiffOpRemove:
			diff.WriteString("JSON_REMOVE(")
		default:
			// Can be a JSON null.
			js, err := ParseBinaryJSON(data)
			if err == nil && js.Type() == json.TypeNull {
				return sqltypes.MakeTrusted(sqltypes.Expression, js.MarshalSQLTo(nil)), nil
			}
			return sqltypes.Value{}, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
				"invalid JSON diff operation: %d", opType)
		}
		if outer {
			// Wrap this outer function around the previous inner one(s).
			diff.WriteString(innerStr)
			diff.WriteString(", ")
		} else { // Only the inner most function has the field name
			diff.WriteString("%s, ") // This will later be replaced by the field name
		}
		outer = true

		// Read the JSON document path that we want to operate on.
		pathLen, readTo := readVariableLength(data, pos)
		pos = readTo
		path := data[pos : pos+pathLen]
		pos += pathLen
		// We have to specify the unicode character set for the path we
		// use in the expression as the connection can be using a different
		// character set (e.g. vreplication always uses set names binary).
		// The generated path will look like this: _utf8mb4'$.role'
		diff.WriteString(sqlparser.Utf8mb4Str)
		diff.WriteString(sqltypes.EncodeStringSQL(string(path)))
		if opType == jsonDiffOpRemove { // No value for remove
			diff.WriteByte(')') // Close the JSON function
			continue
		}

		diff.WriteString(", ")
		// Read the value that we want to set.
		valueLen, readTo := readVariableLength(data, pos)
		pos = readTo
		// Parse the native JSON type and its value that we want to set
		// (string, number, object, array, null).
		value, err := ParseBinaryJSON(data[pos : pos+valueLen])
		if err != nil {
			return sqltypes.Value{}, vterrors.Wrapf(err,
				"cannot read JSON diff value for path %q", path)
		}
		pos += valueLen
		// Generate the SQL clause for the JSON value. For example:
		// CAST(JSON_QUOTE(_utf8mb4'manager') as JSON)
		diff.Write(value.MarshalSQLTo(nil))
		diff.WriteByte(')') // Close the JSON function
	}

	return sqltypes.MakeTrusted(sqltypes.Expression, diff.Bytes()), nil
}

// jsonDataType has the values used in the mysql json binary representation to denote types.
// We have string, literal(true/false/null), number, object or array types.
// large object => doc size > 64K: you get pointers instead of inline values.
type jsonDataType byte

// type mapping as defined by the mysql json representation
const (
	jsonSmallObject = 0
	jsonLargeObject = 1
	jsonSmallArray  = 2
	jsonLargeArray  = 3
	jsonLiteral     = 4
	jsonInt16       = 5
	jsonUint16      = 6
	jsonInt32       = 7
	jsonUint32      = 8
	jsonInt64       = 9
	jsonUint64      = 10 // 0x0a
	jsonDouble      = 11 // 0x0b
	jsonString      = 12 // 0x0c a utf8mb4 string
	jsonOpaque      = 15 // 0x0f "custom" data
)

// literals in the binary json format can be one of three types: null, true, false
type jsonDataLiteral byte

// this is how mysql maps the three literals in the binlog
const (
	jsonNullLiteral  = '\x00'
	jsonTrueLiteral  = '\x01'
	jsonFalseLiteral = '\x02'
)

// in objects and arrays some values are inlined, other types have offsets into the raw data.
// literals (true/false/null) and 16bit integers are always inlined.
// for large documents 32bit integers are also inlined.
// principle is that two byte values are inlined in "small", and four byte in "large" docs
func isInline(typ jsonDataType, large bool) bool {
	switch typ {
	case jsonLiteral, jsonInt16, jsonUint16:
		return true
	case jsonInt32, jsonUint32:
		if large {
			return true
		}
	}
	return false
}

// readInt returns either a 32-bit or a 16-bit int from the passed buffer. Which one it is,
// depends on whether the document is "large" or not.
// JSON documents stored are considered "large" if the size of the stored json document is
// more than 64K bytes. Values of non-inlined types are stored as offsets into the document.
// The int returned is either an (i) offset into the raw data, (ii) count of elements, or (iii) size of the represented data structure.
// (This design decision allows a fixed number of bytes to be used for representing object keys and array indices.)
// readInt also returns the new position (by advancing the position by the number of bytes read).
func readInt(data []byte, pos int, large bool) (int, int, error) {
	width := 2
	if large {
		width = 4
	}
	if pos < 0 || pos > len(data) || width > len(data)-pos {
		return 0, 0, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
			"corrupted binary JSON: unexpected end of data reading %d-byte integer at position %d (len %d)", width, pos, len(data))
	}
	if large {
		val := uint32(data[pos]) +
			uint32(data[pos+1])<<8 +
			uint32(data[pos+2])<<16 +
			uint32(data[pos+3])<<24
		if val > math.MaxInt32 {
			return 0, 0, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
				"corrupted binary JSON: 32-bit integer %d at position %d overflows max int32", val, pos)
		}
		return int(val), pos + 4, nil
	}
	return int(data[pos]) +
		int(data[pos+1])<<8, pos + 2, nil
}

// readVariableLength implements the logic to decode the length
// of an arbitrarily long string.
// readVariableLength also returns the new position (by advancing the position by the number of bytes read).
func readVariableLength(data []byte, pos int) (int, int) {
	var bb byte
	var length int
	var idx byte
	for {
		bb = data[pos]
		pos++
		length |= int(bb&0x7f) << (7 * idx)
		// if the high bit is 1, the integer value of the byte will be negative.
		// high bit of 1 signifies that the next byte is part of the length encoding.
		if int8(bb) >= 0 {
			break
		}
		idx++
	}
	return length, pos
}

// readVariableLengthChecked decodes a variable-length integer like
// readVariableLength while returning INVALID_ARGUMENT on truncated or
// overflowing encodings.
func readVariableLengthChecked(data []byte, pos int) (int, int, error) {
	var bb byte
	var length uint64
	var idx byte
	startPos := pos
	for {
		if pos < 0 || pos >= len(data) {
			return 0, 0, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
				"corrupted binary JSON: unexpected end of variable-length integer at position %d (len %d)", pos, len(data))
		}
		if idx >= 5 {
			return 0, 0, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
				"corrupted binary JSON: variable-length integer overflows 32 bits at position %d", startPos)
		}
		bb = data[pos]
		pos++
		length |= uint64(bb&0x7f) << (7 * idx)
		if length > math.MaxInt32 {
			return 0, 0, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
				"corrupted binary JSON: variable-length integer %d overflows max int32 at position %d", length, startPos)
		}
		// if the high bit is 1, the integer value of the byte will be negative.
		// high bit of 1 signifies that the next byte is part of the length encoding.
		if int8(bb) >= 0 {
			break
		}
		idx++
	}
	return int(length), pos, nil
}

var binparserFn [16]func(dataType jsonDataType, data []byte, pos int) (*json.Value, error)

func init() {
	binparserFn[jsonSmallObject] = binparserObject
	binparserFn[jsonLargeObject] = binparserObject
	binparserFn[jsonSmallArray] = binparserArray
	binparserFn[jsonLargeArray] = binparserArray
	binparserFn[jsonLiteral] = binparserLiteral
	binparserFn[jsonInt16] = binparserInt
	binparserFn[jsonUint16] = binparserInt
	binparserFn[jsonInt32] = binparserInt
	binparserFn[jsonUint32] = binparserInt
	binparserFn[jsonInt64] = binparserInt
	binparserFn[jsonUint64] = binparserInt
	binparserFn[jsonDouble] = binparserInt
	binparserFn[jsonString] = binparserString
	binparserFn[jsonOpaque] = binparserOpaque
}

func binparserNode(typ jsonDataType, data []byte, pos int) (node *json.Value, err error) {
	if int(typ) < len(binparserFn) {
		if p := binparserFn[typ]; p != nil {
			return p(typ, data, pos)
		}
	}
	return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid json type: %d", typ)
}

// getElem returns the json value found inside json objects and arrays at the provided position
func binparserElement(data []byte, pos int, large bool) (*json.Value, int, error) {
	if pos < 0 || pos >= len(data) {
		return nil, 0, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
			"corrupted binary JSON: missing element type at position %d (len %d)", pos, len(data))
	}
	var elem *json.Value
	var err error
	var offset int
	typ := jsonDataType(data[pos])
	pos++
	if isInline(typ, large) {
		elem, err = binparserNode(typ, data, pos)
		if err != nil {
			return nil, 0, err
		}
		if large {
			pos += 4
		} else {
			pos += 2
		}
	} else {
		offset, pos, err = readInt(data, pos, large)
		if err != nil {
			return nil, 0, err
		}
		if offset < pos-1 || offset >= len(data) { // consistency check, should only come here is there is a bug in the code
			return nil, 0, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "unable to decode element: offset %d out of range (len %d)", offset, len(data))
		}
		newData := data[offset:]
		// newPos ignored because this is an offset into the "extra" section of the buffer
		elem, err = binparserNode(typ, newData, 1)
		if err != nil {
			return nil, 0, err
		}
	}
	return elem, pos, nil
}

// endregion
var binaryIntSizes = map[jsonDataType]int{
	jsonUint64: 8,
	jsonInt64:  8,
	jsonUint32: 4,
	jsonInt32:  4,
	jsonUint16: 2,
	jsonInt16:  2,
	jsonDouble: 8,
}

func binparserInt(typ jsonDataType, data []byte, pos int) (*json.Value, error) {
	var val uint64
	size, ok := binaryIntSizes[typ]
	if !ok {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid int type: %d", typ)
	}
	if pos < 0 || pos > len(data) || size > len(data)-pos {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
			"corrupted binary JSON: int value of size %d at position %d exceeds data length %d", size, pos, len(data))
	}
	for i := range size {
		val = val + uint64(data[pos+i])<<(8*i)
	}
	var s string
	var n json.NumberType
	switch typ {
	case jsonInt16:
		s = strconv.FormatInt(int64(int16(val)), 10)
		n = json.NumberTypeSigned
	case jsonUint16:
		s = strconv.FormatUint(uint64(uint16(val)), 10)
		n = json.NumberTypeUnsigned
	case jsonInt32:
		s = strconv.FormatInt(int64(int32(val)), 10)
		n = json.NumberTypeSigned
	case jsonUint32:
		s = strconv.FormatUint(uint64(uint32(val)), 10)
		n = json.NumberTypeUnsigned
	case jsonInt64:
		s = strconv.FormatInt(int64(val), 10)
		n = json.NumberTypeSigned
	case jsonUint64:
		s = strconv.FormatUint(val, 10)
		n = json.NumberTypeUnsigned
	case jsonDouble:
		s = hack.String(format.FormatFloat(math.Float64frombits(val)))
		n = json.NumberTypeFloat
	default:
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "invalid int type: %d", typ)
	}
	return json.NewNumber(s, n), nil
}

func binparserLiteral(_ jsonDataType, data []byte, pos int) (node *json.Value, err error) {
	if pos < 0 || pos >= len(data) {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
			"corrupted binary JSON: missing literal value at position %d (len %d)", pos, len(data))
	}
	val := jsonDataLiteral(data[pos])
	switch val {
	case jsonNullLiteral:
		node = json.ValueNull
	case jsonTrueLiteral:
		node = json.ValueTrue
	case jsonFalseLiteral:
		node = json.ValueFalse
	default:
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "unknown literal value %v", val)
	}
	return node, nil
}

// other types are stored as catch-all opaque types: documentation on these is scarce.
// we currently know about (and support) date/time/datetime/decimal.
func binparserOpaque(_ jsonDataType, data []byte, pos int) (node *json.Value, err error) {
	if pos >= len(data) {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "opaque JSON field value missing type at position %d", pos)
	}
	typePos := pos
	dataType := data[typePos]
	pos = typePos + 1
	if pos >= len(data) {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "opaque JSON field value missing length at position %d", typePos)
	}
	length, start, err := readVariableLengthChecked(data, pos)
	if err != nil {
		return nil, err
	}
	if start > len(data) || length > len(data)-start {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "opaque JSON field value length %d exceeds available bytes", length)
	}
	end := start + length
	switch dataType {
	case TypeDate:
		if length < 8 {
			return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "opaque date length %d is too short", length)
		}
		raw := binary.LittleEndian.Uint64(data[start:end])
		value := raw >> 24
		yearMonth := (value >> 22) & 0x01ffff // 17 bits starting at 22nd
		year := yearMonth / 13
		month := yearMonth % 13
		day := (value >> 17) & 0x1f // 5 bits starting at 17th
		dateString := fmt.Sprintf("%04d-%02d-%02d", year, month, day)
		node = json.NewDate(dateString)
	case TypeTime2, TypeTime:
		if length < 8 {
			return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "opaque time length %d is too short", length)
		}
		raw := binary.LittleEndian.Uint64(data[start:end])
		value := raw >> 24
		hour := (value >> 12) & 0x03ff // 10 bits starting at 12th
		minute := (value >> 6) & 0x3f  // 6 bits starting at 6th
		second := value & 0x3f         // 6 bits starting at 0th
		microSeconds := raw & 0xffffff // 24 lower bits
		timeString := fmt.Sprintf("%02d:%02d:%02d.%06d", hour, minute, second, microSeconds)
		node = json.NewTime(timeString)
	case TypeDateTime2, TypeDateTime, TypeTimestamp2, TypeTimestamp:
		if length < 8 {
			return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "opaque datetime length %d is too short", length)
		}
		raw := binary.LittleEndian.Uint64(data[start:end])
		value := raw >> 24
		yearMonth := (value >> 22) & 0x01ffff // 17 bits starting at 22nd
		year := yearMonth / 13
		month := yearMonth % 13
		day := (value >> 17) & 0x1f    // 5 bits starting at 17th
		hour := (value >> 12) & 0x1f   // 5 bits starting at 12th
		minute := (value >> 6) & 0x3f  // 6 bits starting at 6th
		second := value & 0x3f         // 6 bits starting at 0th
		microSeconds := raw & 0xffffff // 24 lower bits
		timeString := fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d.%06d", year, month, day, hour, minute, second, microSeconds)
		node = json.NewDateTime(timeString)
	case TypeDecimal, TypeNewDecimal:
		if length < 2 {
			return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "opaque decimal length %d is too short", length)
		}
		decimalData := data[start:end]
		precision := decimalData[0]
		scale := decimalData[1]
		if precision < 1 || scale > precision {
			return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
				"invalid opaque decimal precision %d and scale %d", precision, scale)
		}
		intg := int(precision) - int(scale)
		packedLen := (intg/9)*4 + dig2bytes[intg%9] + (int(scale)/9)*4 + dig2bytes[int(scale)%9]
		if packedLen <= 0 || 2+packedLen > len(decimalData) {
			return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
				"opaque decimal length %d is too short for precision %d and scale %d (need %d)", len(decimalData), precision, scale, 2+packedLen)
		}
		metadata := (uint16(precision) << 8) + uint16(scale)
		val, _, err := CellValue(decimalData, 2, TypeNewDecimal, metadata, &querypb.Field{Type: querypb.Type_DECIMAL}, false)
		if err != nil {
			return nil, err
		}
		node = json.NewNumber(val.ToString(), json.NumberTypeDecimal)
	case TypeVarchar, TypeVarString, TypeString, TypeBlob, TypeTinyBlob, TypeMediumBlob, TypeLongBlob:
		node = json.NewBlob(string(data[start:end]))
	case TypeBit:
		node = json.NewBit(string(data[start:end]))
	default:
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "unsupported opaque JSON field type %d", dataType)
	}
	return node, nil
}

func binparserString(_ jsonDataType, data []byte, pos int) (node *json.Value, err error) {
	size, pos, err := readVariableLengthChecked(data, pos)
	if err != nil {
		return nil, err
	}
	if pos > len(data) || size > len(data)-pos {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
			"corrupted binary JSON: string length %d at position %d exceeds available bytes %d", size, pos, len(data)-pos)
	}
	return json.NewString(string(data[pos : pos+size])), nil
}

// arrays are stored thus:
// | type_identifier(one of [2,3]) | elem count | obj size | list of offsets+lengths of values | actual values |
func binparserArray(typ jsonDataType, data []byte, pos int) (node *json.Value, err error) {
	var elem *json.Value
	var elementCount int
	large := typ == jsonLargeArray
	elementCount, pos, err = readInt(data, pos, large)
	if err != nil {
		return nil, err
	}
	_, pos, err = readInt(data, pos, large)
	if err != nil {
		return nil, err
	}
	// Each element entry in the value table takes 1 type byte + 2/4 inline/offset bytes.
	minEntryBytes := 3
	if large {
		minEntryBytes = 5
	}
	if elementCount > (len(data)-pos)/minEntryBytes {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
			"corrupted binary JSON: array element count %d exceeds available bytes %d", elementCount, len(data)-pos)
	}
	var nodes []*json.Value
	if elementCount > 0 {
		nodes = make([]*json.Value, 0, elementCount)
	}
	for range elementCount {
		elem, pos, err = binparserElement(data, pos, large)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, elem)
	}
	node = json.NewArray(nodes)
	return node, nil
}

// objects are stored thus:
// | type_identifier(0/1) | elem count | obj size | list of offsets+lengths of keys | list of offsets+lengths of values | actual keys | actual values |
func binparserObject(typ jsonDataType, data []byte, pos int) (node *json.Value, err error) {
	// "large" decides number of bytes used to specify element count and total object size: 4 bytes for large, 2 for small
	large := typ == jsonLargeObject
	var elementCount int // total number of elements (== keys) in this object map. (element can be another object: recursively handled)

	elementCount, pos, err = readInt(data, pos, large)
	if err != nil {
		return nil, err
	}
	_, pos, err = readInt(data, pos, large)
	if err != nil {
		return nil, err
	}
	// Each member has a key entry (2/4-byte offset + 2-byte length) and a value entry (1-byte type + 2/4-byte inline/offset).
	minMemberBytes := 7
	if large {
		minMemberBytes = 11
	}
	if elementCount > (len(data)-pos)/minMemberBytes {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
			"corrupted binary JSON: object element count %d exceeds available bytes %d", elementCount, len(data)-pos)
	}

	keys := make([]string, elementCount) // stores all the keys in this object
	for i := range elementCount {
		var keyOffset int
		var keyLength int
		keyOffset, pos, err = readInt(data, pos, large)
		if err != nil {
			return nil, err
		}
		keyLength, pos, err = readInt(data, pos, false) // keyLength is always a 16-bit int
		if err != nil {
			return nil, err
		}

		keyOffsetStart := keyOffset + 1
		// check that offsets are not out of bounds (can happen only if there is a bug in the parsing code)
		if keyOffsetStart < 0 || keyOffsetStart > len(data) || keyLength > len(data)-keyOffsetStart {
			return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "unable to decode object elements: key at offset %d length %d exceeds data length %d", keyOffset, keyLength, len(data))
		}
		keys[i] = string(data[keyOffsetStart : keyOffsetStart+keyLength])
	}

	var object json.Object
	var elem *json.Value

	// get the value for each key
	for i := range elementCount {
		elem, pos, err = binparserElement(data, pos, large)
		if err != nil {
			return nil, err
		}
		object.Add(keys[i], elem)
	}

	return json.NewObject(object), nil
}
