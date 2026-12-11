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

package checksum

import (
	"bytes"
	"slices"
	"strconv"

	"vitess.io/vitess/go/mysql/binlog"
	"vitess.io/vitess/go/mysql/json"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

// applyJSONDiff applies the binary JSON diff of a PARTIAL_JSON update to
// before, the column's JSON text before the update, and returns the JSON text
// after it. It fails, rather than guess, whenever an operation can't be
// applied exactly as MySQL did: a path that isn't there to replace or remove,
// one that is already there to insert, or a wildcard or range.
func applyJSONDiff(before, diff []byte) ([]byte, error) {
	if len(diff) == 0 {
		// The column was not changed.
		return before, nil
	}
	diffs, null, err := binlog.DecodeBinaryJSONDiff(diff)
	if err != nil {
		return nil, err
	}
	if null {
		return json.ValueNull.MarshalTo(nil), nil
	}
	var p json.Parser
	doc, err := p.ParseBytes(before)
	if err != nil {
		return nil, vterrors.Wrap(err, "cannot parse the JSON value before a partial update")
	}
	for _, d := range diffs {
		if doc, err = applyOne(doc, d); err != nil {
			return nil, vterrors.Wrapf(err, "JSON diff %s %q", opName(d.Op), d.Path)
		}
	}
	return doc.MarshalTo(nil), nil
}

func applyOne(doc *json.Value, d binlog.JSONDiff) (*json.Value, error) {
	var pp json.PathParser
	path, err := pp.ParseBytes(d.Path)
	if err != nil {
		return nil, err
	}
	if path.ContainsWildcards() {
		return nil, errInexact("the path has a wildcard or a range")
	}
	if path.IsRootPath() {
		if d.Op != binlog.JSONDiffReplace {
			return nil, errInexact("only a replace can apply to the whole document")
		}
		return d.Value, nil
	}

	if d.Op == binlog.JSONDiffInsert && d.Path[len(d.Path)-1] == ']' {
		return insertArrayElement(doc, d)
	}

	before := matches(path, doc)
	nodes := countNodes(doc)
	switch d.Op {
	case binlog.JSONDiffReplace, binlog.JSONDiffRemove:
		if len(before) != 1 {
			return nil, errInexact("the path doesn't name exactly one value")
		}
	case binlog.JSONDiffInsert:
		if len(before) != 0 {
			return nil, errInexact("the path already names a value")
		}
	}

	switch d.Op {
	case binlog.JSONDiffReplace:
		err = json.ApplyTransform(json.Replace, doc, []*json.Path{path}, []*json.Value{d.Value})
	case binlog.JSONDiffInsert:
		err = json.ApplyTransform(json.Insert, doc, []*json.Path{path}, []*json.Value{d.Value})
	case binlog.JSONDiffRemove:
		err = json.ApplyTransform(json.Remove, doc, []*json.Path{path}, nil)
	default:
		return nil, errInexact("unknown operation")
	}
	if err != nil {
		return nil, err
	}

	// Check the operation took. ApplyTransform does nothing, silently, when a
	// path leads nowhere, as when the parent of an inserted member is missing.
	// Values are compared by pointer, which can't tell apart the shared true,
	// false and null values: for a replace or an insert that is still right,
	// since the value at the path is then the one wanted, but a removal is
	// checked by the document shrinking instead.
	switch d.Op {
	case binlog.JSONDiffReplace, binlog.JSONDiffInsert:
		if after := matches(path, doc); len(after) != 1 || after[0] != d.Value {
			return nil, errInexact("the value didn't land at the path")
		}
	case binlog.JSONDiffRemove:
		if countNodes(doc) >= nodes {
			return nil, errInexact("the value wasn't removed")
		}
	}
	return doc, nil
}

// countNodes counts the values in v, v included.
func countNodes(v *json.Value) int {
	n := 1
	if obj, ok := v.Object(); ok {
		obj.Visit(func(_ string, child *json.Value) { n += countNodes(child) })
	}
	if ary, ok := v.Array(); ok {
		for _, child := range ary {
			n += countNodes(child)
		}
	}
	return n
}

// matches returns the values path names in doc, without MySQL's wrapping of
// a scalar as a one-element array: a diff names the exact location it changed.
func matches(path *json.Path, doc *json.Value) []*json.Value {
	var out []*json.Value
	path.Match(doc, false, func(v *json.Value) { out = append(out, v) })
	return out
}

func errInexact(why string) error {
	return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "can't apply exactly: %s", why)
}

func opName(op binlog.JSONDiffOp) string {
	switch op {
	case binlog.JSONDiffReplace:
		return "REPLACE"
	case binlog.JSONDiffInsert:
		return "INSERT"
	case binlog.JSONDiffRemove:
		return "REMOVE"
	}
	return "UNKNOWN"
}

// insertArrayElement applies an INSERT whose path ends in an array index: the
// value goes in at that index, and the elements from it on shift up, as
// JSON_ARRAY_INSERT does. An index at or past the end appends.
func insertArrayElement(doc *json.Value, d binlog.JSONDiff) (*json.Value, error) {
	// The last leg is [n]: a quoted member ends in '"', and an unquoted one
	// can't contain ']'.
	open := bytes.LastIndexByte(d.Path, '[')
	if open < 1 {
		return nil, errInexact("the path doesn't end in an array index")
	}
	idx, err := strconv.Atoi(string(d.Path[open+1 : len(d.Path)-1]))
	if err != nil || idx < 0 {
		return nil, errInexact("the array index isn't a plain number")
	}
	var pp json.PathParser
	parentPath, err := pp.ParseBytes(d.Path[:open])
	if err != nil {
		return nil, err
	}
	parents := matches(parentPath, doc)
	if len(parents) != 1 {
		return nil, errInexact("the path's array doesn't exist")
	}
	ary, ok := parents[0].Array()
	if !ok {
		return nil, errInexact("the path's parent isn't an array")
	}
	// MySQL logs an element added past the end of an array, as by
	// JSON_SET('$.a[9]', ...) on a shorter array, at the index it was asked
	// for, and appends it.
	idx = min(idx, len(ary))
	grown := json.NewArray(slices.Insert(slices.Clone(ary), idx, d.Value))
	if parentPath.IsRootPath() {
		return grown, nil
	}
	if err := json.ApplyTransform(json.Replace, doc, []*json.Path{parentPath}, []*json.Value{grown}); err != nil {
		return nil, err
	}
	if after := matches(parentPath, doc); len(after) != 1 || after[0] != grown {
		return nil, errInexact("the array wasn't replaced")
	}
	return doc, nil
}
