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

package vreplication

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"maps"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/colldata"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/mysqlctl"
	"vitess.io/vitess/go/vt/vterrors"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

var (
	writesetTextValueMarker = [2]byte{0xFF, 0x00}
	// writesetKeySeparator separates the table name from the key values in
	// the digest. A package-level array (Go has no []byte constants) so
	// writesetDigestInit never allocates for it.
	writesetKeySeparator = [1]byte{':'}
)

// fieldIndexForName resolves a column-name lookup in a field-index map by
// trying the exact spelling first and falling back to lowercase. The maps are
// populated with both variants to bridge the case-sensitivity gap between
// sqlparser output and raw binlog field names.
func fieldIndexForName(fieldIdx map[string]int, colName string) (int, bool) {
	if idx, ok := fieldIdx[colName]; ok {
		return idx, true
	}
	idx, ok := fieldIdx[strings.ToLower(colName)]
	return idx, ok
}

// writesetDigestAddPayload writes a length-prefixed payload into the digest.
// The length prefix keeps concatenated payloads unambiguous so two different
// byte sequences cannot hash to the same digest by coincidental boundary
// alignment.
func writesetDigestAddPayload(d *xxhash.Digest, payload []byte) {
	var scratch [8]byte
	binary.LittleEndian.PutUint64(scratch[:], uint64(len(payload)))
	d.Write(scratch[:])
	d.Write(payload)
}

// NOTE on collisions: writeset keys are 64-bit xxhash digests. A hash
// collision between two unrelated keys creates a FALSE conflict (needless
// serialization) — never a missed one — so collisions degrade throughput,
// not correctness.
//
// writesetDigestInit initializes an xxhash digest with the table name
// followed by a ':' separator. Callers declare a stack-local xxhash.Digest
// and pass its address to avoid heap allocation. xxhash provides better
// throughput than FNV-1a for writeset keys with multiple PK columns.
func writesetDigestInit(d *xxhash.Digest, tableName string) {
	d.Reset()
	d.WriteString(tableName)
	d.Write(writesetKeySeparator[:])
}

// writesetDigestAddValue folds a sqltypes.Value into the digest by writing
// its type discriminator (2 bytes, little-endian) followed by its raw bytes.
// querypb.Type is a 16-bit enum and using a 1-byte discriminator would let
// future types whose low byte collides (e.g. a hypothetical Type=N and
// Type=N+256) hash to the same key — silently letting truly conflicting
// transactions run in parallel.
func writesetDigestAddValue(d *xxhash.Digest, v sqltypes.Value) {
	var scratch [8]byte
	raw := v.Raw()
	binary.LittleEndian.PutUint64(scratch[:], uint64(2+len(raw)))
	d.Write(scratch[:])
	binary.LittleEndian.PutUint16(scratch[:2], uint16(v.Type()))
	d.Write(scratch[:2])
	d.Write(raw)
}

// writesetDigestAddFieldValue folds a column value into the digest so that
// values MySQL considers equal hash to the same writeset key, or conflict
// detection would let truly-conflicting txns run in parallel:
//   - text values hash their collation weight string, which folds case,
//     accents and ignorable codepoints as the collation does. Under PAD SPACE
//     collations, trailing weights equal to the weight of a space are
//     dropped, since MySQL compares as if the shorter value were padded with
//     spaces; that covers every codepoint that weighs like a space (e.g.
//     U+00A0 under the legacy UCA collations), not only ' ' itself.
//   - text values under a _bin collation hash their bytes without the trailing
//     spaces. MySQL reports their columns with a binary type, so only the
//     collation tells them apart from real binary columns, whose trailing
//     spaces count. Trailing zero bytes go too, as a space in ucs2, utf16 and
//     utf32 has them. That can only make different values hash alike (a false
//     conflict), as it also does for utf8mb4_0900_bin, the one NO PAD
//     collation among them.
//   - a negative zero FLOAT/DOUBLE hashes as zero, since -0 = 0 in MySQL.
func writesetDigestAddFieldValue(d *xxhash.Digest, field *querypb.Field, v sqltypes.Value) error {
	if field != nil && sqltypes.IsFloat(field.Type) {
		writesetDigestAddValue(d, canonicalFloatZero(v))
		return nil
	}
	if field == nil || !sqltypes.IsText(field.Type) || field.Charset == 0 {
		if fieldHasBinCollation(field) {
			v = sqltypes.MakeTrusted(v.Type(), bytes.TrimRight(v.Raw(), " \x00"))
		}
		writesetDigestAddValue(d, v)
		return nil
	}

	collationID := collations.ID(field.Charset)
	collation := colldata.Lookup(collationID)
	if collation == nil {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "unknown collation %d for field %s", field.Charset, field.Name)
	}

	bufp := writesetWeightStringPool.Get().(*[]byte)
	weights := collation.WeightString((*bufp)[:0], v.Raw(), 0)
	if collationUsesPadSpace(collation) {
		spaceWeight := collationSpaceWeight(collationID, collation)
		if len(spaceWeight) == 0 {
			writesetWeightStringPool.Put(bufp)
			return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "collation %d has no space weight for field %s", field.Charset, field.Name)
		}
		// Stripping a misaligned suffix can only make different values hash
		// alike (a false conflict), never make equal values hash apart.
		for bytes.HasSuffix(weights, spaceWeight) {
			weights = weights[:len(weights)-len(spaceWeight)]
		}
	}
	semanticHash := xxhash.Sum64(weights)
	if cap(weights) <= writesetWeightStringPoolMaxCap {
		*bufp = weights[:0]
		writesetWeightStringPool.Put(bufp)
	}

	// Fixed-size stack buffer: marker followed by the 8-byte collation hash.
	var payload [len(writesetTextValueMarker) + 8]byte
	copy(payload[:], writesetTextValueMarker[:])
	binary.LittleEndian.PutUint64(payload[len(writesetTextValueMarker):], semanticHash)
	writesetDigestAddPayload(d, payload[:])
	return nil
}

// fieldHasBinCollation reports whether a field is a text column with a _bin
// collation, which streams with a binary type. Its charset is 0 for a collation
// that Vitess doesn't know, such as gbk_bin. A real binary column has the binary
// collation.
func fieldHasBinCollation(field *querypb.Field) bool {
	return field != nil && sqltypes.IsBinary(field.Type) &&
		field.Charset != collations.CollationBinaryID
}

// writesetWeightStringPoolMaxCap bounds the buffers kept in
// writesetWeightStringPool, so one large value does not pin a large buffer.
const writesetWeightStringPoolMaxCap = 64 * 1024

// writesetWeightStringPool reuses weight string buffers across text key values.
var writesetWeightStringPool = sync.Pool{New: func() any {
	b := make([]byte, 0, 256)
	return &b
}}

// collationSpaceWeights caches, per collation ID, the weight string of a single
// space.
var collationSpaceWeights sync.Map

// collationSpaceWeight returns the weight string of a single space under the
// collation, or nil if its charset cannot encode one.
func collationSpaceWeight(id collations.ID, collation colldata.Collation) []byte {
	if weight, ok := collationSpaceWeights.Load(id); ok {
		return weight.([]byte)
	}
	var encoded [8]byte
	n := collation.Charset().EncodeRune(encoded[:], ' ')
	var weight []byte
	if n > 0 {
		weight = collation.WeightString(nil, encoded[:n], 0)
	}
	collationSpaceWeights.Store(id, weight)
	return weight
}

// canonicalFloatZero returns v with a negative zero FLOAT/DOUBLE rewritten as
// zero, since MySQL treats -0 and 0 as equal (e.g. in a unique index).
func canonicalFloatZero(v sqltypes.Value) sqltypes.Value {
	raw := v.Raw()
	if len(raw) < 2 || raw[0] != '-' {
		return v
	}
	f, err := strconv.ParseFloat(string(raw), 64)
	if err != nil || f != 0 {
		return v
	}
	return sqltypes.MakeTrusted(v.Type(), raw[1:])
}

// collationUsesPadSpace reports whether the given collation compares strings
// as if right-padded with spaces, as information_schema.COLLATIONS's
// PAD_ATTRIBUTE does.
func collationUsesPadSpace(collation colldata.Collation) bool {
	switch collation.(type) {
	case *colldata.Collation_utf8mb4_uca_0900, *colldata.Collation_utf8mb4_0900_bin,
		*colldata.Collation_binary:
		return false
	default:
		return true
	}
}

// fkConstraintRef represents one foreign key constraint on a table.
// It maps one or more child columns to a parent table, allowing the
// parallel apply writeset to include FK reference keys that conflict
// with the parent table's writeset keys.
type fkConstraintRef struct {
	ParentTable           string   // referenced parent table name
	ChildColumnNames      []string // child column names, in FK ordinal order
	ReferencedColumnNames []string // parent column names, in FK ordinal order
	DeleteRule            string   // referential DELETE_RULE, uppercase (e.g. "CASCADE", "NO ACTION")
	UpdateRule            string   // referential UPDATE_RULE, uppercase
	// HashIncompatible is set when a child/parent column pair can hold
	// values that the FK check treats as equal but that hash to different
	// writeset keys (see fkColumnsHashAlike), so the FK keys cannot order
	// the two tables' transactions. Both tables then serialize (see
	// buildCascadeUnsafeTables).
	HashIncompatible bool
}

// parentFKRef represents a foreign key constraint from the parent table's
// perspective. When a parent row changes, we generate writeset keys using the
// referenced column values so they conflict with child-side FK keys.
type parentFKRef struct {
	ParentTable           string   // the parent table name (same as the table being modified)
	ReferencedColumnNames []string // parent column names referenced by the FK
}

// buildParentFKRefs builds a reverse map from parent table name to the FK
// constraints that reference it. This allows parent-side rows to generate
// writeset keys that match child-side FK keys.
func buildParentFKRefs(fkRefs map[string][]fkConstraintRef) map[string][]parentFKRef {
	if len(fkRefs) == 0 {
		return nil
	}
	result := make(map[string][]parentFKRef)
	for _, refs := range fkRefs {
		for _, ref := range refs {
			result[ref.ParentTable] = append(result[ref.ParentTable], parentFKRef{
				ParentTable:           ref.ParentTable,
				ReferencedColumnNames: ref.ReferencedColumnNames,
			})
		}
	}
	return result
}

// buildCanonicalTargetTableNames builds a lowercase→original-case map of
// target table names so canonicalTargetTableName can line up FK-graph lookups
// with the various case variants that arrive from DDL, binlog events, and
// replicator plans. Entries with ambiguous casing (two different target
// names sharing the same lowercase key) are dropped rather than silently
// picking one.
func buildCanonicalTargetTableNames(tablePlans map[string]*TablePlan) map[string]string {
	if len(tablePlans) == 0 {
		return nil
	}
	canonical := make(map[string]string, len(tablePlans))
	ambiguous := make(map[string]struct{})
	for _, plan := range tablePlans {
		if plan == nil || plan.TargetName == "" {
			continue
		}
		key := strings.ToLower(plan.TargetName)
		if _, ok := ambiguous[key]; ok {
			continue
		}
		if existing, ok := canonical[key]; ok {
			if existing != plan.TargetName {
				delete(canonical, key)
				ambiguous[key] = struct{}{}
			}
			continue
		}
		canonical[key] = plan.TargetName
	}
	if len(canonical) == 0 {
		return nil
	}
	return canonical
}

// canonicalTargetTableName resolves a possibly case-varying name to the exact
// target-table key used in tablePlans. Returns the input unchanged when no
// canonical match exists so lookups miss cleanly rather than silently hitting
// a sibling table.
func canonicalTargetTableName(name string, canonical map[string]string) string {
	if name == "" || len(canonical) == 0 {
		return name
	}
	if resolved, ok := canonical[strings.ToLower(name)]; ok {
		return resolved
	}
	return name
}

// resolveFKRefsForTable collects FK constraints whose child table matches the
// given name (compared canonically). Returned refs have their ParentTable
// canonicalized so the writeset digest for a child row hashes under the same
// table-name key as the parent's writeset, which is what makes the two sides
// conflict.
func resolveFKRefsForTable(tableName string, refs map[string][]fkConstraintRef, canonical map[string]string) []fkConstraintRef {
	if tableName == "" || len(refs) == 0 {
		return nil
	}
	resolvedTableName := canonicalTargetTableName(tableName, canonical)
	var resolved []fkConstraintRef
	for name, tableRefs := range refs {
		if canonicalTargetTableName(name, canonical) != resolvedTableName {
			continue
		}
		start := len(resolved)
		resolved = append(resolved, tableRefs...)
		for i := start; i < len(resolved); i++ {
			resolved[i].ParentTable = canonicalTargetTableName(resolved[i].ParentTable, canonical)
		}
	}
	return resolved
}

// resolveParentFKRefsForTable is the parent-side counterpart to
// resolveFKRefsForTable: when a parent row changes, we need FK-style writeset
// keys keyed on the parent's referenced columns so the change conflicts with
// the child-side FK keys.
func resolveParentFKRefsForTable(tableName string, refs map[string][]parentFKRef, canonical map[string]string) []parentFKRef {
	if tableName == "" || len(refs) == 0 {
		return nil
	}
	resolvedTableName := canonicalTargetTableName(tableName, canonical)
	var resolved []parentFKRef
	for name, tableRefs := range refs {
		if canonicalTargetTableName(name, canonical) != resolvedTableName {
			continue
		}
		start := len(resolved)
		resolved = append(resolved, tableRefs...)
		for i := start; i < len(resolved); i++ {
			resolved[i].ParentTable = canonicalTargetTableName(resolved[i].ParentTable, canonical)
		}
	}
	return resolved
}

type txnWritesetCache struct {
	fieldIdxCache        map[string]map[string]int
	canonicalTargetNames map[string]string
	resolvedFKRefs       map[string][]fkConstraintRef
	resolvedParentRefs   map[string][]parentFKRef
	// identityIdxCache caches, per source table name, the plan's identity
	// column positions resolved against the streamed fields. The list is
	// stable per plan, so resolving it per row change would allocate a
	// slice per change for composite-identity tables.
	identityIdxCache map[string][]int
	// planByTarget maps canonical target table names to their plans, for
	// FK parent lookups (tablePlans itself is keyed by SOURCE table name).
	planByTarget map[string]*TablePlan
	// fkStreamedValidated records child source-table names whose FK refs
	// have been validated against their parent plans' streamed metadata.
	fkStreamedValidated map[string]struct{}
	// relevantColsCache caches, per source table name, the set of column
	// indexes the writeset depends on (PK plus FK-joined columns). Building
	// it is O(columns + FK refs) with a map allocation, which is too
	// expensive to repeat for every row change in the hot path.
	relevantColsCache map[string]map[int]struct{}
	// uniqueKeyIdxCache caches, per source table name, the resolved field
	// positions of each hashable unique secondary index (plan.UniqueKeyColumns),
	// so the column-name lookups happen once per table instead of per change.
	uniqueKeyIdxCache map[string][][]int
}

// writesetKeysForParentFKRef generates writeset keys for a parent table row
// based on foreign key constraints that reference this table. The hash uses
// parentTable:referencedColValues, matching the child-side FK key hash.
// Returns an error if the FK columns are missing from the streamed field list,
// so the caller can force serialization instead of silently dropping the edge.
func writesetKeysForParentFKRef(ref *parentFKRef, fields []*querypb.Field, fieldIdx map[string]int, beforeVals, afterVals []sqltypes.Value, keySet map[uint64]struct{}) error {
	appendKey := func(vals []sqltypes.Value) error {
		if len(vals) == 0 {
			return nil
		}
		var d xxhash.Digest
		writesetDigestInit(&d, ref.ParentTable)
		for _, colName := range ref.ReferencedColumnNames {
			idx, ok := fieldIndexForName(fieldIdx, colName)
			if !ok {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "FK referenced column %q not in streamed fields for parent table %s", colName, ref.ParentTable)
			}
			if idx >= len(fields) {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "FK referenced column %q index %d out of range for parent table fields %s", colName, idx, ref.ParentTable)
			}
			if idx >= len(vals) {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "FK referenced column %q index %d out of range for parent table %s", colName, idx, ref.ParentTable)
			}
			val := vals[idx]
			if val.IsNull() {
				return nil
			}
			if err := writesetDigestAddFieldValue(&d, fields[idx], val); err != nil {
				return err
			}
		}
		keySet[d.Sum64()] = struct{}{}
		return nil
	}
	if err := appendKey(beforeVals); err != nil {
		return err
	}
	return appendKey(afterVals)
}

// writesetKeysForFKRef generates writeset keys based on a foreign key constraint.
// For each row (before and after), it looks up the child column values and produces
// a hash keyed on the parent table name and FK column values, which will conflict
// with the parent table's PK-based writeset key, forcing serialization of
// dependent txns.
// Returns an error if FK columns are missing from the streamed field list.
func writesetKeysForFKRef(ref *fkConstraintRef, fields []*querypb.Field, fieldIdx map[string]int, beforeVals, afterVals []sqltypes.Value, keySet map[uint64]struct{}) error {
	if ref == nil {
		return nil
	}
	appendFKKey := func(vals []sqltypes.Value) error {
		if len(vals) == 0 {
			return nil
		}
		var d xxhash.Digest
		writesetDigestInit(&d, ref.ParentTable)
		for _, colName := range ref.ChildColumnNames {
			idx, ok := fieldIndexForName(fieldIdx, colName)
			if !ok {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "FK child column %q not in streamed fields for table referencing %s", colName, ref.ParentTable)
			}
			if idx >= len(fields) {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "FK child column %q index %d out of range for table fields referencing %s", colName, idx, ref.ParentTable)
			}
			if idx >= len(vals) {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "FK child column %q index %d out of range for table referencing %s", colName, idx, ref.ParentTable)
			}
			val := vals[idx]
			// In MySQL, if any referencing column in an FK is NULL, the FK
			// constraint is not enforced for that row. Skip generating a
			// writeset key in that case to avoid artificial conflicts.
			if val.IsNull() {
				return nil
			}
			if err := writesetDigestAddFieldValue(&d, fields[idx], val); err != nil {
				return err
			}
		}
		keySet[d.Sum64()] = struct{}{}
		return nil
	}
	if err := appendFKKey(beforeVals); err != nil {
		return err
	}
	return appendFKKey(afterVals)
}

// writesetKeysForUniqueKey emits conflict keys for one hashable unique
// secondary index, for both row images, mirroring MySQL's WRITESET tracking.
// A NULL in any key column emits no key for that image: MySQL unique indexes
// permit multiple NULLs, so a NULL-valued key cannot conflict with anything.
// The index ordinal is folded into the digest so different indexes on the
// same table produce distinct key spaces (a cross-index hash collision would
// only over-serialize, but unambiguous inputs are cheap).
func writesetKeysForUniqueKey(tableName string, ordinal int, colIdxs []int, fields []*querypb.Field, beforeVals, afterVals []sqltypes.Value, keySet map[uint64]struct{}) error {
	appendKey := func(vals []sqltypes.Value) error {
		if len(vals) == 0 {
			return nil
		}
		var d xxhash.Digest
		writesetDigestInit(&d, tableName)
		var ordinalScratch [8]byte
		binary.LittleEndian.PutUint64(ordinalScratch[:], uint64(ordinal))
		writesetDigestAddPayload(&d, ordinalScratch[:])
		for _, idx := range colIdxs {
			if idx >= len(vals) {
				return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "unique key index out of range for %s", tableName)
			}
			val := vals[idx]
			// A NULL key column cannot conflict: MySQL unique indexes permit
			// multiple NULLs. Emit no key for this image.
			if val.IsNull() {
				return nil
			}
			var field *querypb.Field
			if idx < len(fields) {
				field = fields[idx]
			}
			if err := writesetDigestAddFieldValue(&d, field, val); err != nil {
				return err
			}
		}
		keySet[d.Sum64()] = struct{}{}
		return nil
	}
	if err := appendKey(beforeVals); err != nil {
		return err
	}
	return appendKey(afterVals)
}

// writesetFieldsHashCompatible reports whether two streamed fields produce
// identical digests for logically-equal values. writesetDigestAddFieldValue
// hashes text fields via their collation (driven by Field.Charset) and
// everything else as a 2-byte type discriminator plus raw bytes — so the FK
// child/parent hash equality the scheduler relies on requires matching
// textness, charset (text), or exact type (non-text). MySQL reports text with a
// _bin collation as a binary type, so there the charset has to match too.
func writesetFieldsHashCompatible(a, b *querypb.Field) bool {
	if a == nil || b == nil {
		return false
	}
	aText := sqltypes.IsText(a.Type) && a.Charset != 0
	bText := sqltypes.IsText(b.Type) && b.Charset != 0
	if aText != bText {
		return false
	}
	if aText {
		return a.Charset == b.Charset
	}
	return a.Type == b.Type && a.Charset == b.Charset
}

// validateFKStreamedFieldCompatibility fails closed when a child table's FK
// columns and the parent's referenced columns have hash-incompatible STREAMED
// field metadata. queryFKRefs validates the TARGET schema, but the digests
// are computed from the SOURCE (FIELD-event) metadata, which can diverge for
// target-only FKs (e.g. source child latin1 vs source parent utf8mb4, or INT
// vs BIGINT): equal logical values would then hash to different keys and the
// child/parent transactions could reorder. Parents whose plan has not been
// streamed yet are skipped — they cannot generate parent-side keys until
// their FIELD event arrives, and FIELD-bearing transactions serialize.
func validateFKStreamedFieldCompatibility(childPlan *TablePlan, childFieldIdx map[string]int, refs []fkConstraintRef, cache *txnWritesetCache, tablePlans map[string]*TablePlan) error {
	if len(refs) == 0 {
		return nil
	}
	var planByTarget map[string]*TablePlan
	if cache != nil && cache.planByTarget != nil {
		planByTarget = cache.planByTarget
	} else {
		planByTarget = make(map[string]*TablePlan, len(tablePlans))
		for _, plan := range tablePlans {
			if plan != nil && plan.TargetName != "" {
				planByTarget[plan.TargetName] = plan
			}
		}
		if cache != nil {
			cache.planByTarget = planByTarget
		}
	}
	for i := range refs {
		ref := &refs[i]
		// A collation-mismatched FK child column hashes values under the
		// streamed collation while the target enforces the FK match under
		// its own: target-equal values could hash apart, so the child/parent
		// conflict edge cannot be trusted. Checked before the parent-plan
		// skip below: the child side emits FK keys whether or not the parent
		// has streamed yet.
		for _, childCol := range ref.ChildColumnNames {
			if _, ok := childPlan.WritesetCollationMismatchColumns[strings.ToLower(childCol)]; ok {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"FK child column %q referencing %s hashes under a streamed collation that differs from the target's: forcing serialization",
					childCol, ref.ParentTable)
			}
			if _, ok := childPlan.WritesetTypeMismatchColumns[strings.ToLower(childCol)]; ok {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"FK child column %q referencing %s is enforced under a target column type that differs from the streamed type: forcing serialization",
					childCol, ref.ParentTable)
			}
		}
		parentPlan := planByTarget[ref.ParentTable]
		if parentPlan == nil || len(parentPlan.Fields) == 0 {
			continue
		}
		for _, refCol := range ref.ReferencedColumnNames {
			if _, ok := parentPlan.WritesetCollationMismatchColumns[strings.ToLower(refCol)]; ok {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"FK referenced column %q on parent table %s hashes under a streamed collation that differs from the target's: forcing serialization",
					refCol, ref.ParentTable)
			}
			if _, ok := parentPlan.WritesetTypeMismatchColumns[strings.ToLower(refCol)]; ok {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"FK referenced column %q on parent table %s is enforced under a target column type that differs from the streamed type: forcing serialization",
					refCol, ref.ParentTable)
			}
		}
		parentFieldIdx := make(map[string]int, len(parentPlan.Fields))
		for j, f := range parentPlan.Fields {
			if f == nil {
				continue
			}
			parentFieldIdx[f.Name] = j
			parentFieldIdx[strings.ToLower(f.Name)] = j
		}
		for k, childCol := range ref.ChildColumnNames {
			if k >= len(ref.ReferencedColumnNames) {
				break
			}
			childIdx, ok := fieldIndexForName(childFieldIdx, childCol)
			if !ok || childIdx >= len(childPlan.Fields) {
				continue // missing columns are caught by the key emitters
			}
			parentIdx, ok := fieldIndexForName(parentFieldIdx, ref.ReferencedColumnNames[k])
			if !ok || parentIdx >= len(parentPlan.Fields) {
				continue
			}
			if !writesetFieldsHashCompatible(childPlan.Fields[childIdx], parentPlan.Fields[parentIdx]) {
				return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
					"FK streamed field metadata mismatch between child column %q and parent %s.%q: forcing serialization",
					childCol, ref.ParentTable, ref.ReferencedColumnNames[k])
			}
		}
	}
	return nil
}

// buildTxnWriteset builds writeset keys for the given events.
// fieldIdxCache is an optional cache of field-name→index maps, shared
// across transactions on the same scheduler goroutine. Pass nil to
// use a local cache (e.g. in tests).
func buildTxnWriteset(tablePlans map[string]*TablePlan, fkRefs map[string][]fkConstraintRef, parentRefs map[string][]parentFKRef, events []*binlogdatapb.VEvent, fieldIdxCaches ...map[string]map[string]int) ([]uint64, error) {
	var cache *txnWritesetCache
	if len(fieldIdxCaches) > 0 && fieldIdxCaches[0] != nil {
		cache = &txnWritesetCache{fieldIdxCache: fieldIdxCaches[0]}
	}
	return buildTxnWritesetWithCache(tablePlans, fkRefs, parentRefs, events, cache)
}

// buildTxnWritesetWithCache is the cache-aware core of buildTxnWriteset.
// canonical-name, FK-resolution, and fieldIdx maps are shared across txns
// on the same scheduler goroutine to avoid rebuilding them per txn. Fails
// closed (returns an error) on partial row images or missing FK columns so
// the caller can route the txn through the serial path instead of producing
// a writeset that misses conflict-determining columns.
func buildTxnWritesetWithCache(tablePlans map[string]*TablePlan, fkRefs map[string][]fkConstraintRef, parentRefs map[string][]parentFKRef, events []*binlogdatapb.VEvent, cache *txnWritesetCache) ([]uint64, error) {
	// Pre-estimate capacity to avoid map rehashing during key insertion.
	// Each row change can produce ~2 keys (before + after).
	estimated := 0
	for _, event := range events {
		if event.Type == binlogdatapb.VEventType_ROW && event.RowEvent != nil {
			estimated += 2 * len(event.RowEvent.RowChanges)
		}
	}
	keySet := make(map[uint64]struct{}, estimated)
	needResolvedFKRefs := len(fkRefs) > 0 || len(parentRefs) > 0
	var canonicalTargetNames map[string]string
	var resolvedFKRefs map[string][]fkConstraintRef
	var resolvedParentRefs map[string][]parentFKRef
	if needResolvedFKRefs {
		if cache != nil {
			canonicalTargetNames = cache.canonicalTargetNames
			resolvedFKRefs = cache.resolvedFKRefs
			resolvedParentRefs = cache.resolvedParentRefs
		}
		if canonicalTargetNames == nil {
			canonicalTargetNames = buildCanonicalTargetTableNames(tablePlans)
			if cache != nil {
				cache.canonicalTargetNames = canonicalTargetNames
			}
		}
		if resolvedFKRefs == nil {
			resolvedFKRefs = make(map[string][]fkConstraintRef)
			if cache != nil {
				cache.resolvedFKRefs = resolvedFKRefs
			}
		}
		if resolvedParentRefs == nil {
			resolvedParentRefs = make(map[string][]parentFKRef)
			if cache != nil {
				cache.resolvedParentRefs = resolvedParentRefs
			}
		}
	}
	var fieldIdxCache map[string]map[string]int
	if cache != nil && cache.fieldIdxCache != nil {
		fieldIdxCache = cache.fieldIdxCache
	} else {
		fieldIdxCache = map[string]map[string]int{}
	}
	for _, event := range events {
		if event.Type != binlogdatapb.VEventType_ROW {
			continue
		}
		rowEvent := event.RowEvent
		if rowEvent == nil {
			continue
		}
		// tablePlans is keyed by the FIELD event's source TableName. We rely
		// on vstreamer emitting identical-case TableName for both the FIELD
		// and the subsequent ROW events of the same table — they share a
		// single per-stream cache. We do NOT canonicalize via
		// canonicalTargetTableName here because that operates on TARGET
		// names; the SOURCE-name space is independent and a case-insensitive
		// fold could conflate distinct source tables on case-sensitive
		// filesystems (lower_case_table_names=0).
		plan := tablePlans[rowEvent.TableName]
		if plan == nil {
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "missing table plan for %s", rowEvent.TableName)
		}
		targetTableName := plan.TargetName
		var refs []fkConstraintRef
		var pRefs []parentFKRef
		if needResolvedFKRefs {
			var ok bool
			refs, ok = resolvedFKRefs[targetTableName]
			if !ok {
				refs = resolveFKRefsForTable(targetTableName, fkRefs, canonicalTargetNames)
				resolvedFKRefs[targetTableName] = refs
			}
			pRefs, ok = resolvedParentRefs[targetTableName]
			if !ok {
				pRefs = resolveParentFKRefsForTable(targetTableName, parentRefs, canonicalTargetNames)
				resolvedParentRefs[targetTableName] = pRefs
			}
		}
		// Build fieldIdx once per table for FK, composite identity, and
		// unique-key column lookups.
		var fieldIdx map[string]int
		if len(refs) > 0 || len(pRefs) > 0 || len(plan.IdentityColumns) > 1 || len(plan.UniqueKeyColumns) > 0 {
			var ok bool
			fieldIdx, ok = fieldIdxCache[rowEvent.TableName]
			if !ok {
				fieldIdx = make(map[string]int, len(plan.Fields))
				for i, f := range plan.Fields {
					fieldIdx[f.Name] = i
					fieldIdx[strings.ToLower(f.Name)] = i
				}
				fieldIdxCache[rowEvent.TableName] = fieldIdx
			}
		}
		// Fail closed when this child's FK columns and the parent's
		// referenced columns have hash-incompatible STREAMED metadata
		// (validated once per child table per fetch; parents without a
		// streamed plan yet are re-checked on later transactions).
		if len(refs) > 0 {
			validated := false
			if cache != nil {
				_, validated = cache.fkStreamedValidated[rowEvent.TableName]
			}
			if !validated {
				if err := validateFKStreamedFieldCompatibility(plan, fieldIdx, refs, cache, tablePlans); err != nil {
					return nil, err
				}
				if cache != nil {
					if cache.fkStreamedValidated == nil {
						cache.fkStreamedValidated = make(map[string]struct{})
					}
					cache.fkStreamedValidated[rowEvent.TableName] = struct{}{}
				}
			}
		}
		// Resolve the plan's identity column positions once per table.
		var identityIndexes []int
		if cache != nil {
			if cache.identityIdxCache == nil {
				cache.identityIdxCache = make(map[string][]int)
			}
			var ok bool
			identityIndexes, ok = cache.identityIdxCache[rowEvent.TableName]
			if !ok {
				var err error
				identityIndexes, err = writesetIdentityFieldIndexes(plan, targetTableName, fieldIdx)
				if err != nil {
					return nil, err
				}
				cache.identityIdxCache[rowEvent.TableName] = identityIndexes
			}
		} else {
			var err error
			identityIndexes, err = writesetIdentityFieldIndexes(plan, targetTableName, fieldIdx)
			if err != nil {
				return nil, err
			}
		}
		// Resolve the hashable unique secondary indexes' field positions once
		// per table.
		var uniqueKeyIndexes [][]int
		if cache != nil {
			if cache.uniqueKeyIdxCache == nil {
				cache.uniqueKeyIdxCache = make(map[string][][]int)
			}
			var ok bool
			uniqueKeyIndexes, ok = cache.uniqueKeyIdxCache[rowEvent.TableName]
			if !ok {
				var err error
				uniqueKeyIndexes, err = writesetUniqueKeyFieldIndexes(plan, targetTableName, fieldIdx)
				if err != nil {
					return nil, err
				}
				cache.uniqueKeyIdxCache[rowEvent.TableName] = uniqueKeyIndexes
			}
		} else {
			var err error
			uniqueKeyIndexes, err = writesetUniqueKeyFieldIndexes(plan, targetTableName, fieldIdx)
			if err != nil {
				return nil, err
			}
		}
		// Resolve the writeset-relevant column set once per table.
		var relevantCols map[int]struct{}
		if cache != nil {
			if cache.relevantColsCache == nil {
				cache.relevantColsCache = make(map[string]map[int]struct{})
			}
			var ok bool
			relevantCols, ok = cache.relevantColsCache[rowEvent.TableName]
			if !ok {
				relevantCols = writesetRelevantColumns(plan, fieldIdx, refs, pRefs)
				cache.relevantColsCache[rowEvent.TableName] = relevantCols
			}
		} else {
			relevantCols = writesetRelevantColumns(plan, fieldIdx, refs, pRefs)
		}
		for _, change := range rowEvent.RowChanges {
			// Partial row images (DataColumns/JsonPartialValues) omit columns
			// from the binlog payload. buildTxnWriteset decodes rows with
			// sqltypes.MakeRowTrusted(plan.Fields, change.Before/After), which
			// treats the streamed values as positional and ignores the bitmaps.
			// That makes both PK and FK hashing unsafe: omitted columns can
			// shift later values into the wrong field slots. BEFORE images are
			// ambiguous too: vstreamer can encode omitted columns as -1 lengths,
			// but it only publishes DataColumns for AFTER rows.
			// Fail closed until writeset reconstruction becomes bitmap-aware.
			isPartialRow := change.DataColumns != nil || change.JsonPartialValues != nil
			if !isPartialRow && plan.Fields != nil {
				// Use != (not <) so an over-sized row image — which can arise
				// from a stale plan that's missing a column the source still
				// streams — also fails closed instead of running MakeRowTrusted
				// past the end of plan.Fields and nil-derefing.
				isPartialRow = (change.Before != nil && len(change.Before.Lengths) != len(plan.Fields)) ||
					(change.After != nil && len(change.After.Lengths) != len(plan.Fields))
			}
			if !isPartialRow {
				isPartialRow = rowHasNegativeRelevantLengths(change.Before, relevantCols) ||
					rowHasNegativeRelevantLengths(change.After, relevantCols)
			}
			if isPartialRow {
				return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "partial row image on table %s: forcing serialization", rowEvent.TableName)
			}
			// Decode Before/After row values once per change.
			var beforeVals, afterVals []sqltypes.Value
			if change.Before != nil && plan.Fields != nil {
				beforeVals = sqltypes.MakeRowTrusted(plan.Fields, change.Before)
			}
			if change.After != nil && plan.Fields != nil {
				afterVals = sqltypes.MakeRowTrusted(plan.Fields, change.After)
			}
			if err := writesetKeysForChangeWithFieldIdx(plan, targetTableName, identityIndexes, beforeVals, afterVals, keySet); err != nil {
				return nil, err
			}
			for ord, colIdxs := range uniqueKeyIndexes {
				if err := writesetKeysForUniqueKey(targetTableName, ord, colIdxs, plan.Fields, beforeVals, afterVals, keySet); err != nil {
					return nil, err
				}
			}
			for i := range refs {
				if err := writesetKeysForFKRef(&refs[i], plan.Fields, fieldIdx, beforeVals, afterVals, keySet); err != nil {
					return nil, err
				}
			}
			// Parent-side: generate FK-aware keys using the referenced columns
			// so parent row changes conflict with child FK keys.
			for i := range pRefs {
				if err := writesetKeysForParentFKRef(&pRefs[i], plan.Fields, fieldIdx, beforeVals, afterVals, keySet); err != nil {
					return nil, err
				}
			}
		}
	}
	if len(keySet) == 0 {
		return nil, nil
	}
	keys := make([]uint64, 0, len(keySet))
	for key := range keySet {
		keys = append(keys, key)
	}
	return keys, nil
}

// writesetRelevantColumns builds the set of column indexes for which a -1
// length must be treated as a partial row image (PK columns plus NOT NULL
// FK-joined columns) for one table plan. Callers cache the result per table
// (see txnWritesetCache.relevantColsCache) so the map is built once per table
// per fetch instead of once per row change.
//
// A -1 length on a relevant column trips the partial-image guard and forces
// serialization, but a NULL value in a full row image is also encoded as a
// -1 length, so only columns where -1 cannot be a legitimate NULL belong
// here:
//
//   - Hashable unique-secondary columns are NOT included. They are commonly
//     nullable, and a NULL unique value cannot conflict (MySQL permits
//     multiple NULLs), so the emitter (writesetKeysForUniqueKey) skips it.
//   - Nullable FK-joined columns are NOT included. Nullable FKs are common
//     in the schemas this feature targets, and a NULL FK is unenforced by
//     MySQL -- it references nothing -- so the emitters
//     (writesetKeysForFKRef, writesetKeysForParentFKRef) skip it. The
//     streams that reach this code carry complete row images for these
//     columns: minimal binlog_row_image is rejected at stream start, an
//     omitted column is a hard vstreamer error unless the noblob
//     experimental flag is set, and noblob only omits blob columns, which
//     cannot be FK members.
//   - NOT NULL FK-joined columns stay in the set: a -1 there can never be a
//     legitimate NULL, so it must mean the column was omitted, and failing
//     closed costs no parallelism.
//
// Including nullable FK columns would force-serialize every transaction that
// touches a NULL FK value and negate the parallelism this change unlocks.
func writesetRelevantColumns(plan *TablePlan, fieldIdx map[string]int, refs []fkConstraintRef, pRefs []parentFKRef) map[int]struct{} {
	relevantColumns := make(map[int]struct{})
	for i, isPK := range plan.PKIndices {
		if isPK {
			relevantColumns[i] = struct{}{}
		}
	}
	addIfNotNullable := func(colName string) {
		idx, ok := fieldIndexForName(fieldIdx, colName)
		if !ok {
			return
		}
		if idx < len(plan.Fields) && plan.Fields[idx].Flags&uint32(querypb.MySqlFlag_NOT_NULL_FLAG) != 0 {
			relevantColumns[idx] = struct{}{}
		}
	}
	for _, ref := range refs {
		for _, colName := range ref.ChildColumnNames {
			addIfNotNullable(colName)
		}
	}
	for _, ref := range pRefs {
		for _, colName := range ref.ReferencedColumnNames {
			addIfNotNullable(colName)
		}
	}
	return relevantColumns
}

// rowHasNegativeRelevantLengths returns true when a row image has -1
// (omitted) lengths for any column the writeset depends on (PK or FK-joined
// column). vstreamer encodes omitted columns as -1 length without publishing
// a DataColumns bitmap on BEFORE rows, and the same sentinel can appear on
// AFTER rows under partial-image producers that do not set a bitmap. Treating
// those as partial images lets us fail closed and serialize instead of
// hashing against wrong-slot (NULL) values.
func rowHasNegativeRelevantLengths(row *querypb.Row, relevantColumns map[int]struct{}) bool {
	if row == nil {
		return false
	}
	for i, length := range row.Lengths {
		if length < 0 {
			if _, ok := relevantColumns[i]; ok {
				return true
			}
		}
	}
	return false
}

// snapshotTablePlans returns a copy-on-write snapshot of tablePlans. It only
// copies the map when the version has changed since the last snapshot, avoiding
// the read-lock hold time of building writesets directly against the live map.
func snapshotTablePlans(mu *sync.RWMutex, tablePlans map[string]*TablePlan, version *atomic.Int64, cachedVersion *int64, cached map[string]*TablePlan) map[string]*TablePlan {
	if tablePlans == nil {
		return nil
	}
	mu.RLock()
	defer mu.RUnlock()
	v := version.Load()
	if cached != nil && v == *cachedVersion {
		return cached
	}
	cp := make(map[string]*TablePlan, len(tablePlans))
	maps.Copy(cp, tablePlans)
	*cachedVersion = v
	return cp
}

// txnTouchesExtraUniqueSecondary reports whether the txn writes any table
// whose plan carries an extra unique secondary index. Those tables have to
// serialize: writeset keys built from PK alone can miss conflicts that the
// secondary unique index would otherwise enforce.
func txnTouchesExtraUniqueSecondary(events []*binlogdatapb.VEvent, tablePlans map[string]*TablePlan) bool {
	for _, event := range events {
		if event.Type != binlogdatapb.VEventType_ROW || event.RowEvent == nil {
			continue
		}
		plan := tablePlans[event.RowEvent.TableName]
		if plan != nil && plan.HasExtraUniqueSecondary {
			return true
		}
	}
	return false
}

// txnTouchesUnsupportedWritesetMapping reports whether any ROW event in the
// txn targets a table whose plan uses a mapping the writeset builder can't
// reason about (expressions, generated columns, lossy casts, etc). The
// scheduler must force serialization so those txns do not slip past conflict
// detection.
func txnTouchesUnsupportedWritesetMapping(events []*binlogdatapb.VEvent, tablePlans map[string]*TablePlan) bool {
	for _, event := range events {
		if event.Type != binlogdatapb.VEventType_ROW || event.RowEvent == nil {
			continue
		}
		plan := tablePlans[event.RowEvent.TableName]
		if plan != nil && plan.HasUnsupportedWritesetMapping {
			return true
		}
	}
	return false
}

// writesetKeysForChange extracts PK-based writeset keys from pre-decoded row
// values and inserts them directly into the caller's keySet map as uint64 hashes.
func writesetKeysForChange(plan *TablePlan, tableName string, beforeVals, afterVals []sqltypes.Value, keySet map[uint64]struct{}) error {
	identityIndexes, err := writesetIdentityFieldIndexes(plan, tableName, nil)
	if err != nil {
		return err
	}
	return writesetKeysForChangeWithFieldIdx(plan, tableName, identityIndexes, beforeVals, afterVals, keySet)
}

// writesetIdentityFieldIndexes resolves a plan's declared identity column
// names to positional indexes into the streamed fields. Multi-column
// identities go through this path; single-column identity plans use a
// simpler fast path elsewhere. Returns an error if any declared column is
// missing from the streamed fields so the caller can serialize the txn.
func writesetIdentityFieldIndexes(plan *TablePlan, tableName string, fieldIdx map[string]int) ([]int, error) {
	if plan == nil || len(plan.IdentityColumns) <= 1 {
		return nil, nil
	}
	if fieldIdx == nil {
		fieldIdx = make(map[string]int, len(plan.Fields))
		for i, f := range plan.Fields {
			if f == nil {
				continue
			}
			fieldIdx[f.Name] = i
			fieldIdx[strings.ToLower(f.Name)] = i
		}
	}
	indexes := make([]int, 0, len(plan.IdentityColumns))
	for _, colName := range plan.IdentityColumns {
		idx, ok := fieldIndexForName(fieldIdx, colName)
		if !ok {
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "writeset identity column %q not in streamed fields for %s", colName, tableName)
		}
		indexes = append(indexes, idx)
	}
	return indexes, nil
}

// writesetUniqueKeyFieldIndexes resolves each hashable unique key's column
// names to positions in the streamed fields. Returns an error (which routes
// to serialization via writesetErrorForcesSerialization's "not in streamed
// fields" match) when a column is missing.
func writesetUniqueKeyFieldIndexes(plan *TablePlan, tableName string, fieldIdx map[string]int) ([][]int, error) {
	if plan == nil || len(plan.UniqueKeyColumns) == 0 {
		return nil, nil
	}
	if fieldIdx == nil {
		fieldIdx = make(map[string]int, len(plan.Fields))
		for i, f := range plan.Fields {
			if f == nil {
				continue
			}
			fieldIdx[f.Name] = i
			fieldIdx[strings.ToLower(f.Name)] = i
		}
	}
	uniqueKeyIndexes := make([][]int, 0, len(plan.UniqueKeyColumns))
	for _, cols := range plan.UniqueKeyColumns {
		indexes := make([]int, 0, len(cols))
		for _, colName := range cols {
			idx, ok := fieldIndexForName(fieldIdx, colName)
			if !ok {
				return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "writeset unique key column %q not in streamed fields for %s", colName, tableName)
			}
			indexes = append(indexes, idx)
		}
		uniqueKeyIndexes = append(uniqueKeyIndexes, indexes)
	}
	return uniqueKeyIndexes, nil
}

// writesetKeysForChangeWithFieldIdx is the indexed variant of
// writesetKeysForChange: it takes the plan's identity column positions
// pre-resolved (see writesetIdentityFieldIndexes) so multi-row txns do not
// re-resolve them per change. The keys it inserts into keySet are what the
// scheduler compares to decide which concurrent txns conflict.
func writesetKeysForChangeWithFieldIdx(plan *TablePlan, tableName string, identityIndexes []int, beforeVals, afterVals []sqltypes.Value, keySet map[uint64]struct{}) error {
	if plan == nil {
		return nil
	}
	if len(plan.PKIndices) == 0 {
		// Fail closed: a plan with no identity must not silently contribute
		// zero keys. In a txn that also touches keyed tables the writeset
		// would be non-empty and this table's rows would race with no
		// conflict tracking at all. The error routes the txn to the serial
		// path (see writesetErrorForcesSerialization).
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "no usable writeset identity for %s", tableName)
	}
	appendKey := func(vals []sqltypes.Value) error {
		if len(vals) == 0 {
			return nil
		}
		var d xxhash.Digest
		writesetDigestInit(&d, tableName)
		hasPK := false
		if len(identityIndexes) > 0 {
			for _, idx := range identityIndexes {
				if idx >= len(vals) {
					return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "pk index out of range for %s", tableName)
				}
				hasPK = true
				var field *querypb.Field
				if idx < len(plan.Fields) {
					field = plan.Fields[idx]
				}
				if err := writesetDigestAddFieldValue(&d, field, vals[idx]); err != nil {
					return err
				}
			}
		} else {
			for i, isPK := range plan.PKIndices {
				if !isPK {
					continue
				}
				if i >= len(vals) {
					return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "pk index out of range for %s", tableName)
				}
				hasPK = true
				var field *querypb.Field
				if i < len(plan.Fields) {
					field = plan.Fields[i]
				}
				if err := writesetDigestAddFieldValue(&d, field, vals[i]); err != nil {
					return err
				}
			}
		}
		if !hasPK {
			// Fail closed, same as the empty-PKIndices case above.
			return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "no usable writeset identity for %s", tableName)
		}
		keySet[d.Sum64()] = struct{}{}
		return nil
	}
	if err := appendKey(beforeVals); err != nil {
		return err
	}
	if err := appendKey(afterVals); err != nil {
		return err
	}
	return nil
}

// queryFKRefs queries information_schema.KEY_COLUMN_USAGE to discover all
// foreign key constraints in the given database. It returns a map from
// child table name to a list of FK constraints. Each constraint includes
// the referenced (parent) table name and the child column names in ordinal
// order, so that writeset keys generated for child rows will match the
// parent table's PK-based writeset keys. A constraint whose column pairs may
// hash FK-equal values apart is returned with HashIncompatible set.
//
// The referential rules come from a second query, because the stream applies
// nothing while it waits for these reads: when it starts, and after a DDL that it
// executes. With REFERENTIAL_CONSTRAINTS joined in, MySQL 8.0 and 8.4 search far
// longer for a join order, even without any foreign keys, and then read every
// foreign key in the database again for each one. The rules must be read last, so
// that they are never older than the foreign keys: one that is gone by then, or
// that the second query leaves out, has empty rules, which count as cascading.
func queryFKRefs(dbClient *vdbClient, dbName string) (map[string][]fkConstraintRef, error) {
	query := fmt.Sprintf(
		"SELECT kcu.TABLE_NAME, kcu.CONSTRAINT_NAME, kcu.COLUMN_NAME, kcu.REFERENCED_TABLE_NAME, kcu.REFERENCED_COLUMN_NAME, "+
			"child_cols.DATA_TYPE, COALESCE(child_cols.CHARACTER_SET_NAME, ''), COALESCE(child_cols.COLLATION_NAME, ''), COALESCE(child_cols.COLUMN_TYPE, ''), "+
			"parent_cols.DATA_TYPE, COALESCE(parent_cols.CHARACTER_SET_NAME, ''), COALESCE(parent_cols.COLLATION_NAME, ''), COALESCE(parent_cols.COLUMN_TYPE, ''), "+
			"coll.ID "+
			"FROM information_schema.KEY_COLUMN_USAGE kcu "+
			"JOIN information_schema.COLUMNS child_cols "+
			"ON child_cols.TABLE_SCHEMA = kcu.TABLE_SCHEMA AND child_cols.TABLE_NAME = kcu.TABLE_NAME AND child_cols.COLUMN_NAME = kcu.COLUMN_NAME "+
			"JOIN information_schema.COLUMNS parent_cols "+
			"ON parent_cols.TABLE_SCHEMA = kcu.TABLE_SCHEMA AND parent_cols.TABLE_NAME = kcu.REFERENCED_TABLE_NAME AND parent_cols.COLUMN_NAME = kcu.REFERENCED_COLUMN_NAME "+
			// The child column's collation ID, to look up whether it pads
			// (fkColumnsHashAlike only uses it when both sides share it).
			"LEFT JOIN information_schema.COLLATIONS coll ON coll.COLLATION_NAME = child_cols.COLLATION_NAME "+
			"WHERE kcu.TABLE_SCHEMA = %s AND kcu.REFERENCED_TABLE_NAME IS NOT NULL "+
			"ORDER BY kcu.TABLE_NAME, kcu.CONSTRAINT_NAME, kcu.ORDINAL_POSITION",
		encodeString(dbName),
	)
	qr, err := dbClient.ExecuteFetch(query, -1)
	if err != nil {
		return nil, vterrors.Wrapf(err, "queryFKRefs")
	}
	if len(qr.Rows) == 0 {
		return nil, nil
	}
	rules, err := queryFKRules(dbClient, dbName)
	if err != nil {
		return nil, err
	}

	// Group by (childTable, constraintName) — each row is one column
	// of a potentially multi-column FK. We group by constraint name
	// rather than parent table because a child table can have multiple
	// FK constraints referencing the same parent table with different
	// column sets.
	type constraintEntry struct {
		key            fkConstraintKey
		parentTable    string
		cols           []string // child column names in ordinal order
		referencedCols []string // parent column names in ordinal order
		// hashIncompatible is set if any column pair fails fkColumnsHashAlike.
		hashIncompatible bool
	}

	// Use a slice to preserve order; there are typically very few FK constraints.
	var constraints []constraintEntry
	idx := map[fkConstraintKey]int{}

	parseDigestMeta := func(offset int, row []sqltypes.Value) fkColumnDigestMeta {
		return fkColumnDigestMeta{
			dataType:   strings.ToLower(row[offset].ToString()),
			charset:    row[offset+1].ToString(),
			collation:  row[offset+2].ToString(),
			columnType: row[offset+3].ToString(),
		}
	}

	for _, row := range qr.Rows {
		childTable := row[0].ToString()
		constraintName := row[1].ToString()
		colName := row[2].ToString()
		parentTable := row[3].ToString()
		referencedColName := row[4].ToString()
		childMeta := parseDigestMeta(5, row)
		parentMeta := parseDigestMeta(9, row)
		// A NULL (non-text) or unparsable ID leaves 0, an unknown collation.
		collationID, _ := row[13].ToUint64()
		hashAlike := fkColumnsHashAlike(childMeta, parentMeta, collations.ID(collationID))

		k := fkConstraintKey{childTable: childTable, constraintName: constraintName}
		if i, ok := idx[k]; ok {
			constraints[i].cols = append(constraints[i].cols, colName)
			constraints[i].referencedCols = append(constraints[i].referencedCols, referencedColName)
			constraints[i].hashIncompatible = constraints[i].hashIncompatible || !hashAlike
		} else {
			idx[k] = len(constraints)
			constraints = append(constraints, constraintEntry{
				key:              k,
				parentTable:      parentTable,
				cols:             []string{colName},
				referencedCols:   []string{referencedColName},
				hashIncompatible: !hashAlike,
			})
		}
	}

	result := make(map[string][]fkConstraintRef, len(constraints))
	for _, c := range constraints {
		result[c.key.childTable] = append(result[c.key.childTable], fkConstraintRef{
			ParentTable:           c.parentTable,
			ChildColumnNames:      c.cols,
			ReferencedColumnNames: c.referencedCols,
			DeleteRule:            rules[c.key].deleteRule,
			UpdateRule:            rules[c.key].updateRule,
			HashIncompatible:      c.hashIncompatible,
		})
	}

	return result, nil
}

// fkConstraintKey identifies a foreign key within a database.
type fkConstraintKey struct {
	childTable     string
	constraintName string
}

// fkRules holds a foreign key's referential rules, in uppercase.
type fkRules struct {
	deleteRule string
	updateRule string
}

// queryFKRules returns the referential rules of all foreign keys in the given
// database (see queryFKRefs).
func queryFKRules(dbClient *vdbClient, dbName string) (map[fkConstraintKey]fkRules, error) {
	query := "SELECT TABLE_NAME, CONSTRAINT_NAME, DELETE_RULE, UPDATE_RULE " +
		"FROM information_schema.REFERENTIAL_CONSTRAINTS " +
		"WHERE CONSTRAINT_SCHEMA = " + encodeString(dbName)
	qr, err := dbClient.ExecuteFetch(query, -1)
	if err != nil {
		return nil, vterrors.Wrapf(err, "queryFKRules")
	}
	rules := make(map[fkConstraintKey]fkRules, len(qr.Rows))
	for _, row := range qr.Rows {
		key := fkConstraintKey{childTable: row[0].ToString(), constraintName: row[1].ToString()}
		rules[key] = fkRules{
			deleteRule: strings.ToUpper(row[2].ToString()),
			updateRule: strings.ToUpper(row[3].ToString()),
		}
	}
	return rules, nil
}

// fkColumnDigestMeta is the information_schema.COLUMNS metadata of one FK
// column that fkColumnsHashAlike needs.
type fkColumnDigestMeta struct {
	dataType   string // lowercase DATA_TYPE
	charset    string // CHARACTER_SET_NAME, empty for non-text columns
	collation  string // COLLATION_NAME, empty for non-text columns
	columnType string // COLUMN_TYPE, with ENUM and SET members in their own case
}

// fkColumnsHashAlike reports whether every pair of values that the FK check
// treats as equal across the child and parent columns gets the same writeset
// digest (see writesetDigestAddFieldValue). collationID is the shared
// collation's ID when both columns are text. MySQL 8.0 and 8.4 accept FKs
// between many pairs of column definitions that differ, and the FK check
// compares the stored values:
//   - Integers hash the streamed type and the decimal digits, which display
//     width and ZEROFILL do not change. MySQL requires the same size and sign.
//   - VARBINARY values compare and hash byte for byte, whatever the length.
//   - Text values hash their collation weights, or their bytes under a _bin
//     collation, so the collation must match.
//     A CHAR and a VARCHAR column also need a PAD SPACE collation: under NO
//     PAD the FK check can match values that differ in trailing spaces (a
//     VARCHAR child 'b   ' matches a CHAR(4) parent 'b'), which the digest
//     keeps.
//   - ENUM and SET compare the member index and hash the member name, so the
//     member lists must match, case included.
//
// Any other pair must have the same column type.
func fkColumnsHashAlike(child, parent fkColumnDigestMeta, collationID collations.ID) bool {
	childText := child.charset != "" || child.collation != ""
	parentText := parent.charset != "" || parent.collation != ""
	if childText != parentText || child.charset != parent.charset || child.collation != parent.collation {
		return false
	}
	if child.dataType != parent.dataType {
		isCharType := func(dataType string) bool { return dataType == "char" || dataType == "varchar" }
		collation := colldata.Lookup(collationID)
		return isCharType(child.dataType) && isCharType(parent.dataType) && collation != nil && collationUsesPadSpace(collation)
	}
	switch child.dataType {
	case "enum", "set":
		return child.columnType == parent.columnType
	case "tinyint", "smallint", "mediumint", "int", "bigint":
		return strings.Contains(child.columnType, "unsigned") == strings.Contains(parent.columnType, "unsigned")
	case "varbinary":
		return true
	}
	return childText || child.columnType == parent.columnType
}

// fkRuleMayModifyChildRows reports whether a referential action rule can make
// InnoDB implicitly modify child rows when a parent row changes. Those
// implicit child modifications never appear in the binlog row-event stream
// (InnoDB performs them below the server layer), so writeset keys built from
// the parent's row events cannot see them. An empty rule means the rule could
// not be read from REFERENTIAL_CONSTRAINTS; fail closed and assume it
// modifies child rows.
func fkRuleMayModifyChildRows(rule string) bool {
	switch rule {
	case "RESTRICT", "NO ACTION":
		return false
	default:
		// CASCADE, SET NULL, SET DEFAULT, or unknown/unreadable.
		return true
	}
}

// queryTriggers returns the names of the triggers on each table in the given
// database, by table name. It reads them as the DBA user, because
// information_schema.TRIGGERS leaves out, without an error, the triggers on
// tables that the user has no TRIGGER privilege for. FetchSuperQuery fails past
// 10,000 rows, so the query returns one row per table, like the query that lists
// the target's tables when the stream starts. MySQL cuts the names off at
// group_concat_max_len, 1,024 bytes by default, but they are only logged. The
// cast keeps MySQL 5.7, whose information_schema compares names without case,
// from grouping tables whose names differ only in case.
func queryTriggers(
	ctx context.Context, mysqld mysqlctl.MysqlDaemon, dbName string,
) (map[string]string, error) {
	query := "SELECT CAST(EVENT_OBJECT_TABLE AS BINARY) AS table_name, " +
		"GROUP_CONCAT(TRIGGER_NAME ORDER BY TRIGGER_NAME SEPARATOR ', ') " +
		"FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA = " + encodeString(dbName) +
		" GROUP BY table_name"
	qr, err := mysqld.FetchSuperQuery(ctx, query)
	if err != nil {
		return nil, vterrors.Wrapf(err, "queryTriggers")
	}
	triggers := make(map[string]string, len(qr.Rows))
	for _, row := range qr.Rows {
		triggers[row[0].ToString()] = row[1].ToString()
	}
	return triggers, nil
}

// loadCrossTableDependencies reads the target's foreign keys and triggers,
// which make a change to one table depend on, or change, the rows of another.
// It leaves the fields it sets alone on an error.
func (vp *vplayer) loadCrossTableDependencies(ctx context.Context) error {
	dbClient := vp.vr.dbClient
	fkRefs, err := queryFKRefs(dbClient, dbClient.DBName())
	if err != nil {
		return err
	}
	triggers, err := queryTriggers(ctx, vp.vr.mysqld, dbClient.DBName())
	if err != nil {
		return err
	}
	vp.fkRefs = fkRefs
	vp.parentFKRefs = buildParentFKRefs(fkRefs)
	vp.cascadeUnsafeTables = buildCascadeUnsafeTables(fkRefs, triggers)
	vp.targetHasTriggers = len(triggers) > 0
	return nil
}

// triggerRefreshInterval is how often the parallel applier reads the target's
// triggers again while it runs. It is a variable so that tests can shorten it.
var triggerRefreshInterval = time.Minute

// triggerRefreshTimeout is when such a read is canceled, because the applier
// schedules nothing meanwhile. If mysqld does not respond at all, ending the
// read's connection can take another 15 seconds (see executeWithContext in
// mysqlctl).
const triggerRefreshTimeout = 5 * time.Second

// refreshTriggers reads the target's triggers again, to notice one that was
// added or dropped outside the stream. Unlike a missing key, a missed trigger
// may cause no error, only different rows. If the read fails, the applier goes
// on with the triggers it knows, as it would between two reads.
func (vp *vplayer) refreshTriggers(ctx context.Context) {
	queryCtx, cancel := context.WithTimeout(ctx, triggerRefreshTimeout)
	defer cancel()
	triggers, err := queryTriggers(queryCtx, vp.vr.mysqld, vp.vr.dbClient.DBName())
	if err != nil {
		if ctx.Err() == nil {
			log.Warn("Parallel apply: failed to read the target's triggers again",
				vp.vr.logAttrs(slog.Any("error", err))...)
		}
		return
	}
	vp.serialMu.Lock()
	defer vp.serialMu.Unlock()
	vp.cascadeUnsafeTables = buildCascadeUnsafeTables(vp.fkRefs, triggers)
	vp.targetHasTriggers = len(triggers) > 0
}

// buildCascadeUnsafeTables returns the tables whose changes can implicitly
// modify rows the table's own row events never mention, with the reason for
// each.
//
// A parent table of a cascading constraint (child → parent with CASCADE /
// SET NULL / SET DEFAULT rules) is unsafe: a change to it cascades into child
// rows below the server layer — never row-logged — so the writeset built from
// the parent's row events cannot see what those implicit child changes touch.
// The scheduler must force such transactions through the global path.
//
// That holds even for a single-edge cascade. The child/parent FK writeset
// keys only serialize child transactions under the SAME parent value; the
// cascade's implicit deletes (or FK-column rewrites, for SET NULL) also free
// the affected child rows' PK and unique-secondary values, which a later
// child transaction under a DIFFERENT parent can claim with no shared
// writeset key — reordered, that is a duplicate-key failure. And when the
// child is itself a parent, the implicit changes additionally lock or modify
// the child's own children, transitively. SET NULL and ON UPDATE CASCADE
// only rewrite the child's FK columns, but we treat them like ON DELETE
// CASCADE rather than proving the rewritten columns cannot participate in a
// unique key or a grandchild reference — the precision would cost
// column-level analysis for schemas that are rare in practice.
//
// Both tables of a HashIncompatible constraint are unsafe as well: their FK
// writeset keys cannot be trusted to conflict, so only serializing their
// transactions keeps them in order.
//
// A table with a trigger is unsafe too: the applier's statements fire the
// trigger, which can read and write any row of any table. Running the
// transaction alone also orders it against transactions on the tables that the
// trigger uses, whether or not those tables are unsafe themselves.
func buildCascadeUnsafeTables(
	fkRefs map[string][]fkConstraintRef, triggers map[string]string,
) map[string]string {
	unsafeTables := make(map[string]string, len(triggers))
	for childTable, refs := range fkRefs {
		for _, ref := range refs {
			if !ref.HashIncompatible && !fkRuleMayModifyChildRows(ref.DeleteRule) && !fkRuleMayModifyChildRows(ref.UpdateRule) {
				continue
			}
			unsafeTables[ref.ParentTable] = writesetReasonCascadeUnsafe
			if ref.HashIncompatible {
				unsafeTables[childTable] = writesetReasonCascadeUnsafe
			}
		}
	}
	for table, names := range triggers {
		reason := writesetReasonTriggers + names
		if fkReason, ok := unsafeTables[table]; ok {
			reason = fkReason + "; " + reason
		}
		unsafeTables[table] = reason
	}
	return unsafeTables
}

// resolveCascadeUnsafeTables canonicalizes the cascade-unsafe table names
// (as read from information_schema) into the target-table casing used by the
// given table plans, so membership checks line up with plan TargetName values.
func resolveCascadeUnsafeTables(unsafeTables map[string]string, tablePlans map[string]*TablePlan) map[string]string {
	if len(unsafeTables) == 0 {
		return nil
	}
	canonical := buildCanonicalTargetTableNames(tablePlans)
	resolved := make(map[string]string, len(unsafeTables))
	for name, reason := range unsafeTables {
		resolved[canonicalTargetTableName(name, canonical)] = reason
	}
	return resolved
}

// txnTouchesCascadeUnsafeTables reports whether any ROW event in the txn
// targets a table whose changes can modify rows that its row events never
// mention (see buildCascadeUnsafeTables). Those transactions must serialize
// through the global path: their writeset cannot include keys for the rows
// that a cascade or a trigger touches, so conflict detection would otherwise
// let a competing transaction run in parallel, and apply out of order or
// deadlock against the cascade under ordered commit.
func txnTouchesCascadeUnsafeTables(events []*binlogdatapb.VEvent, tablePlans map[string]*TablePlan, unsafeTables map[string]string) bool {
	if len(unsafeTables) == 0 {
		return false
	}
	for _, event := range events {
		if event.Type != binlogdatapb.VEventType_ROW || event.RowEvent == nil {
			continue
		}
		name := event.RowEvent.TableName
		if plan := tablePlans[name]; plan != nil && plan.TargetName != "" {
			name = plan.TargetName
		}
		if _, ok := unsafeTables[name]; ok {
			return true
		}
	}
	return false
}
