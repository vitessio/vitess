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

package vreplication

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"

	"vitess.io/vitess/go/bytes2"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/charset"
	"vitess.io/vitess/go/mysql/collations/colldata"
	vjson "vitess.io/vitess/go/mysql/json"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqlescape"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	vttablet "vitess.io/vitess/go/vt/vttablet/common"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// ReplicatorPlan is the execution plan for the replicator. It contains
// plans for all the tables it's replicating. Every phase of vreplication
// builds its own instance of the ReplicatorPlan. This is because the plan
// depends on copyState, which changes on every iteration.
// The table plans within ReplicatorPlan will not be fully populated because
// all the information is not available initially.
// For simplicity, the ReplicatorPlan is immutable.
// Once we get the field info for a table from the stream response,
// we'll have all the necessary info to build the final plan.
// At that time, buildExecutionPlan is invoked, which will make a copy
// of the TablePlan from ReplicatorPlan, and fill the rest
// of the members, leaving the original plan unchanged.
// The constructor is buildReplicatorPlan in table_plan_builder.go
type ReplicatorPlan struct {
	VStreamFilter  *binlogdatapb.Filter
	TargetTables   map[string]*TablePlan
	TablePlans     map[string]*TablePlan
	ColInfoMap     map[string][]*ColumnInfo
	stats          *binlogplayer.Stats
	Source         *binlogdatapb.BinlogSource
	collationEnv   *collations.Environment
	workflowConfig *vttablet.VReplicationConfig
}

// buildExecution plan uses the field info as input and the partially built
// TablePlan for that table to build a full plan.
func (rp *ReplicatorPlan) buildExecutionPlan(fieldEvent *binlogdatapb.FieldEvent) (*TablePlan, error) {
	prelim := rp.TablePlans[fieldEvent.TableName]
	if prelim == nil {
		// Unreachable code.
		return nil, fmt.Errorf("plan not found for %s", fieldEvent.TableName)
	}
	// If Insert is initialized, then it means that we knew the column
	// names and have already built most of the plan.
	if prelim.Insert != nil {
		tplanv := *prelim
		// We know that we sent only column names, but they may be backticked.
		// If so, we have to strip them out to allow them to match the expected
		// bind var names.
		tplanv.Fields = make([]*querypb.Field, 0, len(fieldEvent.Fields))
		for _, fld := range fieldEvent.Fields {
			trimmed := fld.CloneVT()
			trimmed.Name = strings.Trim(trimmed.Name, "`")
			tplanv.Fields = append(tplanv.Fields, trimmed)
		}
		tplanv.compareTargetColumns(rp.ColInfoMap[prelim.TargetName], rp.collationEnv)
		return &tplanv, nil
	}
	// select * construct was used. We need to use the field names.
	tplan, err := rp.buildFromFields(prelim.TargetName, prelim.Lastpk, fieldEvent.Fields)
	if err != nil {
		return nil, vterrors.Wrapf(err, "failed to build replication plan for %s table", fieldEvent.TableName)
	}
	tplan.Fields = fieldEvent.Fields
	tplan.compareTargetColumns(rp.ColInfoMap[prelim.TargetName], rp.collationEnv)
	return tplan, nil
}

// compareTargetColumns compares the plan's streamed fields with the target
// table's columns, to find what the parallel applier's writeset hasher can't
// reason about: columns whose collation or type differs, and a mapping of the
// columns that it doesn't support.
func (tp *TablePlan) compareTargetColumns(
	columns []*ColumnInfo, collationEnv *collations.Environment,
) {
	tp.WritesetCollationMismatchColumns = writesetCollationMismatchColumns(
		tp.Fields, columns, collationEnv)
	tp.WritesetTypeMismatchColumns = writesetTypeMismatchColumns(tp.Fields, columns)
	tp.UnsupportedWritesetMappingReason = unsupportedWritesetMappingReason(tp, tp.Fields)
	tp.HasUnsupportedWritesetMapping = tp.UnsupportedWritesetMappingReason != ""
}

// copyWritesetAnalysis copies what vreplicator.analyzeWriteset filled in for
// another plan of the same table, whose streamed fields are the same.
func (tp *TablePlan) copyWritesetAnalysis(from *TablePlan) {
	tp.WritesetCollationMismatchColumns = from.WritesetCollationMismatchColumns
	tp.WritesetTypeMismatchColumns = from.WritesetTypeMismatchColumns
	tp.UnsupportedWritesetMappingReason = from.UnsupportedWritesetMappingReason
	tp.HasUnsupportedWritesetMapping = from.HasUnsupportedWritesetMapping
	tp.UniqueKeyColumns = from.UniqueKeyColumns
	tp.HasExtraUniqueSecondary = from.HasExtraUniqueSecondary
	tp.ExtraUniqueSecondaryReason = from.ExtraUniqueSecondaryReason
}

// The reasons that unsupportedWritesetMappingReason returns.
const (
	writesetReasonColumnMapping = "a column is not copied as is " +
		"(expression, aggregate, rename or projection)"
	writesetReasonGeneratedColumn   = "a target column is generated"
	writesetReasonIdentityCollation = "the replication identity's collation " +
		"differs between source and target"
	writesetReasonIdentityType = "the replication identity's column type " +
		"differs between source and target"
)

// unsupportedWritesetMappingReason says why the plan's source→target
// column mapping is something the parallel applier's writeset hasher
// cannot reason about safely, or returns "" when it can. Plans that
// rewrite, project, or reorder columns produce hash inputs that do not
// correspond 1:1 with the row image bytes, so the scheduler falls back to
// serialization rather than compute a misleading writeset that could miss
// conflicts.
func unsupportedWritesetMappingReason(plan *TablePlan, streamedFields []*querypb.Field) string {
	if plan == nil || len(streamedFields) == 0 || len(plan.PKIndices) == 0 {
		return ""
	}
	if len(streamedFields) != len(plan.PKIndices) {
		return writesetReasonColumnMapping
	}
	for i, field := range streamedFields {
		if field == nil || i >= len(plan.TablePlanBuilder.colExprs) {
			return writesetReasonColumnMapping
		}
		cexpr := plan.TablePlanBuilder.colExprs[i]
		// An aggregate's expr is its argument column (a for sum(a)), but
		// the streamed value only adds to the target's stored total.
		if cexpr == nil || cexpr.operation != opExpr || !cexpr.colName.Equal(sqlparser.NewIdentifierCI(field.Name)) {
			return writesetReasonColumnMapping
		}
		if cexpr.isGenerated {
			// The target recomputes generated columns and the DML builders
			// skip them, so the streamed slot's values are not what the
			// target enforces: hashing them for a generated unique or FK
			// member would produce misleading writeset keys.
			return writesetReasonGeneratedColumn
		}
		sourceCol, ok := cexpr.expr.(*sqlparser.ColName)
		if !ok || !sourceCol.Name.Equal(sqlparser.NewIdentifierCI(field.Name)) || !sourceCol.Qualifier.IsEmpty() {
			return writesetReasonColumnMapping
		}
	}
	for i, isPK := range plan.PKIndices {
		if !isPK {
			continue
		}
		// The identity hash must agree with the target's PK equality: a
		// collation- or type-mismatched identity column could hash
		// target-equal values apart, so the table serializes.
		name := strings.ToLower(strings.Trim(streamedFields[i].Name, "`"))
		if _, ok := plan.WritesetCollationMismatchColumns[name]; ok {
			return writesetReasonIdentityCollation
		}
		if _, ok := plan.WritesetTypeMismatchColumns[name]; ok {
			return writesetReasonIdentityType
		}
	}
	return ""
}

// writesetCollationMismatchColumns returns the lowered names of streamed
// columns whose hashing collation diverges from the collation the target
// enforces. The writeset hasher digests text values under the STREAMED
// field's collation (see writesetDigestAddFieldValue), while the identity,
// unique-key, and FK constraints it protects are enforced under the TARGET
// column's collation. When those differ (e.g. a _bin source feeding a _ci
// target), values the target considers equal can hash apart, so
// target-conflicting transactions could receive disjoint writesets and
// execute out of order. Columns recorded here force serialization wherever
// they participate in a writeset key: identity columns in
// unsupportedWritesetMappingReason, unique keys in writesetUniqueKeysFromSpec,
// and FK-joined columns in validateFKStreamedFieldCompatibility.
func writesetCollationMismatchColumns(streamedFields []*querypb.Field, colInfos []*ColumnInfo, collationEnv *collations.Environment) map[string]struct{} {
	if len(streamedFields) == 0 || len(colInfos) == 0 || collationEnv == nil {
		return nil
	}
	targetByName := make(map[string]*ColumnInfo, len(colInfos))
	for _, colInfo := range colInfos {
		if colInfo != nil {
			targetByName[strings.ToLower(colInfo.Name)] = colInfo
		}
	}
	var mismatched map[string]struct{}
	for _, field := range streamedFields {
		if field == nil {
			continue
		}
		name := strings.ToLower(strings.Trim(field.Name, "`"))
		colInfo, ok := targetByName[name]
		if !ok {
			// Not a target column: it can never participate in a
			// target-enforced constraint.
			continue
		}
		// Mirror writesetDigestAddFieldValue: text fields with a charset are
		// digested under that (streamed) collation, everything else by its
		// bytes. readColumnInfo leaves the collation empty for target columns
		// that MySQL compares by their bytes, those with a _bin collation
		// included. Two different _bin collations match here, as the digest
		// drops trailing spaces for all of them.
		var mismatch bool
		if sqltypes.IsText(field.Type) && field.Charset != 0 {
			// An unknown or empty target collation resolves to Unknown and
			// conservatively mismatches.
			mismatch = collationEnv.LookupByName(colInfo.Collation) != collations.ID(field.Charset)
		} else {
			mismatch = colInfo.Collation != ""
		}
		if mismatch {
			if mismatched == nil {
				mismatched = make(map[string]struct{})
			}
			mismatched[name] = struct{}{}
		}
	}
	return mismatched
}

// writesetTypeMismatchColumns returns the lowered names of streamed columns
// whose column type differs from the type the target enforces. The writeset
// hasher digests the STREAMED value bytes, while the identity, unique-key,
// and FK constraints it protects are enforced over the TARGET's stored --
// normalized -- values: when the types differ (e.g. a DECIMAL(10,3) source
// feeding a DECIMAL(10,2) target), streamed-distinct values can normalize to
// the same target value and hash apart, so target-conflicting transactions
// could receive disjoint writesets and execute out of order. Columns
// recorded here force serialization wherever they participate in a writeset
// key, at the same sites as WritesetCollationMismatchColumns. A column with
// no type recorded on either side cannot be judged and is left alone.
// Integer and YEAR display widths are ignored: MySQL 5.7 reports bigint(20)
// and year(4) where 8.0 reports bigint and year, for the same values.
func writesetTypeMismatchColumns(streamedFields []*querypb.Field, colInfos []*ColumnInfo) map[string]struct{} {
	if len(streamedFields) == 0 || len(colInfos) == 0 {
		return nil
	}
	targetByName := make(map[string]*ColumnInfo, len(colInfos))
	for _, colInfo := range colInfos {
		if colInfo != nil {
			targetByName[strings.ToLower(colInfo.Name)] = colInfo
		}
	}
	var mismatched map[string]struct{}
	for _, field := range streamedFields {
		if field == nil || field.ColumnType == "" {
			continue
		}
		name := strings.ToLower(strings.Trim(field.Name, "`"))
		colInfo, ok := targetByName[name]
		if !ok || colInfo.ColumnType == "" {
			continue
		}
		if withoutDisplayWidth(field.ColumnType) != withoutDisplayWidth(colInfo.ColumnType) {
			if mismatched == nil {
				mismatched = make(map[string]struct{})
			}
			mismatched[name] = struct{}{}
		}
	}
	return mismatched
}

// displayWidth matches the display width of an integer or YEAR column type,
// such as the (20) of bigint(20) unsigned.
var displayWidth = regexp.MustCompile(`^(tinyint|smallint|mediumint|int|bigint|year)\(\d+\)`)

// withoutDisplayWidth returns the lowered column type without an integer or
// YEAR display width, which changes how a client displays the value but not
// the values the column stores. Attributes such as unsigned and zerofill are
// kept, so a difference in them still counts.
func withoutDisplayWidth(columnType string) string {
	return displayWidth.ReplaceAllString(strings.ToLower(columnType), "$1")
}

// buildFromFields builds a full TablePlan, but uses the field info as the
// full column list. This happens when the query used was a 'select *', which
// requires us to wait for the field info sent by the source.
func (rp *ReplicatorPlan) buildFromFields(tableName string, lastpk *sqltypes.Result, fields []*querypb.Field) (*TablePlan, error) {
	tpb := &tablePlanBuilder{
		name:           sqlparser.NewIdentifierCS(tableName),
		lastpk:         lastpk,
		colInfos:       rp.ColInfoMap[tableName],
		stats:          rp.stats,
		source:         rp.Source,
		collationEnv:   rp.collationEnv,
		workflowConfig: rp.workflowConfig,
	}
	for _, field := range fields {
		colName := sqlparser.NewIdentifierCI(field.Name)
		generated := false
		// We have to loop over the columns in the plan as the columns between the
		// source and target are not always 1 to 1.
		for _, colInfo := range tpb.colInfos {
			if !strings.EqualFold(colInfo.Name, field.Name) {
				continue
			}
			if colInfo.IsGenerated {
				generated = true
			}
			break
		}
		cexpr := &colExpr{
			colName: colName,
			colType: field.Type,
			expr: &sqlparser.ColName{
				Name: colName,
			},
			references: map[string]bool{
				field.Name: true,
			},
			isGenerated: generated,
		}
		tpb.colExprs = append(tpb.colExprs, cexpr)
	}
	// The following actions are a subset of buildTablePlan.
	if err := tpb.analyzePK(rp.ColInfoMap[tableName]); err != nil {
		return nil, err
	}
	return tpb.generate(), nil
}

// MarshalJSON performs a custom JSON Marshalling.
func (rp *ReplicatorPlan) MarshalJSON() ([]byte, error) {
	var targets []string
	if len(rp.TargetTables) > 0 {
		targets = make([]string, 0, len(rp.TargetTables))
	}
	for k := range rp.TargetTables {
		targets = append(targets, k)
	}
	sort.Strings(targets)
	v := struct {
		VStreamFilter *binlogdatapb.Filter
		TargetTables  []string
		TablePlans    map[string]*TablePlan
	}{
		VStreamFilter: rp.VStreamFilter,
		TargetTables:  targets,
		TablePlans:    rp.TablePlans,
	}
	return json.Marshal(&v)
}

// TablePlan is the execution plan for a table within a replicator.
// If the column names are not known at the time of plan building (like
// select *), then only TargetName, SendRule and Lastpk are initialized.
// When the stream returns the field info, those are used as column
// names to build the final plan.
// Lastpk comes from copyState. If it's set, then the generated plans
// are significantly different because any events that fall beyond
// Lastpk must be excluded.
// If column names were known upfront, then all fields of TablePlan
// are built except for Fields. This member is populated only after
// the field info is received from the stream.
// The ParsedQuery objects assume that a map of before and after values
// will be built based on the streaming rows. Before image values will
// be prefixed with a "b_", and after image values will be prefixed
// with a "a_". The TablePlan structure is used during all the phases
// of vreplication: catchup, copy, fastforward, or regular replication.
type TablePlan struct {
	// TargetName, SendRule will always be initialized.
	TargetName string
	SendRule   *binlogdatapb.Rule
	// Lastpk will be initialized if it was specified, and
	// will be used for building the final plan after field info
	// is received.
	Lastpk *sqltypes.Result
	// BulkInsertFront, BulkInsertValues and BulkInsertOnDup are used
	// by vcopier. These three parts are combined to build bulk insert
	// statements. This is functionally equivalent to generating
	// multiple statements using the "Insert" construct, but much more
	// efficient for the copy phase.
	BulkInsertFront  *sqlparser.ParsedQuery
	BulkInsertValues *sqlparser.ParsedQuery
	BulkInsertOnDup  *sqlparser.ParsedQuery
	// Insert, Update and Delete are used by vplayer.
	// If the plan is an insertIgnore type, then Insert
	// and Update contain 'insert ignore' statements and
	// Delete is nil.
	Insert           *sqlparser.ParsedQuery
	Update           *sqlparser.ParsedQuery
	Delete           *sqlparser.ParsedQuery
	MultiDelete      *sqlparser.ParsedQuery
	Fields           []*querypb.Field
	ConvertIntToEnum map[string]bool
	// PKReferences is used to check if an event changed
	// a primary key column (row move).
	PKReferences []string
	// IdentityColumns stores the chosen replication identity columns in key order.
	IdentityColumns []string
	// PKIndices is an array, length = #columns, true if column is part of the PK
	PKIndices []bool
	// HasExtraUniqueSecondary means the table has uniqueness the writeset
	// hasher cannot reason about (prefix/expression unique indexes, PK/identity
	// mismatch), or neither a PK nor a PK equivalent, or that the target can
	// generate AUTO_INCREMENT values for it, or that its definition can't be
	// parsed; transactions touching it force-serialize.
	HasExtraUniqueSecondary bool
	// ExtraUniqueSecondaryReason says why HasExtraUniqueSecondary is set, for
	// the log (see writesetUniqueKeysFromDefinition).
	ExtraUniqueSecondaryReason string
	// UniqueKeyColumns holds, per hashable unique secondary index, the ordered
	// column names whose values get extra writeset keys (MySQL-WRITESET-style)
	// so cross-row unique-value conflicts serialize against each other.
	UniqueKeyColumns [][]string
	// targetSchemaVersion is the vplayer's targetSchemaVersion when a FIELD event
	// read the target's schema for the plan (see vreplicator.analyzeWriteset).
	targetSchemaVersion int64
	// HasUnsupportedWritesetMapping means the streamed FIELD layout cannot be
	// mapped positionally back to target PK/FK columns for safe writeset hashing.
	HasUnsupportedWritesetMapping bool
	// UnsupportedWritesetMappingReason says why HasUnsupportedWritesetMapping
	// is set, for the log (see unsupportedWritesetMappingReason).
	UnsupportedWritesetMappingReason string
	// WritesetCollationMismatchColumns holds the lowered names of streamed
	// columns whose hashing collation diverges from the collation the target
	// enforces (see writesetCollationMismatchColumns). Any writeset key that
	// would touch one of them must force serialization instead.
	WritesetCollationMismatchColumns map[string]struct{}
	// WritesetTypeMismatchColumns holds the lowered names of streamed columns
	// whose column type diverges from the type the target enforces (see
	// writesetTypeMismatchColumns). Any writeset key that would touch one of
	// them must force serialization instead.
	WritesetTypeMismatchColumns map[string]struct{}
	Stats                       *binlogplayer.Stats
	FieldsToSkip                map[string]bool
	ConvertCharset              map[string](*binlogdatapb.CharsetConversion)
	HasExtraSourcePkColumns     bool

	TablePlanBuilder *tablePlanBuilder
	// PartialInserts is a dynamically generated cache of insert ParsedQueries, which update only some columns.
	// This is when we use a binlog_row_image which is not "full". The key is a serialized bitmap of data columns
	// which are sent as part of the RowEvent.
	// partialMu protects PartialInserts, PartialUpdates and PartialBitmaps from concurrent
	// access when multiple parallel-apply workers process partial-row-image
	// events for the same table simultaneously. Pointer to avoid copying
	// the lock when TablePlan values are cloned in buildExecutionPlan.
	partialMu      *sync.Mutex
	PartialInserts map[string]*sqlparser.ParsedQuery
	// PartialUpdates are same as PartialInserts, but for update statements
	PartialUpdates map[string]*sqlparser.ParsedQuery
	// PartialBitmaps caches the projection of each distinct AfterDataColumns
	// bitmap received from the source onto the target column expressions. The
	// key is Count plus the serialized Cols bytes.
	PartialBitmaps map[string]*mappedDataColumns

	CollationEnv   *collations.Environment
	WorkflowConfig *vttablet.VReplicationConfig
}

// MarshalJSON performs a custom JSON Marshalling.
func (tp *TablePlan) MarshalJSON() ([]byte, error) {
	v := struct {
		TargetName   string
		SendRule     string
		InsertFront  *sqlparser.ParsedQuery `json:",omitempty"`
		InsertValues *sqlparser.ParsedQuery `json:",omitempty"`
		InsertOnDup  *sqlparser.ParsedQuery `json:",omitempty"`
		Insert       *sqlparser.ParsedQuery `json:",omitempty"`
		Update       *sqlparser.ParsedQuery `json:",omitempty"`
		Delete       *sqlparser.ParsedQuery `json:",omitempty"`
		PKReferences []string               `json:",omitempty"`
	}{
		TargetName:   tp.TargetName,
		SendRule:     tp.SendRule.Match,
		InsertFront:  tp.BulkInsertFront,
		InsertValues: tp.BulkInsertValues,
		InsertOnDup:  tp.BulkInsertOnDup,
		Insert:       tp.Insert,
		Update:       tp.Update,
		Delete:       tp.Delete,
		PKReferences: tp.PKReferences,
	}
	return json.Marshal(&v)
}

func (tp *TablePlan) checkJSONFieldSizes(limit int64, addJSONFieldSizes func(add func(field *querypb.Field, size int64))) error {
	if limit <= 0 {
		return nil
	}

	var total int64
	var largestName string
	var largestSize int64
	addJSONFieldSizes(func(field *querypb.Field, size int64) {
		if field == nil || size < 0 {
			return
		}
		total += size
		if size > largestSize {
			largestSize = size
			largestName = field.Name
		}
	})

	if total > limit {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"vreplication: row JSON payload %d bytes exceeds vreplication-max-row-json-bytes=%d (table=%s, largest_json_column=%s @ %d bytes)",
			total, limit, tp.TargetName, largestName, largestSize)
	}
	return nil
}

// checkJSONRowSize sums the byte lengths of all JSON-typed columns in row and
// returns an error if the sum exceeds limit. When limit <= 0 the check is a
// no-op. It reads column sizes directly from row.Lengths so it can run in
// hot loops without materializing []sqltypes.Value. Indices beyond
// len(row.Lengths) are silently skipped. NULL columns (Lengths[i] < 0) are
// treated as zero-size.
func (tp *TablePlan) checkJSONRowSize(row *querypb.Row, limit int64) error {
	if row == nil {
		return nil
	}

	return tp.checkJSONFieldSizes(limit, func(add func(field *querypb.Field, size int64)) {
		for i, field := range tp.Fields {
			if i >= len(row.Lengths) {
				break
			}
			if field.Type != querypb.Type_JSON {
				continue
			}
			add(field, row.Lengths[i])
		}
	})
}

func jsonRowChangeSize(afterRow, beforeRow *querypb.Row, partialJSONColumns *binlogdatapb.RowChange_Bitmap, fieldIndex, jsonIndex int) int64 {
	if fieldIndex >= len(afterRow.Lengths) {
		return 0
	}
	afterLen := afterRow.Lengths[fieldIndex]
	if afterLen < 0 {
		return 0
	}
	if partialJSONColumns == nil || beforeRow == nil || !isBitSet(partialJSONColumns.Cols, jsonIndex) {
		return afterLen
	}
	if afterLen == 0 {
		if fieldIndex >= len(beforeRow.Lengths) || beforeRow.Lengths[fieldIndex] < 0 {
			return 0
		}
		return beforeRow.Lengths[fieldIndex]
	}
	beforeLen := int64(0)
	if fieldIndex < len(beforeRow.Lengths) && beforeRow.Lengths[fieldIndex] > 0 {
		beforeLen = beforeRow.Lengths[fieldIndex]
	}
	return beforeLen + afterLen
}

func (tp *TablePlan) checkInsertJSONRowSize(afterRow, beforeRow *querypb.Row, partialJSONColumns *binlogdatapb.RowChange_Bitmap, limit int64) error {
	if afterRow == nil {
		return nil
	}

	return tp.checkJSONFieldSizes(limit, func(add func(field *querypb.Field, size int64)) {
		if tp.BulkInsertValues != nil && len(tp.BulkInsertValues.BindLocations()) > 0 {
			fieldsIndex := 0
			jsonIndex := 0
			for range tp.BulkInsertValues.BindLocations() {
				for fieldsIndex < len(tp.Fields) {
					field := tp.Fields[fieldsIndex]
					fieldIndex := fieldsIndex
					fieldJSONIndex := jsonIndex
					fieldsIndex++
					if field.Type == querypb.Type_JSON {
						jsonIndex++
					}
					if tp.FieldsToSkip[strings.ToLower(field.Name)] {
						continue
					}
					if field.Type == querypb.Type_JSON {
						add(field, jsonRowChangeSize(afterRow, beforeRow, partialJSONColumns, fieldIndex, fieldJSONIndex))
					}
					break
				}
			}
			return
		}

		jsonIndex := 0
		for i, field := range tp.Fields {
			if i >= len(afterRow.Lengths) {
				break
			}
			fieldJSONIndex := jsonIndex
			if field.Type == querypb.Type_JSON {
				jsonIndex++
			}
			if tp.FieldsToSkip[strings.ToLower(field.Name)] {
				continue
			}
			if field.Type == querypb.Type_JSON {
				add(field, jsonRowChangeSize(afterRow, beforeRow, partialJSONColumns, i, fieldJSONIndex))
			}
		}
	})
}

func (tp *TablePlan) checkUpdateJSONRowSize(afterRow, beforeRow *querypb.Row, dataColumns, partialJSONColumns *binlogdatapb.RowChange_Bitmap, limit int64) error {
	if afterRow == nil {
		return nil
	}

	return tp.checkJSONFieldSizes(limit, func(add func(field *querypb.Field, size int64)) {
		jsonIndex := 0
		for i, field := range tp.Fields {
			if i >= len(afterRow.Lengths) {
				break
			}
			if field.Type != querypb.Type_JSON {
				continue
			}
			fieldJSONIndex := jsonIndex
			jsonIndex++
			if tp.FieldsToSkip[strings.ToLower(field.Name)] {
				continue
			}
			if dataColumns != nil && dataColumns.Count > 0 && !isBitSet(dataColumns.Cols, i) {
				continue
			}
			add(field, jsonRowChangeSize(afterRow, beforeRow, partialJSONColumns, i, fieldJSONIndex))
		}
	})
}

func (tp *TablePlan) maxRowJSONBytes() int64 {
	if tp.WorkflowConfig == nil {
		return 0
	}
	return tp.WorkflowConfig.MaxRowJSONBytes
}

func (tp *TablePlan) applyBulkInsert(sqlbuffer *bytes2.Buffer, rows []*querypb.Row, executor func(string) (*sqltypes.Result, error), maxQuerySize int64) (*sqltypes.Result, error) {
	insertPrefix := tp.BulkInsertFront.Query + " values "
	insertSuffixLen := 0
	if tp.BulkInsertOnDup != nil {
		insertSuffixLen = len(tp.BulkInsertOnDup.Query)
	}

	flush := func(final bool) (*sqltypes.Result, error) {
		if tp.BulkInsertOnDup != nil {
			sqlbuffer.WriteString(tp.BulkInsertOnDup.Query)
		}
		if final {
			// Last flush: safe to use StringUnsafe since we won't reuse the buffer.
			return executor(sqlbuffer.StringUnsafe())
		}
		// Mid-batch flush: must copy because we'll reuse the buffer for the next batch.
		return executor(sqlbuffer.String())
	}

	sqlbuffer.Reset()
	sqlbuffer.WriteString(insertPrefix)

	var lastResult *sqltypes.Result
	limit := tp.maxRowJSONBytes()
	rowCount := 0
	for _, row := range rows {
		if limit > 0 {
			if err := tp.checkInsertJSONRowSize(row, nil, nil, limit); err != nil {
				return nil, err
			}
		}
		beforeLen := sqlbuffer.Len()
		if rowCount > 0 {
			sqlbuffer.WriteString(", ")
		}
		if err := tp.appendFromRow(sqlbuffer, row); err != nil {
			return nil, err
		}
		rowCount++

		// If the buffer exceeds maxQuerySize and we have more than one
		// row, flush everything before this row and start a new statement.
		if maxQuerySize > 0 && int64(sqlbuffer.Len()+insertSuffixLen) > maxQuerySize && rowCount > 1 {
			// Roll back to before this row was appended.
			sqlbuffer.Truncate(beforeLen)
			result, err := flush(false)
			if err != nil {
				return nil, err
			}
			if lastResult == nil {
				lastResult = result
			} else {
				lastResult.RowsAffected += result.RowsAffected
			}

			// Start a new INSERT with this row.
			sqlbuffer.Reset()
			sqlbuffer.WriteString(insertPrefix)
			if err := tp.appendFromRow(sqlbuffer, row); err != nil {
				return nil, err
			}
			rowCount = 1
		}
	}

	result, err := flush(true)
	if err != nil {
		return nil, err
	}
	if lastResult != nil {
		lastResult.RowsAffected += result.RowsAffected
		return lastResult, nil
	}
	return result, nil
}

// During the copy phase we run catchup and fastforward, which stream binlogs. While streaming we should only process
// rows whose PK has already been copied. Ideally we should compare the PKs before applying the change and never send
// such rows to the target mysql server. However reliably comparing primary keys in a manner compatible to MySQL will require a lot of
// coding: consider composite PKs, character sets, collations ... So we send these rows to the mysql server which then does the comparison
// in sql, through where clauses like "pk_val <= last_seen_pk".
//
// But this does generate a lot of unnecessary load of, effectively, no-ops since the where
// clauses are always false. This can create a significant cpu load on the target for high qps servers resulting in a
// much lower copy bandwidth (or provisioning more powerful servers).
// isOutsidePKRange currently checks for rows with single primary keys which are currently comparable in Vitess:
// (see NullsafeCompare() for types supported). It returns true if pk is not to be applied
//
// At this time we have decided to only perform this for Insert statements. Insert statements form a significant majority of
// the generated noop load during catchup and are easier to test for. Update and Delete statements are very difficult to
// unit test reliably and without flakiness with our current test framework. So as a pragmatic decision we support Insert
// now and punt on the others.
func (tp *TablePlan) isOutsidePKRange(bindvars map[string]*querypb.BindVariable, before, after bool, stmtType string) bool {
	// added empty comments below, otherwise gofmt removes the spaces between the bitwise & and obfuscates this check!
	if tp.WorkflowConfig.ExperimentalFlags /**/ & /**/ vttablet.VReplicationExperimentalFlagOptimizeInserts == 0 {
		return false
	}
	// Ensure there is one and only one value in lastpk and pkrefs.
	if tp.Lastpk != nil && len(tp.Lastpk.Fields) == 1 && len(tp.Lastpk.Rows) == 1 && len(tp.Lastpk.Rows[0]) == 1 && len(tp.PKReferences) == 1 {
		// check again that this is an insert
		var bindvar *querypb.BindVariable
		switch {
		case !before && after:
			bindvar = bindvars["a_"+tp.PKReferences[0]]
		}
		if bindvar == nil { // should never happen
			return false
		}

		rowVal, _ := sqltypes.BindVariableToValue(bindvar)
		// TODO(king-11) make collation aware
		result, err := evalengine.NullsafeCompare(rowVal, tp.Lastpk.Rows[0][0], tp.CollationEnv, collations.Unknown, nil)
		// If rowVal is > last pk, transaction will be a noop, so don't apply this statement
		if err == nil && result > 0 {
			tp.Stats.NoopQueryCount.Add(stmtType, 1)
			return true
		}
	}
	return false
}

// convertStringCharset does a charset conversion given raw data and an applicable conversion rule.
// In case of a conversion error, it returns an equivalent of MySQL error 1366, which is what you'd
// get in a failed `CONVERT()` function, e.g.:
//
//	> create table tascii(v varchar(100) charset ascii);
//	> insert into tascii values ('€');
//	ERROR 1366 (HY000): Incorrect string value: '\xE2\x82\xAC' for column 'v' at row 1
func (tp *TablePlan) convertStringCharset(raw []byte, conversion *binlogdatapb.CharsetConversion, fieldName string) ([]byte, error) {
	fromCollation := tp.CollationEnv.DefaultCollationForCharset(conversion.FromCharset)
	if fromCollation == collations.Unknown {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "character set %s not supported for column %s", conversion.FromCharset, fieldName)
	}
	toCollation := tp.CollationEnv.DefaultCollationForCharset(conversion.ToCharset)
	if toCollation == collations.Unknown {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "character set %s not supported for column %s", conversion.ToCharset, fieldName)
	}

	out, err := charset.Convert(nil, colldata.Lookup(toCollation).Charset(), raw, colldata.Lookup(fromCollation).Charset())
	if err != nil {
		return nil, sqlerror.NewSQLErrorf(sqlerror.ERTruncatedWrongValueForField, sqlerror.SSUnknownSQLState, "Incorrect string value: %s", err.Error())
	}
	return out, nil
}

// bindFieldVal returns a bind variable based on given field and value.
// Most values will just bind directly. But some values may need manipulation:
// - text values with charset conversion
// - enum values converted to text via Online DDL
// - ...any other future possible values
func (tp *TablePlan) bindFieldVal(field *querypb.Field, val *sqltypes.Value) (*querypb.BindVariable, error) {
	if conversion, ok := tp.ConvertCharset[field.Name]; ok && !val.IsNull() {
		// Non-null string value, for which we have a charset conversion instruction
		out, err := tp.convertStringCharset(val.Raw(), conversion, field.Name)
		if err != nil {
			return nil, err
		}
		return sqltypes.StringBindVariable(string(out)), nil
	}
	if tp.ConvertIntToEnum[field.Name] && !val.IsNull() {
		// An integer converted to an enum. We must write the textual value of the int. i.e. 0 turns to '0'
		return sqltypes.StringBindVariable(val.ToString()), nil
	}
	return sqltypes.ValueBindVariable(*val), nil
}

func (tp *TablePlan) clearEmptyPartialJSONDataColumns(rowChange *binlogdatapb.RowChange, afterVals []sqltypes.Value) {
	if rowChange.JsonPartialValues == nil || (rowChange.DataColumns == nil && rowChange.AfterDataColumns == nil) {
		return
	}

	jsonIndex := 0
	for i, field := range tp.Fields {
		if field.Type != querypb.Type_JSON {
			continue
		}
		if i >= len(afterVals) {
			break
		}
		if !afterVals[i].IsNull() &&
			isBitSet(rowChange.JsonPartialValues.Cols, jsonIndex) &&
			!slices.Equal(afterVals[i].Raw(), sqltypes.NullBytes) &&
			len(afterVals[i].Raw()) == 0 {
			// If the JSON column was NOT updated then the JSON column is marked as
			// partial and the diff is empty as a way to exclude it from the AFTER image.
			// It still has the data bit set, however, even though it's not really
			// present. So we have to account for this by unsetting the data bit so
			// that the column's current JSON value is not lost. AfterDataColumns is
			// indexed by tp.Fields like this loop; the legacy DataColumns only is
			// when the filter does not reorder or drop columns.
			if rowChange.AfterDataColumns != nil && int64(i) < rowChange.AfterDataColumns.Count {
				setBit(rowChange.AfterDataColumns.Cols, i, false)
			}
			if rowChange.DataColumns != nil && int64(i) < rowChange.DataColumns.Count {
				setBit(rowChange.DataColumns.Cols, i, false)
			}
		}
		jsonIndex++
	}
}

func (tp *TablePlan) bindAfterJSONFieldVals(rowChange *binlogdatapb.RowChange, afterVals []sqltypes.Value, bindvars map[string]*querypb.BindVariable) error {
	jsonIndex := 0
	for i, field := range tp.Fields {
		if field.Type != querypb.Type_JSON {
			continue
		}
		if i >= len(afterVals) {
			break
		}
		// FieldsToSkip columns (e.g. target-side generated columns) are never
		// referenced by the generated SQL, so there is no bindvar to populate.
		// jsonIndex must still advance: JsonPartialValues bits are indexed by
		// the source's JSON-column ordering, so a skipped JSON column still
		// consumes a bit position.
		if tp.FieldsToSkip[strings.ToLower(field.Name)] {
			jsonIndex++
			continue
		}

		var (
			bindVar *querypb.BindVariable
			newVal  *sqltypes.Value
			err     error
		)
		switch {
		case afterVals[i].IsNull(): // An SQL NULL and not an actual JSON value
			newVal = &sqltypes.NULL
		case rowChange.JsonPartialValues != nil && isBitSet(rowChange.JsonPartialValues.Cols, jsonIndex) &&
			!slices.Equal(afterVals[i].Raw(), sqltypes.NullBytes):
			// An SQL expression that can be converted to a JSON value such as JSON_INSERT().
			// This occurs when using partial JSON values as a result of mysqld using
			// binlog-row-value-options=PARTIAL_JSON.
			if len(afterVals[i].Raw()) == 0 {
				tp.clearEmptyPartialJSONDataColumns(rowChange, afterVals)
				newVal = new(sqltypes.MakeTrusted(querypb.Type_EXPRESSION, nil))
			} else {
				newVal = new(sqltypes.MakeTrusted(querypb.Type_EXPRESSION,
					fmt.Appendf(nil, afterVals[i].RawStr(), sqlescape.EscapeID(field.Name))))
			}
		default: // A JSON value (which may be a JSON null literal value)
			newVal, err = vjson.MarshalSQLValue(afterVals[i].Raw())
			if err != nil {
				return err
			}
		}
		bindVar, err = tp.bindFieldVal(field, newVal)
		if err != nil {
			return err
		}
		bindvars["a_"+field.Name] = bindVar
		jsonIndex++
	}
	return nil
}

// validateRowImage checks that a row (a change's Before or After image, or a
// copy-phase row) is consistent with the table plan before its values are
// read: one length per field, each length either -1 (an omitted value) or a
// byte count the Values buffer can still satisfy. A shorter row would make
// the per-field loops index out of range, a longer one would make
// MakeRowTrusted index fields out of range, and a short Values buffer would
// make the value slicing go out of range. Negative lengths other than -1 are
// rejected as well: the readers treat them as NULL, which for a PK column
// turns a delete into a silent no-op. Lengths are checked one at a time
// against the remaining buffer so that adding them up cannot overflow, and
// they must consume the buffer exactly: Values is defined as the
// concatenation of the row's values, so trailing bytes mean a length
// under-declares a value and the remaining values would be applied shifted.
// The vstreamer derives the field event and every row from the same plan, so
// a mismatch is a malformed stream payload that replaying the same event
// cannot repair: the error is terminal, like the shape checks on the bulk
// paths. what names the row for the error message, e.g. "Before image of
// bulk-delete change" or "copy row".
func (tp *TablePlan) validateRowImage(row *querypb.Row, what string) error {
	if len(row.Lengths) != len(tp.Fields) {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"vreplication: %s for table %s is malformed (%d values, expected %d)",
			what, tp.TargetName, len(row.Lengths), len(tp.Fields))
	}
	remaining := int64(len(row.Values))
	for i, length := range row.Lengths {
		switch {
		case length < -1:
			return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"vreplication: %s for table %s is malformed (invalid length %d at column %d)",
				what, tp.TargetName, length, i)
		case length > remaining:
			return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"vreplication: %s for table %s is malformed (length %d at column %d exceeds the %d bytes remaining)",
				what, tp.TargetName, length, i, remaining)
		case length > 0:
			remaining -= length
		}
	}
	if remaining != 0 {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"vreplication: %s for table %s is malformed (%d trailing bytes after the declared lengths)",
			what, tp.TargetName, remaining)
	}
	return nil
}

func (tp *TablePlan) applyChange(rowChange *binlogdatapb.RowChange, executor func(string) (*sqltypes.Result, error)) (*sqltypes.Result, error) {
	// MakeRowTrusted is needed here because Proto3ToResult is not convenient.
	var (
		before, after bool
		afterVals     []sqltypes.Value
	)
	bindvars := make(map[string]*querypb.BindVariable, len(tp.Fields))
	if rowChange.Before != nil {
		before = true
		if err := tp.validateRowImage(rowChange.Before, "Before image of change"); err != nil {
			return nil, err
		}
		vals := sqltypes.MakeRowTrusted(tp.Fields, rowChange.Before)
		for i, field := range tp.Fields {
			bindVar, err := tp.bindFieldVal(field, &vals[i])
			if err != nil {
				return nil, err
			}
			bindvars["b_"+field.Name] = bindVar
		}
	}
	if rowChange.After != nil {
		after = true
		if err := tp.validateRowImage(rowChange.After, "After image of change"); err != nil {
			return nil, err
		}
		afterVals = sqltypes.MakeRowTrusted(tp.Fields, rowChange.After)
		for i, field := range tp.Fields {
			bindVar, err := tp.bindFieldVal(field, &afterVals[i])
			if err != nil {
				return nil, err
			}
			bindvars["a_"+field.Name] = bindVar
		}
		tp.clearEmptyPartialJSONDataColumns(rowChange, afterVals)
	}
	limit := tp.maxRowJSONBytes()
	switch {
	case !before && after:
		// Only apply inserts for rows whose primary keys are within the range of rows already copied.
		if tp.isOutsidePKRange(bindvars, before, after, "insert") {
			return nil, nil
		}
		if limit > 0 {
			if err := tp.checkInsertJSONRowSize(rowChange.After, nil, nil, limit); err != nil {
				return nil, err
			}
		}
		if err := tp.bindAfterJSONFieldVals(rowChange, afterVals, bindvars); err != nil {
			return nil, err
		}
		if tp.isPartial(rowChange) {
			ins, err := tp.getPartialInsertQuery(rowChange)
			if err != nil {
				return nil, err
			}
			tp.Stats.PartialQueryCount.Add([]string{"insert"}, 1)
			return execParsedQuery(ins, bindvars, executor)
		} else {
			return execParsedQuery(tp.Insert, bindvars, executor)
		}
	case before && !after:
		if tp.Delete == nil {
			return nil, nil
		}
		return execParsedQuery(tp.Delete, bindvars, executor)
	case before && after:
		if !tp.pkChanged(bindvars) && !tp.HasExtraSourcePkColumns {
			if limit > 0 {
				if err := tp.checkUpdateJSONRowSize(rowChange.After, rowChange.Before, tp.streamedDataColumns(rowChange), rowChange.JsonPartialValues, limit); err != nil {
					return nil, err
				}
			}
			if err := tp.bindAfterJSONFieldVals(rowChange, afterVals, bindvars); err != nil {
				return nil, err
			}
			if tp.isPartial(rowChange) {
				upd, err := tp.getPartialUpdateQuery(rowChange)
				if err != nil {
					return nil, err
				}
				if upd == nil {
					// The image carries none of the target's writable columns, e.g.
					// the source row change only touched columns the filter does
					// not select. Nothing to apply.
					return nil, nil
				}
				tp.Stats.PartialQueryCount.Add([]string{"update"}, 1)
				return execParsedQuery(upd, bindvars, executor)
			} else {
				return execParsedQuery(tp.Update, bindvars, executor)
			}
		}
		skipInsert := tp.isOutsidePKRange(bindvars, before, after, "insert")
		if !skipInsert && limit > 0 {
			if err := tp.checkInsertJSONRowSize(rowChange.After, rowChange.Before, rowChange.JsonPartialValues, limit); err != nil {
				return nil, err
			}
		}
		if !skipInsert {
			if err := tp.bindAfterJSONFieldVals(rowChange, afterVals, bindvars); err != nil {
				return nil, err
			}
		}
		if tp.Delete != nil {
			if _, err := execParsedQuery(tp.Delete, bindvars, executor); err != nil {
				return nil, err
			}
		}
		if skipInsert {
			return nil, nil
		}
		if tp.isPartial(rowChange) {
			// We need to use a combination of the values in the BEFORE and AFTER image to generate the
			// new row.
			dataColumns := tp.streamedDataColumns(rowChange)
			jsonIndex := 0
			for i, field := range tp.Fields {
				if field.Type == querypb.Type_JSON && rowChange.JsonPartialValues != nil {
					// Skipped JSON columns (e.g. target-side generated columns)
					// are not referenced by the INSERT, so there is no bindvar
					// to rewrite. jsonIndex must still advance so subsequent
					// JSON columns read the correct JsonPartialValues bit.
					if tp.FieldsToSkip[strings.ToLower(field.Name)] {
						jsonIndex++
						continue
					}
					switch {
					case !isBitSet(rowChange.JsonPartialValues.Cols, jsonIndex):
						// We use the full AFTER value which we already have.
					case len(afterVals[i].Raw()) == 0:
						// If the JSON column was NOT updated then the JSON column is marked as partial
						// and the diff is empty as a way to exclude it from the AFTER image. So we
						// want to use the BEFORE image value.
						beforeVal, err := vjson.MarshalSQLValue(bindvars["b_"+field.Name].Value)
						if err != nil {
							return nil, vterrors.Wrapf(err, "failed to convert JSON to SQL field value for %s.%s when building insert query",
								tp.TargetName, field.Name)
						}
						bindvars["a_"+field.Name], err = tp.bindFieldVal(field, beforeVal)
						if err != nil {
							return nil, vterrors.Wrapf(err, "failed to bind field value for %s.%s when building insert query",
								tp.TargetName, field.Name)
						}
					default:
						// For JSON columns when binlog-row-value-options=PARTIAL_JSON is used and the
						// column is marked as partial, we need to wrap the JSON diff function(s)
						// around the BEFORE value.
						diff := afterVals[i].RawStr()
						beforeVal := bindvars["b_"+field.Name].Value
						buf := bytes.Buffer{}
						buf.Grow(len(beforeVal) + len(sqlparser.Utf8mb4Str) + 2) // +2 is for the enclosing quotes
						buf.WriteString(sqlparser.Utf8mb4Str)
						buf.WriteByte('\'')
						buf.Write(beforeVal)
						buf.WriteByte('\'')
						newVal := sqltypes.MakeTrusted(querypb.Type_EXPRESSION,
							fmt.Appendf(nil, diff, buf.String()))
						bv, err := tp.bindFieldVal(field, &newVal)
						if err != nil {
							return nil, vterrors.Wrapf(err, "failed to bind field value for %s.%s when building insert query",
								tp.TargetName, field.Name)
						}
						bindvars["a_"+field.Name] = bv
					}
					jsonIndex++
					continue
				}
				if dataColumns != nil && (int64(i) >= dataColumns.Count || !isBitSet(dataColumns.Cols, i)) {
					return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL,
						"binary log event missing a needed value for %s.%s due to not using binlog-row-image=FULL; you will need to re-run the workflow with binlog-row-image=FULL",
						tp.TargetName, field.Name)
				}
			}
		}
		return execParsedQuery(tp.Insert, bindvars, executor)
	}
	// Unreachable.
	return nil, nil
}

// applyBulkDeleteChanges applies a bulk DELETE statement from the row changes
// to the target table -- which resulted from a DELETE statement executed on the
// source that deleted N rows -- using an IN clause with the primary key values
// of the rows to be deleted. This currently only supports tables with single
// column primary keys. This limitation is in place for now as we know that case
// will still be efficient. When using large multi-column IN or OR group clauses
// in DELETES we could end up doing large (table) scans that actually make things
// slower.
// TODO: Add support for multi-column primary keys.
func (tp *TablePlan) applyBulkDeleteChanges(rowDeletes []*binlogdatapb.RowChange, executor func(string) (*sqltypes.Result, error), maxQuerySize int64) (*sqltypes.Result, error) {
	if len(rowDeletes) == 0 {
		return &sqltypes.Result{}, nil
	}
	if (len(tp.TablePlanBuilder.pkCols) + len(tp.TablePlanBuilder.extraSourcePkCols)) != 1 {
		return nil, vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "bulk delete is only supported for tables with a single primary key column")
	}
	if tp.MultiDelete == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "plan has no bulk delete query")
	}

	baseQuerySize := int64(len(tp.MultiDelete.Query))
	querySize := baseQuerySize
	// lastQR captures the most recent successful flush. The oversized-row
	// edge case below can leave pkVals empty at the end of the loop, and
	// we must not call execQuery on an empty buffer (it would build an
	// invalid "IN ()" clause). The final check returns lastQR in that case.
	var lastQR *sqltypes.Result

	execQuery := func(pkVals *[]sqltypes.Value) (*sqltypes.Result, error) {
		pksBV, err := sqltypes.BuildBindVariable(*pkVals)
		if err != nil {
			return nil, err
		}
		query, err := tp.MultiDelete.GenerateQuery(map[string]*querypb.BindVariable{"bulk_pks": pksBV}, nil)
		if err != nil {
			return nil, err
		}
		tp.TablePlanBuilder.stats.BulkQueryCount.Add("delete", 1)
		qr, err := executor(query)
		if err != nil {
			return nil, err
		}
		lastQR = qr
		return qr, nil
	}

	// Derive pkIndex once from the plan, not from per-row vals. PKIndices is sized to
	// the column count and is populated by the plan builder before this runs, so the
	// index has no dependency on the shape of any individual row's Before image. The
	// original per-row search ran the inner `range vals` on iteration 0; an empty
	// first-row vals (see #20360) left pkIndex at -1 and the subsequent vals[-1]
	// access panicked. Hoisting the search removes that data dependency. Other panic
	// surfaces in this loop (e.g. vals[pkIndex] on a short later row) are caught by
	// the defer/recover wrapper on vp.fetchAndApply's applyEvents goroutine.
	pkIndex := -1
	for i, isPK := range tp.PKIndices {
		if isPK {
			pkIndex = i
			break
		}
	}
	// Defensive: PKIndices and Fields are populated separately (the former from
	// the plan builder's colExprs, the latter from the field event), so guard
	// against any desync that would leave pkIndex out of range for tp.Fields.
	if pkIndex < 0 || pkIndex >= len(tp.Fields) {
		return nil, vterrors.Errorf(vtrpcpb.Code_INTERNAL,
			"vreplication: bulk-delete plan for table %s has no valid primary key index (pkIndex=%d, len(Fields)=%d)",
			tp.TargetName, pkIndex, len(tp.Fields))
	}

	pkVals := make([]sqltypes.Value, 0, len(rowDeletes))
	for _, rowDelete := range rowDeletes {
		// The caller must only route homogeneous delete-shaped events here: a
		// nil Before image would panic in MakeRowTrusted, an empty one (the
		// #20360 shape) would panic indexing vals[pkIndex], and a change with
		// an After image (an insert or update) would be silently applied as a
		// DELETE, discarding that image. The Get accessors also make a nil
		// change in the slice error instead of panicking.
		if len(rowDelete.GetBefore().GetLengths()) == 0 || rowDelete.GetAfter() != nil {
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"vreplication: bulk-delete change for table %s is not delete-shaped (Before image only); a mixed row event must be applied per-change",
				tp.TargetName)
		}
		if err := tp.validateRowImage(rowDelete.Before, "Before image of bulk-delete change"); err != nil {
			return nil, err
		}
		vals := sqltypes.MakeRowTrusted(tp.Fields, rowDelete.Before)
		addedSize := int64(len(vals[pkIndex].Raw()) + 2) // Plus 2 for the comma and space
		if querySize+addedSize > maxQuerySize {
			// Edge case: a single PK value is large enough to exceed the
			// query size budget on its own (pkVals is still empty). Flush
			// it as a one-row query, slightly exceeding maxQuerySize, rather
			// than flushing an empty pkVals and producing an invalid empty
			// "IN ()" clause.
			if len(pkVals) == 0 {
				pkVals = append(pkVals, vals[pkIndex])
				if _, err := execQuery(&pkVals); err != nil {
					return nil, err
				}
				pkVals = nil
				querySize = baseQuerySize
				continue
			}
			if _, err := execQuery(&pkVals); err != nil {
				return nil, err
			}
			pkVals = nil
			querySize = baseQuerySize
		}
		pkVals = append(pkVals, vals[pkIndex])
		querySize += addedSize
	}

	// If pkVals is empty here, every row in this batch was flushed solo via
	// the oversized-row edge case above. Return the last successful result
	// instead of calling execQuery on an empty buffer (which would produce
	// an invalid empty "IN ()" clause).
	if len(pkVals) == 0 {
		if lastQR != nil {
			return lastQR, nil
		}
		return &sqltypes.Result{}, nil
	}
	return execQuery(&pkVals)
}

// applyBulkInsertChanges generates a multi-row INSERT statement from the row
// changes generated from a multi-row INSERT statement executed on the source.
func (tp *TablePlan) applyBulkInsertChanges(rowInserts []*binlogdatapb.RowChange, executor func(string) (*sqltypes.Result, error), maxQuerySize int64) (*sqltypes.Result, error) {
	if len(rowInserts) == 0 {
		return &sqltypes.Result{}, nil
	}
	if tp.BulkInsertFront == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "plan has no bulk insert query")
	}

	prefix := &strings.Builder{}
	prefix.WriteString(tp.BulkInsertFront.Query)
	prefix.WriteString(" values ")
	insertPrefix := prefix.String()
	if tp.BulkInsertOnDup != nil {
		maxQuerySize -= int64(len(tp.BulkInsertOnDup.Query))
	}
	maxQuerySize -= int64(len(insertPrefix))
	values := &strings.Builder{}

	// lastQR captures the most recent successful flush. The oversized-row
	// edge case below can leave the values buffer empty at the end of the
	// loop, and we must not call execQuery on an empty buffer (it would
	// build an invalid INSERT with no VALUES). The final check returns
	// lastQR in that case.
	var lastQR *sqltypes.Result
	execQuery := func(vals *strings.Builder) (*sqltypes.Result, error) {
		if tp.BulkInsertOnDup != nil {
			vals.WriteString(tp.BulkInsertOnDup.Query)
		}
		tp.TablePlanBuilder.stats.BulkQueryCount.Add("insert", 1)
		qr, err := executor(insertPrefix + vals.String())
		if err != nil {
			return nil, err
		}
		lastQR = qr
		return qr, nil
	}

	limit := tp.maxRowJSONBytes()
	newStmt := true
	for _, rowInsert := range rowInserts {
		// The caller must only route homogeneous insert-shaped events here: a
		// nil After image would panic in MakeRowTrusted, an empty one would
		// panic indexing the row in the field loop, and a change with a
		// Before image (a delete or update) would be silently applied as an
		// INSERT, discarding that image. The Get accessors also make a nil
		// change in the slice error instead of panicking.
		if len(rowInsert.GetAfter().GetLengths()) == 0 || rowInsert.GetBefore() != nil {
			return nil, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
				"vreplication: bulk-insert change for table %s is not insert-shaped (After image only); a mixed row event must be applied per-change",
				tp.TargetName)
		}
		// Validate before the JSON size check so that a corrupted length on a
		// JSON column is reported as a malformed image rather than as a row
		// size violation, matching applyChange.
		if err := tp.validateRowImage(rowInsert.After, "After image of bulk-insert change"); err != nil {
			return nil, err
		}
		if limit > 0 {
			if err := tp.checkInsertJSONRowSize(rowInsert.After, nil, nil, limit); err != nil {
				return nil, err
			}
		}
		var (
			err     error
			bindVar *querypb.BindVariable
		)
		rowValues := &strings.Builder{}
		bindvars := make(map[string]*querypb.BindVariable, len(tp.Fields))
		vals := sqltypes.MakeRowTrusted(tp.Fields, rowInsert.After)
		for n, field := range tp.Fields {
			if tp.FieldsToSkip[strings.ToLower(field.Name)] {
				continue
			}
			if field.Type == querypb.Type_JSON {
				var jsVal *sqltypes.Value
				if vals[n].IsNull() { // An SQL NULL and not an actual JSON value
					jsVal = &sqltypes.NULL
				} else { // A JSON value (which may be a JSON null literal value)
					jsVal, err = vjson.MarshalSQLValue(vals[n].Raw())
					if err != nil {
						return nil, err
					}
				}
				bindVar, err = tp.bindFieldVal(field, jsVal)
			} else {
				bindVar, err = tp.bindFieldVal(field, &vals[n])
			}
			if err != nil {
				return nil, err
			}
			bindvars["a_"+field.Name] = bindVar
		}
		if err := tp.BulkInsertValues.Append(rowValues, bindvars, nil); err != nil {
			return nil, err
		}
		if int64(values.Len()+2+rowValues.Len()) > maxQuerySize { // Plus 2 for the comma and space
			// Edge case: a single row's VALUES clause is large enough to
			// exceed the query size budget on its own (values buffer is
			// still empty). Flush it as a one-row INSERT, slightly exceeding
			// maxQuerySize, rather than flushing an empty VALUES buffer and
			// producing an invalid INSERT with no VALUES.
			if values.Len() == 0 {
				if _, err := execQuery(rowValues); err != nil {
					return nil, err
				}
				newStmt = true
				continue
			}
			if _, err := execQuery(values); err != nil {
				return nil, err
			}
			values.Reset()
			newStmt = true
		}
		if !newStmt {
			values.WriteString(", ")
		}
		values.WriteString(rowValues.String())
		newStmt = false
	}

	// If the values buffer is empty here, every row in this batch was flushed
	// solo via the oversized-row edge case above. Return the last successful
	// result instead of calling execQuery on an empty buffer (which would
	// produce an INSERT with no VALUES).
	if values.Len() == 0 {
		if lastQR != nil {
			return lastQR, nil
		}
		return &sqltypes.Result{}, nil
	}
	return execQuery(values)
}

func getQuery(pq *sqlparser.ParsedQuery, bindvars map[string]*querypb.BindVariable) (string, error) {
	sql, err := pq.GenerateQuery(bindvars, nil)
	if err != nil {
		return "", err
	}
	return sql, nil
}

func execParsedQuery(pq *sqlparser.ParsedQuery, bindvars map[string]*querypb.BindVariable, executor func(string) (*sqltypes.Result, error)) (*sqltypes.Result, error) {
	query, err := getQuery(pq, bindvars)
	if err != nil {
		return nil, err
	}
	return executor(query)
}

func (tp *TablePlan) pkChanged(bindvars map[string]*querypb.BindVariable) bool {
	for _, pkref := range tp.PKReferences {
		v1, _ := sqltypes.BindVariableToValue(bindvars["b_"+pkref])
		v2, _ := sqltypes.BindVariableToValue(bindvars["a_"+pkref])
		if !valsEqual(v1, v2) {
			return true
		}
	}
	return false
}

func valsEqual(v1, v2 sqltypes.Value) bool {
	if v1.IsNull() && v2.IsNull() {
		return true
	}
	// If any one of them is null, something has changed.
	if v1.IsNull() || v2.IsNull() {
		return false
	}
	// Compare content only if none are null.
	return v1.ToString() == v2.ToString()
}

// AppendFromRow behaves like Append but takes a querypb.Row directly, assuming that the
// fields in the row are in the same order as the placeholders in this query. The fields
// might include generated columns which are dropped before binding the variables note:
// there can be more fields than bind locations since extra columns might be requested
// from the source if not all primary keys columns are present in the target table, for
// example. Also some values in the row may not correspond for values from the database
// on the source: sum/count for aggregation queries, for example.
func (tp *TablePlan) appendFromRow(buf *bytes2.Buffer, row *querypb.Row) error {
	bindLocations := tp.BulkInsertValues.BindLocations()
	if len(tp.Fields) < len(bindLocations) {
		return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "wrong number of fields: got %d fields for %d bind locations",
			len(tp.Fields), len(bindLocations))
	}
	if err := tp.validateRowImage(row, "copy row"); err != nil {
		return err
	}

	// Bind field values to locations.
	var (
		offset      int64
		offsetQuery int
		fieldsIndex int
		field       *querypb.Field
	)
	for i, loc := range bindLocations {
		field = tp.Fields[fieldsIndex]
		length := row.Lengths[fieldsIndex]
		for tp.FieldsToSkip[strings.ToLower(field.Name)] {
			if length > 0 {
				offset += length
			}
			fieldsIndex++
			field = tp.Fields[fieldsIndex]
			length = row.Lengths[fieldsIndex]
		}

		buf.WriteString(tp.BulkInsertValues.Query[offsetQuery:loc.Offset])
		typ := field.Type

		switch typ {
		case querypb.Type_TUPLE:
			return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "unexpected Type_TUPLE for value %d", i)
		case querypb.Type_JSON:
			if length < 0 { // An SQL NULL and not an actual JSON value
				buf.WriteString(sqltypes.NullStr)
			} else {
				raw := row.Values[offset : offset+length]
				if err := vjson.AppendMarshalSQL(buf, raw); err != nil {
					return err
				}
			}
		default:
			if length < 0 {
				// -1 means a null variable; serialize it directly
				buf.WriteString(sqltypes.NullStr)
			} else {
				raw := row.Values[offset : offset+length]
				var vv sqltypes.Value

				if conversion, ok := tp.ConvertCharset[field.Name]; ok && length > 0 {
					// Non-null string value, for which we have a charset conversion instruction
					out, err := tp.convertStringCharset(raw, conversion, field.Name)
					if err != nil {
						return err
					}
					vv = sqltypes.MakeTrusted(typ, out)
				} else {
					vv = sqltypes.MakeTrusted(typ, raw)
				}

				vv.EncodeSQLBytes2(buf)
			}
		}
		offsetQuery = loc.Offset + loc.Length
		if length > 0 {
			offset += length
		}
		fieldsIndex++
	}
	buf.WriteString(tp.BulkInsertValues.Query[offsetQuery:])
	return nil
}
