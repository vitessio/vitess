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

package maintained

import (
	"slices"
	"strings"

	"vitess.io/vitess/go/vt/sqlparser"
)

// ddlAction is what an instance must do about a DDL.
type ddlAction int

const (
	// ddlIgnore: the DDL leaves the instance's value exact.
	ddlIgnore ddlAction = iota
	// ddlTruncate: the table was emptied.
	ddlTruncate
	// ddlInvalidate: the value may no longer be exact and must be reseeded.
	ddlInvalidate
	// ddlDrop: the table is gone under this name.
	ddlDrop
)

// ddlTarget is what classifyDDL needs to know about an instance.
type ddlTarget struct {
	dbName string
	table  string
	cols   []string
	all    bool
}

func newDDLTarget(dbName string, spec Spec) ddlTarget {
	cols, all := spec.ReferencedColumns()
	return ddlTarget{dbName: dbName, table: spec.Key().Table, cols: cols, all: all}
}

// classifyDDL decides what a DDL means for one instance. stmt is nil when the
// statement couldn't be parsed. The stream sends every DDL that names a
// watched table, so this sees DDLs for other tables too, and ignores them.
func classifyDDL(stmt sqlparser.Statement, t ddlTarget) (ddlAction, Reason) {
	if stmt == nil {
		return ddlInvalidate, ReasonUnparseableDDL
	}
	switch s := stmt.(type) {
	case *sqlparser.TruncateTable:
		if t.is(s.Table) {
			return ddlTruncate, ReasonNone
		}
	case *sqlparser.DropTable:
		if slices.ContainsFunc(s.FromTables, t.is) {
			return ddlDrop, ReasonTableDropped
		}
	case *sqlparser.RenameTable:
		// A table renamed onto our name replaces ours, as an online DDL
		// cut-over does. Only a rename away from it, with nothing taking its
		// place, means it is gone.
		gone := false
		for _, pair := range s.TablePairs {
			if t.is(pair.ToTable) {
				return ddlInvalidate, ReasonDDL
			}
			if t.is(pair.FromTable) {
				gone = true
			}
		}
		if gone {
			return ddlDrop, ReasonTableDropped
		}
	case *sqlparser.CreateTable:
		if t.is(s.Table) {
			return ddlInvalidate, ReasonDDL
		}
	case *sqlparser.AlterTable:
		return t.classifyAlter(s)
	case sqlparser.DDLStatement:
		// Any other DDL that names the table (a view or trigger, say) isn't
		// known to be harmless.
		if t.is(s.GetTable()) || slices.ContainsFunc(s.GetFromTables(), t.is) || slices.ContainsFunc(s.GetToTables(), t.is) {
			return ddlInvalidate, ReasonDDL
		}
	default:
		// The stream only sends DDL statements. Anything else here is
		// unexpected, so it isn't trusted.
		return ddlInvalidate, ReasonDDL
	}
	return ddlIgnore, ReasonNone
}

func (t ddlTarget) classifyAlter(s *sqlparser.AlterTable) (ddlAction, Reason) {
	ours := t.is(s.Table)
	if ps := s.PartitionSpec; ps != nil {
		if ps.Action == sqlparser.ExchangeAction && (ours || t.is(ps.TableName)) {
			// The table's rows are swapped with a partition's.
			return ddlInvalidate, ReasonDDL
		}
		if ours && !partitionActionKeepsRows(ps.Action) {
			return ddlInvalidate, ReasonDDL
		}
	}
	if !ours {
		for _, opt := range s.AlterOptions {
			if r, ok := opt.(*sqlparser.RenameTableName); ok && t.is(r.Table) {
				return ddlInvalidate, ReasonDDL
			}
		}
		return ddlIgnore, ReasonNone
	}
	for _, opt := range s.AlterOptions {
		if a, r := t.classifyAlterOption(opt); a != ddlIgnore {
			return a, r
		}
	}
	// PARTITION BY repartitions without changing rows.
	return ddlIgnore, ReasonNone
}

func (t ddlTarget) classifyAlterOption(opt sqlparser.AlterOption) (ddlAction, Reason) {
	switch o := opt.(type) {
	// Options that change no row and no column the value reads.
	case *sqlparser.AddIndexDefinition, *sqlparser.DropKey, *sqlparser.RenameIndex,
		*sqlparser.AlterIndex, *sqlparser.KeyState, *sqlparser.AlterCheck,
		*sqlparser.LockOption, sqlparser.AlgorithmValue, *sqlparser.Force,
		*sqlparser.OrderByOption, *sqlparser.Validation, sqlparser.TableOptions:
		return ddlIgnore, ReasonNone
	case *sqlparser.AddConstraintDefinition:
		if fk, ok := o.ConstraintDefinition.Details.(*sqlparser.ForeignKeyDefinition); ok && cascades(fk.ReferenceDefinition) {
			// MySQL doesn't binlog the changes a cascade makes to this
			// table, so the stream would miss them.
			return ddlInvalidate, ReasonDDL
		}
		return ddlIgnore, ReasonNone
	case *sqlparser.AddColumns:
		if t.all {
			return ddlInvalidate, ReasonDDL
		}
		return ddlIgnore, ReasonNone
	case *sqlparser.DropColumn:
		return t.columnChange(o.Name.Name.String())
	case *sqlparser.ChangeColumn:
		return t.columnChange(o.OldColumn.Name.String())
	case *sqlparser.ModifyColumn:
		return t.columnChange(o.NewColDefinition.Name.String())
	case *sqlparser.RenameColumn:
		return t.columnChange(o.OldName.Name.String())
	case *sqlparser.AlterColumn:
		if o.Invisible == nil {
			// Only the column's default changes, never a stored value.
			return ddlIgnore, ReasonNone
		}
		return t.columnChange(o.Column.Name.String())
	case *sqlparser.AlterCharset:
		// CONVERT TO CHARACTER SET rewrites every text column.
		return ddlInvalidate, ReasonDDL
	case *sqlparser.RenameTableName:
		return ddlDrop, ReasonTableDropped
	case *sqlparser.TablespaceOperation:
		// IMPORT TABLESPACE replaces the rows.
		return ddlInvalidate, ReasonDDL
	}
	return ddlInvalidate, ReasonDDL
}

// columnChange invalidates when the changed column is one the value reads.
func (t ddlTarget) columnChange(col string) (ddlAction, Reason) {
	if t.all {
		return ddlInvalidate, ReasonDDL
	}
	for _, c := range t.cols {
		// Column names are case-insensitive in MySQL.
		if strings.EqualFold(c, col) {
			return ddlInvalidate, ReasonDDL
		}
	}
	return ddlIgnore, ReasonNone
}

// is reports whether name is the target table. Table names are compared
// exactly, as the stream's filter compares them; a qualifier must name the
// tablet's own database.
func (t ddlTarget) is(name sqlparser.TableName) bool {
	if name.IsEmpty() || name.Name.String() != t.table {
		return false
	}
	q := name.Qualifier.String()
	return q == "" || q == t.dbName
}

func partitionActionKeepsRows(a sqlparser.PartitionSpecAction) bool {
	switch a {
	case sqlparser.AddAction, sqlparser.ReorganizeAction, sqlparser.CoalesceAction,
		sqlparser.AnalyzeAction, sqlparser.CheckAction, sqlparser.OptimizeAction,
		sqlparser.RebuildAction, sqlparser.RepairAction, sqlparser.RemoveAction,
		sqlparser.UpgradeAction:
		return true
	}
	// DROP, TRUNCATE, EXCHANGE, DISCARD and IMPORT change rows.
	return false
}

// cascades reports whether a foreign key changes this table's rows when its
// parent changes.
func cascades(ref *sqlparser.ReferenceDefinition) bool {
	if ref == nil {
		return false
	}
	for _, a := range []sqlparser.ReferenceAction{ref.OnDelete, ref.OnUpdate} {
		switch a {
		case sqlparser.Cascade, sqlparser.SetNull, sqlparser.SetDefault:
			return true
		}
	}
	return false
}
