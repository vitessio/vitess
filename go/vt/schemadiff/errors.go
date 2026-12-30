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

package schemadiff

import (
	"errors"
	"fmt"
	"strings"

	"vitess.io/vitess/go/sqlescape"
	"vitess.io/vitess/go/vt/sqlparser"
)

var (
	ErrEntityTypeMismatch             = errors.New("mismatched entity type")
	ErrStrictIndexOrderingUnsupported = errors.New("strict index ordering is unsupported")
	ErrUnexpectedDiffAction           = errors.New("unexpected diff action")
	ErrUnexpectedTableSpec            = errors.New("unexpected table spec")
	ErrExpectedCreateTable            = errors.New("expected a CREATE TABLE statement")
	ErrExpectedCreateView             = errors.New("expected a CREATE VIEW statement")
)

type ImpossibleApplyDiffOrderError struct {
	UnorderedDiffs   []EntityDiff
	ConflictingDiffs []EntityDiff
}

func (e *ImpossibleApplyDiffOrderError) Error() string {
	var b strings.Builder
	conflictingStatements := e.ConflictingStatements()
	fmt.Fprintf(&b, "no valid applicable order for diffs. %d diffs found conflicting:", len(conflictingStatements))
	for _, s := range conflictingStatements {
		b.WriteString("\n")
		b.WriteString(s)
	}
	return b.String()
}

func (e *ImpossibleApplyDiffOrderError) ConflictingStatements() (result []string) {
	for _, diff := range e.ConflictingDiffs {
		result = append(result, diff.CanonicalStatementString())
	}
	return result
}

type UnsupportedEntityError struct {
	Entity    string
	Statement string
}

func (e *UnsupportedEntityError) Error() string {
	return fmt.Sprintf("entity %s is not supported: %s", sqlescape.EscapeID(e.Entity), e.Statement)
}

type NotFullyParsedError struct {
	Entity    string
	Statement string
}

func (e *NotFullyParsedError) Error() string {
	return fmt.Sprintf("entity %s is not fully parsed: %s", sqlescape.EscapeID(e.Entity), e.Statement)
}

type UnsupportedTableOptionError struct {
	Table  string
	Option string
}

func (e *UnsupportedTableOptionError) Error() string {
	return fmt.Sprintf("unsupported option %s on table %s", e.Option, sqlescape.EscapeID(e.Table))
}

type UnsupportedStatementError struct {
	Statement string
}

func (e *UnsupportedStatementError) Error() string {
	return "unsupported statement: " + e.Statement
}

type UnsupportedApplyOperationError struct {
	Statement string
}

func (e *UnsupportedApplyOperationError) Error() string {
	return "unsupported operation: " + e.Statement
}

type ApplyTableNotFoundError struct {
	Table string
}

func (e *ApplyTableNotFoundError) Error() string {
	return fmt.Sprintf("table %s not found", sqlescape.EscapeID(e.Table))
}

type ApplyViewNotFoundError struct {
	View string
}

func (e *ApplyViewNotFoundError) Error() string {
	return fmt.Sprintf("view %s not found", sqlescape.EscapeID(e.View))
}

type ApplyKeyNotFoundError struct {
	Table string
	Key   string
}

func (e *ApplyKeyNotFoundError) Error() string {
	return fmt.Sprintf("key %s not found in table %s", sqlescape.EscapeID(e.Key), sqlescape.EscapeID(e.Table))
}

type ApplyColumnNotFoundError struct {
	Table  string
	Column string
}

func (e *ApplyColumnNotFoundError) Error() string {
	return fmt.Sprintf("column %s not found in table %s", sqlescape.EscapeID(e.Column), sqlescape.EscapeID(e.Table))
}

type ApplyColumnAfterNotFoundError struct {
	Table       string
	Column      string
	AfterColumn string
}

func (e *ApplyColumnAfterNotFoundError) Error() string {
	return fmt.Sprintf("column %s can't be after non-existing column %s in table %s",
		sqlescape.EscapeID(e.Column), sqlescape.EscapeID(e.AfterColumn), sqlescape.EscapeID(e.Table))
}

type ApplyDuplicateEntityError struct {
	Entity string
}

func (e *ApplyDuplicateEntityError) Error() string {
	return "duplicate entity " + sqlescape.EscapeID(e.Entity)
}

type ApplyDuplicateKeyError struct {
	Table string
	Key   string
}

func (e *ApplyDuplicateKeyError) Error() string {
	return fmt.Sprintf("duplicate key %s in table %s", sqlescape.EscapeID(e.Key), sqlescape.EscapeID(e.Table))
}

type ApplyDuplicateColumnError struct {
	Table  string
	Column string
}

func (e *ApplyDuplicateColumnError) Error() string {
	return fmt.Sprintf("duplicate column %s in table %s", sqlescape.EscapeID(e.Column), sqlescape.EscapeID(e.Table))
}

type ApplyConstraintNotFoundError struct {
	Table      string
	Constraint string
}

func (e *ApplyConstraintNotFoundError) Error() string {
	return fmt.Sprintf("constraint %s not found in table %s", sqlescape.EscapeID(e.Constraint), sqlescape.EscapeID(e.Table))
}

type ApplyDuplicateConstraintError struct {
	Table      string
	Constraint string
}

func (e *ApplyDuplicateConstraintError) Error() string {
	return fmt.Sprintf("duplicate constraint %s in table %s", sqlescape.EscapeID(e.Constraint), sqlescape.EscapeID(e.Table))
}

type ApplyPartitionNotFoundError struct {
	Table     string
	Partition string
}

func (e *ApplyPartitionNotFoundError) Error() string {
	return fmt.Sprintf("partition %s not found in table %s", sqlescape.EscapeID(e.Partition), sqlescape.EscapeID(e.Table))
}

type ApplyDuplicatePartitionError struct {
	Table     string
	Partition string
}

func (e *ApplyDuplicatePartitionError) Error() string {
	return fmt.Sprintf("duplicate partition %s in table %s", sqlescape.EscapeID(e.Partition), sqlescape.EscapeID(e.Table))
}

type ApplyNoPartitionsError struct {
	Table string
}

func (e *ApplyNoPartitionsError) Error() string {
	return "no partitions in table " + sqlescape.EscapeID(e.Table)
}

type InvalidColumnInKeyError struct {
	Table  string
	Column string
	Key    string
}

type DuplicateKeyNameError struct {
	Table string
	Key   string
}

func (e *DuplicateKeyNameError) Error() string {
	return fmt.Sprintf("duplicate key %s in table %s", sqlescape.EscapeID(e.Key), sqlescape.EscapeID(e.Table))
}

type MultipleAutoIncrementColumnsError struct {
	Table string
}

func (e *MultipleAutoIncrementColumnsError) Error() string {
	return fmt.Sprintf("table %s has multiple AUTO_INCREMENT columns, only one is allowed", sqlescape.EscapeID(e.Table))
}

func (e *InvalidColumnInKeyError) Error() string {
	return fmt.Sprintf("invalid column %s referenced by key %s in table %s",
		sqlescape.EscapeID(e.Column), sqlescape.EscapeID(e.Key), sqlescape.EscapeID(e.Table))
}

type UnsupportedNullableSerialColumnError struct {
	Table  string
	Column string
}

func (e *UnsupportedNullableSerialColumnError) Error() string {
	return fmt.Sprintf("unsupported nullable SERIAL column %s in table %s", sqlescape.EscapeID(e.Column), sqlescape.EscapeID(e.Table))
}

type NullablePrimaryKeyColumnError struct {
	Table  string
	Column string
}

func (e *NullablePrimaryKeyColumnError) Error() string {
	return fmt.Sprintf("primary key column %s in table %s is declared NULL", sqlescape.EscapeID(e.Column), sqlescape.EscapeID(e.Table))
}

type InvalidColumnInGeneratedColumnError struct {
	Table           string
	Column          string
	GeneratedColumn string
}

func (e *InvalidColumnInGeneratedColumnError) Error() string {
	return fmt.Sprintf("invalid column %s referenced by generated column %s in table %s",
		sqlescape.EscapeID(e.Column), sqlescape.EscapeID(e.GeneratedColumn), sqlescape.EscapeID(e.Table))
}

type InvalidColumnInPartitionError struct {
	Table  string
	Column string
}

func (e *InvalidColumnInPartitionError) Error() string {
	return fmt.Sprintf("invalid column %s referenced by partition in table %s",
		sqlescape.EscapeID(e.Column), sqlescape.EscapeID(e.Table))
}

type MissingPartitionColumnInUniqueKeyError struct {
	Table     string
	Column    string
	UniqueKey string
}

func (e *MissingPartitionColumnInUniqueKeyError) Error() string {
	return fmt.Sprintf("invalid column %s referenced by unique key %s in table %s",
		sqlescape.EscapeID(e.Column), sqlescape.EscapeID(e.UniqueKey), sqlescape.EscapeID(e.Table))
}

type InvalidColumnInCheckConstraintError struct {
	Table      string
	Constraint string
	Column     string
}

func (e *InvalidColumnInCheckConstraintError) Error() string {
	return fmt.Sprintf("invalid column %s referenced by check constraint %s in table %s",
		sqlescape.EscapeID(e.Column), sqlescape.EscapeID(e.Constraint), sqlescape.EscapeID(e.Table))
}

type ForeignKeyDependencyUnresolvedError struct {
	Table string
}

func (e *ForeignKeyDependencyUnresolvedError) Error() string {
	return fmt.Sprintf("table %s has unresolved foreign key dependencies",
		sqlescape.EscapeID(e.Table))
}

type ForeignKeyNonexistentReferencedTableError struct {
	Table           string
	ReferencedTable string
}

func (e *ForeignKeyNonexistentReferencedTableError) Error() string {
	return fmt.Sprintf("table %s foreign key references nonexistent table %s",
		sqlescape.EscapeID(e.Table), sqlescape.EscapeID(e.ReferencedTable))
}

type ForeignKeyReferencesViewError struct {
	Table          string
	ReferencedView string
}

func (e *ForeignKeyReferencesViewError) Error() string {
	return fmt.Sprintf("table %s foreign key references view %s",
		sqlescape.EscapeID(e.Table), sqlescape.EscapeID(e.ReferencedView))
}

type InvalidColumnInForeignKeyConstraintError struct {
	Table      string
	Constraint string
	Column     string
}

func (e *InvalidColumnInForeignKeyConstraintError) Error() string {
	return fmt.Sprintf("invalid column %s covered by foreign key constraint %s in table %s",
		sqlescape.EscapeID(e.Column), sqlescape.EscapeID(e.Constraint), sqlescape.EscapeID(e.Table))
}

type InvalidReferencedColumnInForeignKeyConstraintError struct {
	Table            string
	Constraint       string
	ReferencedTable  string
	ReferencedColumn string
}

func (e *InvalidReferencedColumnInForeignKeyConstraintError) Error() string {
	return fmt.Sprintf("invalid column %s.%s referenced by foreign key constraint %s in table %s",
		sqlescape.EscapeID(e.ReferencedTable), sqlescape.EscapeID(e.ReferencedColumn), sqlescape.EscapeID(e.Constraint), sqlescape.EscapeID(e.Table))
}

type ForeignKeyColumnCountMismatchError struct {
	Table                 string
	Constraint            string
	ColumnCount           int
	ReferencedTable       string
	ReferencedColumnCount int
}

func (e *ForeignKeyColumnCountMismatchError) Error() string {
	return fmt.Sprintf("mismatching column count %d referenced by foreign key constraint %s in table %s. Expected %d",
		e.ReferencedColumnCount, sqlescape.EscapeID(e.Constraint), sqlescape.EscapeID(e.Table), e.ColumnCount)
}

type ForeignKeyColumnTypeMismatchError struct {
	Table            string
	Constraint       string
	Column           string
	ReferencedTable  string
	ReferencedColumn string
}

func (e *ForeignKeyColumnTypeMismatchError) Error() string {
	return fmt.Sprintf(
		"mismatching column type %s.%s and %s.%s referenced by foreign key constraint %s in table %s",
		sqlescape.EscapeID(e.ReferencedTable),
		sqlescape.EscapeID(e.ReferencedColumn),
		sqlescape.EscapeID(e.Table),
		sqlescape.EscapeID(e.Column),
		sqlescape.EscapeID(e.Constraint),
		sqlescape.EscapeID(e.Table),
	)
}

type MissingForeignKeyReferencedIndexError struct {
	Table           string
	Constraint      string
	ReferencedTable string
}

func (e *MissingForeignKeyReferencedIndexError) Error() string {
	return fmt.Sprintf(
		"missing index in referenced table %s for foreign key constraint %s in table %s",
		sqlescape.EscapeID(e.ReferencedTable),
		sqlescape.EscapeID(e.Constraint),
		sqlescape.EscapeID(e.Table),
	)
}

// ForeignKeyShadowConflictError indicates that a foreign key constraint present in the source schema
// would survive on an OnlineDDL held table (`_vt_hld_…`) while the referenced parent table is
// concurrently altered into a signature incompatible with that foreign key. Such a batch cannot be
// safely executed under any ordering, and must be split into separate, time-spaced migrations.
type ForeignKeyShadowConflictError struct {
	Table            string
	Constraint       string
	ReferencedTable  string
	ReferencedColumn string
}

func (e *ForeignKeyShadowConflictError) Error() string {
	return fmt.Sprintf(
		"foreign key constraint %s in table %s references %s.%s, which is altered incompatibly in the same batch; the original table would survive with this foreign key while %s is altered, corrupting it. These changes must be split into separate migrations",
		sqlescape.EscapeID(e.Constraint),
		sqlescape.EscapeID(e.Table),
		sqlescape.EscapeID(e.ReferencedTable),
		sqlescape.EscapeID(e.ReferencedColumn),
		sqlescape.EscapeID(e.ReferencedTable),
	)
}

type IndexNeededByForeignKeyError struct {
	Table string
	Key   string
}

func (e *IndexNeededByForeignKeyError) Error() string {
	return fmt.Sprintf(
		"key %s needed by a foreign key constraint in table %s",
		sqlescape.EscapeID(e.Key),
		sqlescape.EscapeID(e.Table),
	)
}

type ViewDependencyUnresolvedError struct {
	View                      string
	MissingReferencedEntities []string
}

func (e *ViewDependencyUnresolvedError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "view %s has unresolved/loop dependencies: ", sqlescape.EscapeID(e.View))
	for i, entity := range e.MissingReferencedEntities {
		if i > 0 {
			b.WriteString(", ")
		}
		sqlescape.WriteEscapeID(&b, entity)
	}
	return b.String()
}

type InvalidColumnReferencedInViewError struct {
	View      string
	Column    string
	Ambiguous bool
}

func (e *InvalidColumnReferencedInViewError) Error() string {
	if e.Ambiguous {
		return fmt.Sprintf("view %s references unqualified but non unique column %s", sqlescape.EscapeID(e.View), sqlescape.EscapeID(e.Column))
	}
	return fmt.Sprintf("view %s references unqualified but non-existent column %s", sqlescape.EscapeID(e.View), sqlescape.EscapeID(e.Column))
}

// InvalidViewSemanticsError is returned if the query of a view is invalid.
type InvalidViewSemanticsError struct {
	View string
	err  error
}

func (e *InvalidViewSemanticsError) Error() string {
	return fmt.Sprintf("view %s has invalid semantics: %s", sqlescape.EscapeID(e.View), e.err)
}

func (e *InvalidViewSemanticsError) Unwrap() error {
	return e.err
}

type InvalidStarExprInViewError struct {
	View string
}

func (e *InvalidStarExprInViewError) Error() string {
	return fmt.Sprintf("view %s has invalid star expression", sqlescape.EscapeID(e.View))
}

type EntityNotFoundError struct {
	Name string
}

func (e *EntityNotFoundError) Error() string {
	return fmt.Sprintf("entity %s not found", sqlescape.EscapeID(e.Name))
}

type EnumValueOrdinalChangedError struct {
	Table      string
	Column     string
	Value      string
	Ordinal    int
	NewOrdinal int
}

func (e *EnumValueOrdinalChangedError) Error() string {
	return fmt.Sprintf("ordinal of %s changed in enum or set column %s.%s, from %d to %d", e.Value, sqlescape.EscapeID(e.Table), sqlescape.EscapeID(e.Column), e.Ordinal, e.NewOrdinal)
}

type UnknownColumnCharsetCollationError struct {
	Column  string
	Charset string
}

func (e *UnknownColumnCharsetCollationError) Error() string {
	return fmt.Sprintf("unable to determine collation for column %s with charset %q", sqlescape.EscapeID(e.Column), e.Charset)
}

type UnknownColumnCollationCharsetError struct {
	Column    string
	Collation string
}

func (e *UnknownColumnCollationCharsetError) Error() string {
	return fmt.Sprintf("unable to determine charset for column %s with collation %q", sqlescape.EscapeID(e.Column), e.Collation)
}

type MismatchedColumnCharsetCollationError struct {
	Column    string
	Charset   string
	Collation string
}

func (e *MismatchedColumnCharsetCollationError) Error() string {
	return fmt.Sprintf("charset %q and collation %q do not match for column %s", e.Charset, e.Collation, sqlescape.EscapeID(e.Column))
}

type SubsequentDiffRejectedError struct {
	Table string
	Diffs []EntityDiff
}

func (e *SubsequentDiffRejectedError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "multiple changes not allowed on table %s. Found:", sqlescape.EscapeID(e.Table))
	for _, d := range e.Diffs {
		b.WriteString("\n")
		b.WriteString(d.CanonicalStatementString())
	}
	return b.String()
}

// PartitionSpecNonExclusiveError is returned when a partition spec change is found alongside other changes.
// for example, in MySQL it is invalid to both DROP PARTITION (a partition spec change) and ADD COLUMN
// in the same ALTER TABLE statement. In fact, even two partition spec changes in the same ALTER TABLE
// statement are not allowed.
// This error should never be encountered in normal circumstances, because:
// - `sqlparser` should not allow such statements to be parsed.
// - schemadiff's `Diff()` function will never generate a single `ALTER TABLE` statement with such multiple changes.
// The error is used for integrity checks only, and should be considered a bug if encountered.
type PartitionSpecNonExclusiveError struct {
	Table                string
	PartitionSpec        *sqlparser.PartitionSpec
	ConflictingStatement string
}

func (e *PartitionSpecNonExclusiveError) Error() string {
	return fmt.Sprintf("ALTER TABLE on %s, may only have a single partition spec change, and other changes are not allowed. Found spec: %s; and change: %s", sqlescape.EscapeID(e.Table), sqlparser.CanonicalString(e.PartitionSpec), e.ConflictingStatement)
}

type NonDeterministicDefaultError struct {
	Table    string
	Column   string
	Function string
}

func (e *NonDeterministicDefaultError) Error() string {
	return fmt.Sprintf("column %s.%s default value uses non-deterministic function: %s", sqlescape.EscapeID(e.Table), sqlescape.EscapeID(e.Column), e.Function)
}

type DuplicateCheckConstraintNameError struct {
	Table      string
	Constraint string
}

func (e *DuplicateCheckConstraintNameError) Error() string {
	return fmt.Sprintf("duplicate check constraint name %s in table %s", sqlescape.EscapeID(e.Constraint), sqlescape.EscapeID(e.Table))
}

type DuplicateForeignKeyConstraintNameError struct {
	Table      string
	Constraint string
}

func (e *DuplicateForeignKeyConstraintNameError) Error() string {
	return fmt.Sprintf("duplicate foreign key constraint name %s in table %s", sqlescape.EscapeID(e.Constraint), sqlescape.EscapeID(e.Table))
}
