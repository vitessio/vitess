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

package schemadiff

import (
	"cmp"
	"context"
	"slices"

	"vitess.io/vitess/go/vt/sqlparser"
)

// diffStatus is whether a diff is applied, as far as it matters.
type diffStatus uint8

const (
	// diffStatusAny is for a diff that may or may not be applied.
	diffStatusAny diffStatus = iota

	// diffStatusPending is for a diff that is yet to be applied.
	diffStatusPending

	// diffStatusApplied is for a diff that is applied.
	diffStatusApplied
)

// diffStatuses has the status of each diff, by index. A conflict is a combination of statuses that no order can have.
type diffStatuses []diffStatus

// appliesTo reports whether the conflict exists given the current statuses.
func (c diffStatuses) appliesTo(current diffStatuses) bool {
	for i, status := range c {
		if status != diffStatusAny && status != current[i] {
			return false
		}
	}
	return true
}

// merge adds the statuses of another conflict to this one. Both must apply to the same current statuses.
func (c diffStatuses) merge(other diffStatuses) {
	for i, status := range other {
		if status != diffStatusAny {
			c[i] = status
		}
	}
}

// with returns the statuses with those of the given diffs replaced.
func (c diffStatuses) with(status diffStatus, diffs []int) diffStatuses {
	c = slices.Clone(c)
	for _, i := range diffs {
		c[i] = status
	}
	return c
}

// has reports whether any of the given diffs have the given status.
func (c diffStatuses) has(status diffStatus, diffs []int) bool {
	return slices.ContainsFunc(diffs, func(i int) bool { return c[i] == status })
}

// all returns the diffs that have the given status.
func (c diffStatuses) all(status diffStatus) (diffs []int) {
	for i := range c {
		if c[i] == status {
			diffs = append(diffs, i)
		}
	}
	return diffs
}

// compareConflicts orders conflicts by their number of applied diffs, and then of pending diffs.
func compareConflicts(a, b diffStatuses) int {
	return cmp.Or(
		cmp.Compare(len(a.all(diffStatusApplied)), len(b.all(diffStatusApplied))),
		cmp.Compare(len(a.all(diffStatusPending)), len(b.all(diffStatusPending))),
	)
}

// foreignKeyRelaxation is the extent to which foreign keys may be invalid right after applying a diff.
type foreignKeyRelaxation int

const (
	// foreignKeyRelaxationNone requires foreign keys to be valid.
	foreignKeyRelaxationNone foreignKeyRelaxation = iota

	// foreignKeyRelaxationLoop allows for invalid foreign keys partway through a foreign key loop.
	foreignKeyRelaxationLoop

	// foreignKeyRelaxationExisting allows for invalid foreign keys, except those that an ALTER TABLE adds.
	foreignKeyRelaxationExisting

	// foreignKeyRelaxationAll allows for invalid foreign keys.
	foreignKeyRelaxationAll
)

// diffStep is one or more diffs to apply in succession.
type diffStep struct {
	diffs []int

	// scope are the diffs whose status determines which diffs are in the step.
	scope []int

	// invalid allows for invalid foreign keys after the step, not just between its diffs.
	invalid bool
}

// diffOrderSearch looks for an order that keeps the schema valid after each diff.
//
// It applies diffs until it gets stuck, determines which diffs conflict, and goes back to the last applied one of these. If
// none of them are applied then no order avoids the conflict, so it relaxes the requirements and starts over.
type diffOrderSearch struct {
	schema *Schema
	hints  *DiffHints

	// diffs are the diffs to order, by order of preference. They don't include subsequent diffs of the same table.
	diffs []EntityDiff

	// sequences has, for each diff, the diff itself and the subsequent diffs of the same table.
	sequences [][]EntityDiff

	// changes has the diffs that change, create or drop the entity with the given name.
	changes map[string][]int

	// loops has, for each diff, the CREATE TABLE or DROP TABLE diffs in the same foreign key loop, including itself.
	loops [][]int

	// invalidSource indicates that the schema has invalid foreign keys to begin with.
	invalidSource bool

	// foreignKeys is the extent to which each diff may leave foreign keys invalid.
	foreignKeys []foreignKeyRelaxation

	// failures has, for each diff, the last reason for which it could not be applied with valid foreign keys.
	failures []diffStatuses
}

// newDiffOrderSearch returns a search for the order in which to apply the given diffs to the given schema.
func newDiffOrderSearch(schema *Schema, diffs []EntityDiff, hints *DiffHints) *diffOrderSearch {
	var sequences [][]EntityDiff
	altered := make(map[string]int)
	for _, diff := range diffs {
		_, isAlter := diff.(*AlterTableEntityDiff)
		if i, ok := altered[diff.EntityName()]; ok && isAlter {
			sequences[i] = append(sequences[i], diff)
			continue
		}
		if isAlter {
			altered[diff.EntityName()] = len(sequences)
		}
		sequences = append(sequences, []EntityDiff{diff})
	}
	first := make([]EntityDiff, 0, len(sequences))
	changes := make(map[string][]int)
	for i, sequence := range sequences {
		first = append(first, sequence[0])
		for _, name := range changedEntityNames(sequence[0]) {
			changes[name] = append(changes[name], i)
		}
	}
	_, sourceErr := schema.Apply(nil)
	return &diffOrderSearch{
		schema:        schema,
		hints:         hints,
		diffs:         first,
		sequences:     sequences,
		changes:       changes,
		loops:         foreignKeyLoops(first),
		invalidSource: sourceErr != nil,
		foreignKeys:   make([]foreignKeyRelaxation, len(first)),
		failures:      make([]diffStatuses, len(first)),
	}
}

// run returns the diffs in order, or the ones that conflict if there's no order.
func (s *diffOrderSearch) run(ctx context.Context) (ordered []EntityDiff, conflicting []EntityDiff, err error) {
	for {
		order, conflicts, err := s.search(ctx)
		if err != nil {
			return nil, nil, err
		}
		if len(conflicts) == 0 {
			return s.diffsAt(order), nil, nil
		}
		var unavoidable []int
		for _, conflict := range conflicts {
			if diffs := conflict.all(diffStatusPending); !s.relax(diffs) {
				unavoidable = append(unavoidable, diffs...)
			}
		}
		if len(unavoidable) > 0 {
			return nil, s.diffsAt(unavoidable), nil
		}
	}
}

// diffsAt returns the diffs with the given indexes, including subsequent ones.
func (s *diffOrderSearch) diffsAt(indexes []int) []EntityDiff {
	diffs := make([]EntityDiff, 0, len(indexes))
	for _, i := range indexes {
		diffs = append(diffs, s.sequences[i]...)
	}
	return diffs
}

// relax eases the requirements for the given diffs by one level, and reports whether it was able to.
func (s *diffOrderSearch) relax(diffs []int) bool {
	limit := foreignKeyRelaxationNone
	switch s.hints.ForeignKeyCheckStrategy {
	case ForeignKeyCheckStrategyCreateTableFirst:
		limit = foreignKeyRelaxationLoop
	case ForeignKeyCheckStrategyIgnore:
		limit = foreignKeyRelaxationAll
	}
	level := limit
	for _, i := range diffs {
		level = min(level, s.foreignKeys[i])
	}
	if level == limit {
		return false
	}
	for _, i := range diffs {
		s.foreignKeys[i] = max(s.foreignKeys[i], level+1)
	}
	return true
}

// search returns the diffs in order, or the conflicts due to which there's no order.
func (s *diffOrderSearch) search(ctx context.Context) (order []int, conflicts []diffStatuses, err error) {
	schema := s.schema
	current := slices.Repeat(diffStatuses{diffStatusPending}, len(s.diffs))
	var known []diffStatuses
	var taken []diffStep
	for slices.Contains(current, diffStatusPending) {
		steps := s.steps(current)
		reasons := make([]diffStatuses, 0, len(steps))
		for _, step := range steps {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			result, reason := s.apply(schema, current, step, known)
			if reason == nil {
				schema, current, taken = result, current.with(diffStatusApplied, step.diffs), append(taken, step)
				break
			}
			reasons = append(reasons, reason)
		}
		if len(reasons) < len(steps) {
			continue
		}

		conflicts := deadEndConflicts(steps, reasons)
		if !slices.Contains(conflicts[0], diffStatusApplied) {
			return nil, conflicts, nil
		}
		known = append(known, conflicts[0])
		for conflicts[0].appliesTo(current) {
			current = current.with(diffStatusPending, taken[len(taken)-1].diffs)
			taken = taken[:len(taken)-1]
		}
		schema = s.schema.copy()
		if err := schema.applyDiffs(s.diffsAt(appliedDiffs(taken))); err != nil {
			return nil, nil, err
		}
	}
	return appliedDiffs(taken), nil, nil
}

// appliedDiffs returns the diffs in the given steps, in order.
func appliedDiffs(steps []diffStep) (diffs []int) {
	for _, step := range steps {
		diffs = append(diffs, step.diffs...)
	}
	return diffs
}

// failureReason returns the statuses before the step that account for its failure or a conflict after it.
func (step diffStep) failureReason(current, conflict diffStatuses) diffStatuses {
	reason := make(diffStatuses, len(current))
	copy(reason, conflict)
	for _, i := range slices.Concat(step.diffs, step.scope) {
		reason[i] = current[i]
	}
	return reason
}

// deadEndConflicts returns the conflicts due to which none of the steps are possible, the smallest first.
// If there are several, none of them have applied diffs, and they have no pending diffs in common.
func deadEndConflicts(steps []diffStep, reasons []diffStatuses) (conflicts []diffStatuses) {
	candidates := make([]diffStatuses, 0, len(steps))
	for _, reason := range reasons {
		candidates = append(candidates, expandConflict(steps, reasons, reason))
	}
	slices.SortStableFunc(candidates, compareConflicts)
	for _, candidate := range candidates {
		if slices.Contains(candidate, diffStatusApplied) {
			break
		}
		pending := candidate.all(diffStatusPending)
		if !slices.ContainsFunc(conflicts, func(conflict diffStatuses) bool { return conflict.has(diffStatusPending, pending) }) {
			conflicts = append(conflicts, candidate)
		}
	}
	if len(conflicts) == 0 {
		return candidates[:1]
	}
	return conflicts
}

// expandConflict adds the reasons for which no step can avoid the conflict.
func expandConflict(steps []diffStep, reasons []diffStatuses, conflict diffStatuses) diffStatuses {
	conflict = slices.Clone(conflict)
	for i := 0; i < len(steps); {
		if !conflict.has(diffStatusPending, steps[i].diffs) || reasons[i].appliesTo(conflict) {
			i++
			continue
		}
		conflict.merge(reasons[i])
		i = 0
	}
	return conflict
}

// steps returns the possible steps by order of preference.
func (s *diffOrderSearch) steps(current diffStatuses) (steps []diffStep) {
	for _, i := range current.all(diffStatusPending) {
		steps = append(steps, diffStep{diffs: []int{i}})
	}
	return slices.Concat(steps, s.loopSteps(current), s.invalidSteps(steps))
}

// loopSteps returns the steps that apply a foreign key loop.
func (s *diffOrderSearch) loopSteps(current diffStatuses) (steps []diffStep) {
	var relaxed []int
	for i, relaxation := range s.foreignKeys {
		if relaxation >= foreignKeyRelaxationLoop {
			relaxed = append(relaxed, i)
		}
	}
	isApplied := func(i int) bool { return current[i] == diffStatusApplied }
	for _, i := range relaxed {
		switch s.hints.ForeignKeyCheckStrategy {
		case ForeignKeyCheckStrategyIgnore:
			if len(s.loops[i]) > 1 && !isApplied(i) {
				steps = append(steps, diffStep{diffs: slices.DeleteFunc(slices.Clone(s.loops[i]), isApplied), scope: s.loops[i]})
			}
		case ForeignKeyCheckStrategyCreateTableFirst:
			create, ok := s.diffs[i].(*CreateTableEntityDiff)
			if !ok || isApplied(i) {
				continue
			}
			var parents []int
			for _, name := range getForeignKeyParentTableNames(create.CreateTable()) {
				for _, j := range s.changes[name] {
					if i != j && slices.Contains(relaxed, j) && !slices.Contains(parents, j) {
						parents = append(parents, j)
					}
				}
			}
			for _, j := range parents {
				if !isApplied(j) {
					steps = append(steps, diffStep{diffs: []int{i, j}, scope: parents})
				}
			}
			if s.invalidSource {
				steps = append(steps, diffStep{diffs: []int{i}, invalid: true})
			}
		}
	}
	return steps
}

// invalidSteps returns the steps that may leave foreign keys invalid, those that create or drop a table first.
func (s *diffOrderSearch) invalidSteps(steps []diffStep) (invalid []diffStep) {
	for _, step := range steps {
		if s.foreignKeys[step.diffs[0]] >= foreignKeyRelaxationExisting {
			invalid = append(invalid, diffStep{diffs: step.diffs, invalid: true})
		}
	}
	priority := func(step diffStep) int {
		switch s.diffs[step.diffs[0]].(type) {
		case *CreateTableEntityDiff:
			return 0
		case *DropTableEntityDiff:
			return 1
		default:
			return 2
		}
	}
	slices.SortStableFunc(invalid, func(a, b diffStep) int { return cmp.Compare(priority(a), priority(b)) })
	return invalid
}

// apply returns the schema after the given step, or the reason for which that's impossible or leads to a known conflict.
func (s *diffOrderSearch) apply(schema *Schema, current diffStatuses, step diffStep, known []diffStatuses) (result *Schema, reason diffStatuses) {
	next := current.with(diffStatusApplied, step.diffs)
	for _, conflict := range known {
		if conflict.appliesTo(next) {
			return nil, step.failureReason(current, conflict)
		}
	}
	isStrictSingle := len(step.diffs) == 1 && !step.invalid
	if isStrictSingle {
		if failure := s.failures[step.diffs[0]]; failure != nil && failure.appliesTo(current) {
			return nil, failure
		}
	}
	for n, i := range step.diffs {
		hints := *s.hints
		hints.ForeignKeyCheckStrategy = ForeignKeyCheckStrategyStrict
		if step.invalid || n < len(step.diffs)-1 {
			hints.ForeignKeyCheckStrategy = ForeignKeyCheckStrategyIgnore
		}
		schema = schema.copy()
		reason := s.reason(schema, current, step, i, &hints)
		if reason == nil {
			continue
		}
		if isStrictSingle {
			s.failures[i] = reason
		}
		return nil, reason
	}
	return schema, nil
}

// reason applies a diff to the given schema, or returns the reason for which that's impossible.
func (s *diffOrderSearch) reason(schema *Schema, current diffStatuses, step diffStep, i int, hints *DiffHints) diffStatuses {
	forNames := func(names []string, err error) diffStatuses {
		reason := step.failureReason(current, nil)
		for _, name := range names {
			for _, i := range s.changes[name] {
				if mayAffectError(s.diffs[i], err) {
					reason[i] = current[i]
				}
			}
		}
		return reason
	}
	if err := schema.applyDiffs(s.sequences[i]); err != nil {
		return forNames(changedEntityNames(s.diffs[i]), err)
	}
	err := schema.normalize(hints)
	if err == nil && step.invalid && s.foreignKeys[step.diffs[0]] == foreignKeyRelaxationExisting {
		err = validateAddedForeignKeys(schema, s.diffs[i])
	}
	if err == nil {
		return nil
	}
	var reasons []diffStatuses
	for _, err := range splitErrors(err) {
		if names, ok := invalidEntityNames(schema, err); ok {
			reasons = append(reasons, forNames(names, err))
		} else {
			reasons = append(reasons, slices.Clone(current))
		}
	}
	return slices.MinFunc(reasons, compareConflicts)
}

// validateAddedForeignKeys returns an error if the diff is an ALTER TABLE that adds a reference to a missing table.
func validateAddedForeignKeys(schema *Schema, diff EntityDiff) error {
	alter, ok := diff.(*AlterTableEntityDiff)
	if !ok {
		return nil
	}
	existing := getForeignKeyParentTableNames(alter.from.CreateTable)
	for _, name := range getForeignKeyParentTableNames(alter.to.CreateTable) {
		if schema.Entity(name) == nil && !slices.Contains(existing, name) {
			return &ForeignKeyNonexistentReferencedTableError{Table: diff.EntityName(), ReferencedTable: name}
		}
	}
	return nil
}

// splitErrors returns the errors that were joined into the given one.
func splitErrors(err error) (errs []error) {
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok {
		return []error{err}
	}
	for _, err := range joined.Unwrap() {
		errs = append(errs, splitErrors(err)...)
	}
	return errs
}

// invalidEntityNames returns the entities of which at least one has to change to resolve the error, if known.
func invalidEntityNames(schema *Schema, err error) (names []string, ok bool) {
	switch err := err.(type) {
	case *ApplyDuplicateEntityError:
		return []string{err.Entity}, true
	case *ForeignKeyNonexistentReferencedTableError:
		return []string{err.Table, err.ReferencedTable}, true
	case *ForeignKeyReferencesViewError:
		return []string{err.Table, err.ReferencedView}, true
	case *InvalidColumnInForeignKeyConstraintError:
		return []string{err.Table}, true
	case *InvalidReferencedColumnInForeignKeyConstraintError:
		return []string{err.Table, err.ReferencedTable}, true
	case *ForeignKeyColumnTypeMismatchError:
		return []string{err.Table, err.ReferencedTable}, true
	case *MissingForeignKeyReferencedIndexError:
		return []string{err.Table, err.ReferencedTable}, true
	case *DuplicateForeignKeyConstraintNameError:
		return constraintTableNames(schema, err.Constraint), true
	case *DuplicateCheckConstraintNameError:
		return constraintTableNames(schema, err.Constraint), true
	case *ViewDependencyUnresolvedError:
		for _, name := range err.MissingReferencedEntities {
			if schema.Entity(name) == nil {
				return []string{err.View, name}, true
			}
		}
		return viewSourceNames(schema, err.View), true
	case *InvalidColumnReferencedInViewError:
		return viewSourceNames(schema, err.View), true
	case *InvalidStarExprInViewError:
		return viewSourceNames(schema, err.View), true
	case *InvalidViewSemanticsError:
		return viewSourceNames(schema, err.View), true
	}
	return nil, false
}

// mayAffectError reports whether applying the diff can cause or resolve the error, given that it changes an entity involved.
func mayAffectError(diff EntityDiff, err error) bool {
	columnErr, ok := err.(*InvalidColumnReferencedInViewError)
	if !ok {
		return true
	}
	alter, ok := diff.(*AlterTableEntityDiff)
	if !ok {
		return true
	}
	hasColumn := func(table *CreateTableEntity) bool {
		return slices.ContainsFunc(table.TableSpec.Columns, func(c *sqlparser.ColumnDefinition) bool {
			return c.Name.EqualString(columnErr.Column)
		})
	}
	return hasColumn(alter.from) != hasColumn(alter.to)
}

// constraintTableNames returns the names of the tables that have a constraint with the given name.
func constraintTableNames(schema *Schema, constraint string) (names []string) {
	for _, table := range schema.Tables() {
		if slices.ContainsFunc(table.TableSpec.Constraints, func(c *sqlparser.ConstraintDefinition) bool {
			return c.Name.String() == constraint
		}) {
			names = append(names, table.Name())
		}
	}
	return names
}

// viewSourceNames returns the names of the view and of all that it directly or indirectly reads from.
func viewSourceNames(schema *Schema, view string) []string {
	names := []string{view}
	for i := 0; i < len(names); i++ {
		if view := schema.View(names[i]); view != nil {
			sources, _ := getViewDependentTableNames(view.CreateView)
			for _, source := range sources {
				if !slices.Contains(names, source) {
					names = append(names, source)
				}
			}
		}
	}
	return names
}

// changedEntityNames returns the names of the entities that the diff changes, creates or drops.
func changedEntityNames(diff EntityDiff) []string {
	if rename, ok := diff.(*RenameTableEntityDiff); ok {
		return []string{rename.from.Name(), rename.to.Name()}
	}
	return []string{diff.EntityName()}
}

// foreignKeyLoops returns, for each diff, the CREATE TABLE or DROP TABLE diffs in the same foreign key loop, including itself.
func foreignKeyLoops(diffs []EntityDiff) [][]int {
	created, dropped := make(map[string]int), make(map[string]int)
	parents := make([][]int, len(diffs))
	for i, diff := range diffs {
		switch diff := diff.(type) {
		case *CreateTableEntityDiff:
			created[diff.EntityName()] = i
		case *DropTableEntityDiff:
			dropped[diff.EntityName()] = i
		}
	}
	addParents := func(i int, table *sqlparser.CreateTable, tables map[string]int) {
		for _, name := range getForeignKeyParentTableNames(table) {
			if parent, ok := tables[name]; ok {
				parents[i] = append(parents[i], parent)
			}
		}
	}
	for i, diff := range diffs {
		switch diff := diff.(type) {
		case *CreateTableEntityDiff:
			addParents(i, diff.CreateTable(), created)
		case *DropTableEntityDiff:
			addParents(i, diff.from.CreateTable, dropped)
		}
	}
	ancestors := make([]map[int]bool, len(diffs))
	for i := range diffs {
		ancestors[i] = make(map[int]bool)
		for queue := slices.Clone(parents[i]); len(queue) > 0; queue = queue[1:] {
			if !ancestors[i][queue[0]] {
				ancestors[i][queue[0]] = true
				queue = append(queue, parents[queue[0]]...)
			}
		}
	}
	loops := make([][]int, len(diffs))
	for i := range diffs {
		for j := range diffs {
			if i == j || ancestors[i][j] && ancestors[j][i] {
				loops[i] = append(loops[i], j)
			}
		}
	}
	return loops
}
