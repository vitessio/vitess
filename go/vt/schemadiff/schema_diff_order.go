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
	"strings"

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

// diffStatuses has the status of each of the diffs, by index.
//
// It describes how far along we are, in which case none of them are diffStatusAny. It also describes a conflict: the
// statuses that make something impossible, no matter the status of the diffs that are diffStatusAny.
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

// compareConflicts orders conflicts by how few applied diffs, and then how few pending diffs are part of it.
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

	// foreignKeyRelaxationLoop allows for invalid foreign keys while applying the diffs of a foreign key loop. With
	// ForeignKeyCheckStrategyCreateTableFirst that's a CREATE TABLE and one other diff. With
	// ForeignKeyCheckStrategyIgnore that's any number of CREATE TABLE diffs, or of DROP TABLE diffs.
	foreignKeyRelaxationLoop

	// foreignKeyRelaxationAll allows for invalid foreign keys.
	foreignKeyRelaxationAll
)

// diffStep is one or more diffs to apply in succession.
type diffStep struct {
	diffs []int

	// scope are the diffs whose status determines which diffs are in the step.
	scope []int

	// invalid indicates that foreign keys may still be invalid after applying the diffs. They may always be invalid in
	// between the diffs.
	invalid bool

	// conflict is why the step can't be taken, if that is known without trying.
	conflict diffStatuses
}

// diffOrderResult is the outcome of a search.
type diffOrderResult struct {
	// order are the diffs in the order in which to apply them, if there are no conflicts.
	order []int

	// conflicts are each a reason for which there's no order. There's either one, or none of them have applied diffs.
	conflicts []diffStatuses
}

// diffOrderSearch looks for an order in which to apply diffs, such that the schema is valid after each.
//
// It applies the first diff that it can, then the next, and so on. If none of the remaining diffs can be applied, it
// determines which diffs are in conflict with each other. It then goes back to the last applied one of these, and tries
// something else. Conflicts are remembered, so that the search doesn't run into the same one twice.
//
// No order can avoid a conflict that has no applied diffs. We then relax the requirements for the diffs in that conflict,
// if the hints allow for it, and start over.
type diffOrderSearch struct {
	schema *Schema
	hints  *DiffHints

	// diffs are the diffs to order, by order of preference.
	diffs []EntityDiff

	// changes has the diffs that change, create or drop the entity with the given name.
	changes map[string][]int

	// previous has, for each diff, the ALTER TABLE diff of the same table that it has to come after, or -1 if there's none.
	previous []int

	// selectAllSources has, for each diff, the other diffs that change an entity from which it selects all columns.
	selectAllSources [][]int

	// loops has, for each diff, the CREATE TABLE or DROP TABLE diffs that are in the same foreign key loop, itself included.
	loops [][]int

	// invalidSource indicates that the schema has invalid foreign keys to begin with.
	invalidSource bool

	// foreignKeys is the extent to which each diff may leave foreign keys invalid.
	foreignKeys []foreignKeyRelaxation

	// ignoreSelectAll indicates for each diff whether it may precede its selectAllSources.
	ignoreSelectAll []bool

	// conflicts are the reasons found so far for which the pending diffs can't be applied.
	conflicts []diffStatuses

	// failures has, for each diff, the last reason for which it could not be applied with valid foreign keys.
	failures []diffStatuses

	// applied are the diffs that latest has, in the order in which they were applied.
	applied []int

	// latest is the schema that the search is at. The search only has this one, because a schema for each of the applied
	// diffs takes up too much memory.
	latest *Schema
}

// newDiffOrderSearch returns a search for the order in which to apply the given diffs to the given schema.
func newDiffOrderSearch(schema *Schema, diffs []EntityDiff, hints *DiffHints) *diffOrderSearch {
	s := &diffOrderSearch{
		schema:           schema,
		hints:            hints,
		diffs:            diffs,
		changes:          make(map[string][]int),
		previous:         slices.Repeat([]int{-1}, len(diffs)),
		selectAllSources: make([][]int, len(diffs)),
		loops:            foreignKeyLoops(diffs),
		invalidSource:    !schema.isStrictlyValidAfter(nil, hints),
		foreignKeys:      make([]foreignKeyRelaxation, len(diffs)),
		ignoreSelectAll:  make([]bool, len(diffs)),
		failures:         make([]diffStatuses, len(diffs)),
		latest:           schema,
	}
	altered := make(map[string]int)
	for i, diff := range diffs {
		for _, name := range changedEntityNames(diff) {
			s.changes[name] = append(s.changes[name], i)
		}
		if _, ok := diff.(*AlterTableEntityDiff); ok {
			if previous, ok := altered[diff.EntityName()]; ok {
				s.previous[i] = previous
			}
			altered[diff.EntityName()] = i
		}
	}
	for i, diff := range diffs {
		for _, name := range selectAllSourceNames(diff) {
			s.selectAllSources[i] = append(s.selectAllSources[i], s.changes[name]...)
		}
	}
	return s
}

// run returns the diffs in an order in which they can be applied. If there's no such order it returns diffs that are in
// conflict with each other.
func (s *diffOrderSearch) run(ctx context.Context) (ordered []EntityDiff, conflicting []EntityDiff, err error) {
	pending := slices.Repeat(diffStatuses{diffStatusPending}, len(s.diffs))
	for {
		result, err := s.search(ctx, nil, pending)
		if err != nil {
			return nil, nil, err
		}
		if len(result.conflicts) == 0 {
			return s.diffsAt(result.order), nil, nil
		}
		for _, conflict := range result.conflicts {
			if diffs := conflict.all(diffStatusPending); !s.relax(diffs) {
				return nil, s.diffsAt(diffs), nil
			}
		}
		s.conflicts = nil
	}
}

// diffsAt returns the diffs with the given indexes.
func (s *diffOrderSearch) diffsAt(indexes []int) []EntityDiff {
	diffs := make([]EntityDiff, 0, len(indexes))
	for _, i := range indexes {
		diffs = append(diffs, s.diffs[i])
	}
	return diffs
}

// relax eases the requirements for the given diffs by one level, and reports whether it was able to. The order with respect
// to selectAllSources is the first to go, because the schema is valid either way. It is reinstated once foreign keys are
// relaxed, because that may have been sufficient.
func (s *diffOrderSearch) relax(diffs []int) bool {
	relaxed := false
	for _, i := range diffs {
		if len(s.selectAllSources[i]) > 0 && !s.ignoreSelectAll[i] {
			s.ignoreSelectAll[i] = true
			relaxed = true
		}
	}
	if relaxed {
		return true
	}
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
	clear(s.ignoreSelectAll)
	return true
}

// search looks for an order in which to apply the pending diffs, once the others are applied in the given order.
func (s *diffOrderSearch) search(ctx context.Context, order []int, current diffStatuses) (*diffOrderResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !slices.Contains(current, diffStatusPending) {
		return &diffOrderResult{order: order}, nil
	}
	for _, conflict := range s.conflicts {
		if conflict.appliesTo(current) {
			return &diffOrderResult{conflicts: []diffStatuses{conflict}}, nil
		}
	}

	steps := s.steps(current)
	var reasons []diffStatuses
	for len(reasons) < len(steps) {
		step := steps[len(reasons)]
		reason, err := s.apply(order, current, step)
		if err != nil {
			return nil, err
		}
		if reason != nil {
			reasons = append(reasons, reason)
			continue
		}
		result, conflict, err := s.proceed(ctx, order, current, step)
		if err != nil || result != nil {
			return result, err
		}
		steps = s.steps(current)
		reasons = slices.Concat(reasons, []diffStatuses{conflict}, make([]diffStatuses, len(steps)-len(reasons)-1))
		if result, err = s.avoid(ctx, order, current, steps, reasons, conflict); err != nil || result != nil {
			return result, err
		}
		s.conflicts = append(s.conflicts, conflict)
		return &diffOrderResult{conflicts: []diffStatuses{conflict}}, nil
	}

	conflicts := deadEndConflicts(steps, reasons)
	s.conflicts = append(s.conflicts, conflicts...)
	return &diffOrderResult{conflicts: conflicts}, nil
}

// avoid looks for an order that avoids the given conflict, by taking one of the other steps that affect it. The result is nil
// if there is none, in which case the reasons for that are added to the conflict.
func (s *diffOrderSearch) avoid(
	ctx context.Context, order []int, current diffStatuses, steps []diffStep, reasons []diffStatuses, conflict diffStatuses,
) (*diffOrderResult, error) {
	for i := nextStep(steps, reasons, conflict); i >= 0; i = nextStep(steps, reasons, conflict) {
		if reasons[i] == nil {
			reason, err := s.apply(order, current, steps[i])
			if err != nil {
				return nil, err
			}
			if reason == nil {
				var result *diffOrderResult
				result, reason, err = s.proceed(ctx, order, current, steps[i])
				if err != nil || result != nil {
					return result, err
				}
			}
			reasons[i] = reason
		}
		conflict.merge(reasons[i])
	}
	return nil, nil
}

// proceed searches for the order of what remains after the given step. The result is nil if another step may still lead to
// an order, in which case it returns the reason for which this one doesn't.
func (s *diffOrderSearch) proceed(ctx context.Context, order []int, current diffStatuses, step diffStep) (
	result *diffOrderResult, reason diffStatuses, err error,
) {
	result, err = s.search(ctx, slices.Concat(order, step.diffs), current.with(diffStatusApplied, step.diffs))
	if err != nil {
		return nil, nil, err
	}
	if len(result.conflicts) == 0 || !result.conflicts[0].has(diffStatusApplied, step.diffs) {
		return result, nil, nil
	}
	reason = result.conflicts[0].with(diffStatusPending, step.diffs)
	for _, i := range step.scope {
		reason[i] = current[i]
	}
	return nil, reason, nil
}

// nextStep returns the first step that affects the conflict, but whose reason for not leading to an order is unknown or not
// part of the conflict yet. It returns -1 if there's none, which means that the conflict is complete.
func nextStep(steps []diffStep, reasons []diffStatuses, conflict diffStatuses) int {
	for i, step := range steps {
		if conflict.has(diffStatusPending, step.diffs) && (reasons[i] == nil || !reasons[i].appliesTo(conflict)) {
			return i
		}
	}
	return -1
}

// deadEndConflicts returns the conflicts that exist if none of the steps are applicable. That's all the smallest ones that
// have no applied diffs, or else the one that has the fewest.
func deadEndConflicts(steps []diffStep, reasons []diffStatuses) (conflicts []diffStatuses) {
	candidates := make([]diffStatuses, 0, len(steps))
	for _, reason := range reasons {
		conflict := slices.Clone(reason)
		for i := nextStep(steps, reasons, conflict); i >= 0; i = nextStep(steps, reasons, conflict) {
			conflict.merge(reasons[i])
		}
		candidates = append(candidates, conflict)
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

// steps returns the steps to consider given the current statuses, by order of preference: first those that keep foreign keys
// valid, then loops of foreign keys, then those that ignore selectAllSources, and finally those that may leave foreign keys
// invalid. It includes the steps that have to wait for their previous diff or selectAllSources, along with that as the conflict.
func (s *diffOrderSearch) steps(current diffStatuses) (steps []diffStep) {
	var early, late, blocked []diffStep
	for _, i := range current.all(diffStatusPending) {
		step := diffStep{diffs: []int{i}}
		source := slices.IndexFunc(s.selectAllSources[i], func(source int) bool {
			return source != i && current[source] == diffStatusPending
		})
		previous := s.previous[i]
		switch {
		case previous >= 0 && current[previous] == diffStatusPending:
			step.conflict = make(diffStatuses, len(current)).with(diffStatusPending, []int{i, previous})
			blocked = append(blocked, step)
		case source < 0:
			early = append(early, step)
		case s.ignoreSelectAll[i]:
			late = append(late, step)
		default:
			step.conflict = make(diffStatuses, len(current)).with(diffStatusPending, []int{i, s.selectAllSources[i][source]})
			blocked = append(blocked, step)
		}
	}
	return slices.Concat(early, s.loopSteps(current), late, s.invalidSteps(slices.Concat(early, late)), blocked)
}

// loopSteps returns the steps that each apply a loop of foreign keys, as far as foreignKeyRelaxationLoop allows.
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

// invalidSteps returns those of the steps for which foreignKeyRelaxationAll allows for invalid foreign keys. A table can be
// created or dropped irrespective of foreign keys, so these are preferred over altering a table.
func (s *diffOrderSearch) invalidSteps(steps []diffStep) (invalid []diffStep) {
	for _, step := range steps {
		if s.foreignKeys[step.diffs[0]] == foreignKeyRelaxationAll {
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

// apply sets latest to the schema that results from taking the given step after the diffs in the given order, or else returns
// the reason for which that's impossible.
func (s *diffOrderSearch) apply(order []int, current diffStatuses, step diffStep) (reason diffStatuses, err error) {
	if step.conflict != nil {
		return step.conflict, nil
	}
	isStrictSingle := len(step.diffs) == 1 && !step.invalid
	if isStrictSingle {
		if failure := s.failures[step.diffs[0]]; failure != nil && failure.appliesTo(current) {
			return failure, nil
		}
	}
	if err := s.moveTo(order); err != nil {
		return nil, err
	}
	schema := s.latest
	for n, i := range step.diffs {
		hints := *s.hints
		hints.ForeignKeyCheckStrategy = ForeignKeyCheckStrategyStrict
		if step.invalid || n < len(step.diffs)-1 {
			hints.ForeignKeyCheckStrategy = ForeignKeyCheckStrategyIgnore
		}
		schema = schema.copy()
		reason := s.reason(schema, current, step, s.diffs[i], &hints)
		if reason == nil {
			continue
		}
		if isStrictSingle {
			s.failures[i] = reason
		}
		return reason, nil
	}
	s.applied, s.latest = slices.Concat(order, step.diffs), schema
	return nil, nil
}

// moveTo sets latest to the schema that results from applying the given diffs in order.
func (s *diffOrderSearch) moveTo(order []int) error {
	if slices.Equal(s.applied, order) {
		return nil
	}
	schema := s.schema.copy()
	if err := schema.applyDiffs(s.diffsAt(order)); err != nil {
		return err
	}
	s.applied, s.latest = order, schema
	return nil
}

// reason applies a diff that is part of the given step to the given schema, and returns why that's impossible, if it is. If
// there are multiple reasons then it's the one that has the fewest applied diffs.
func (s *diffOrderSearch) reason(schema *Schema, current diffStatuses, step diffStep, diff EntityDiff, hints *DiffHints) diffStatuses {
	base := make(diffStatuses, len(current))
	for _, i := range slices.Concat(step.diffs, step.scope) {
		base[i] = current[i]
	}
	forNames := func(names []string) diffStatuses {
		reason := slices.Clone(base)
		for _, name := range names {
			for _, i := range s.changes[name] {
				reason[i] = current[i]
			}
		}
		return reason
	}
	if err := schema.applyDiffs([]EntityDiff{diff}); err != nil {
		return forNames(changedEntityNames(diff))
	}
	err := schema.normalize(hints)
	if err == nil {
		return nil
	}
	var reasons []diffStatuses
	for _, err := range splitErrors(err) {
		if names, ok := invalidEntityNames(schema, err); ok {
			reasons = append(reasons, forNames(names))
		} else {
			reasons = append(reasons, slices.Clone(current))
		}
	}
	return slices.MinFunc(reasons, compareConflicts)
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

// invalidEntityNames returns the names of all the entities, existent or not, that the given error with respect to the schema
// depends on. The error remains for as long as none of these change. It returns false if the entities are unknown.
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
		return viewSourceNames(schema, err.View), true
	case *InvalidColumnReferencedInViewError:
		return viewSourceNames(schema, err.View), true
	case *InvalidStarExprInViewError:
		return viewSourceNames(schema, err.View), true
	case *viewQueryError:
		return viewSourceNames(schema, err.view), true
	}
	return nil, false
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

// viewSourceNames returns the name of the view, along with those of all the entities that it directly or indirectly reads
// from, whether these exist or not.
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

// selectAllSourceNames returns the names of the entities from which a view that the diff creates or alters selects all
// columns. MySQL expands `SELECT *` when it creates the view, so later changes to these entities don't make it to the view.
func selectAllSourceNames(diff EntityDiff) (names []string) {
	var view *sqlparser.CreateView
	switch diff := diff.(type) {
	case *CreateViewEntityDiff:
		view = diff.createView
	case *AlterViewEntityDiff:
		view = diff.to.CreateView
	default:
		return nil
	}
	_, cteNames := getViewDependentTableNames(view)
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (kontinue bool, err error) {
		sel, ok := node.(*sqlparser.Select)
		if !ok {
			return true, nil
		}
		for _, expr := range sel.GetColumns() {
			star, ok := expr.(*sqlparser.StarExpr)
			if !ok {
				continue
			}
			for _, source := range directSources(sel.From) {
				name := source.Expr.(sqlparser.TableName).Name.String()
				alias := cmp.Or(source.As.String(), name)
				isSelected := star.TableName.IsEmpty() || strings.EqualFold(star.TableName.Name.String(), alias)
				if isSelected && !slices.Contains(cteNames, name) && !slices.Contains(names, name) {
					names = append(names, name)
				}
			}
		}
		return true, nil
	}, view.Select)
	return names
}

// directSources returns the tables and views in a FROM clause, not including those in subqueries.
func directSources(from []sqlparser.TableExpr) (sources []*sqlparser.AliasedTableExpr) {
	for _, expr := range from {
		switch expr := expr.(type) {
		case *sqlparser.AliasedTableExpr:
			if _, ok := expr.Expr.(sqlparser.TableName); ok {
				sources = append(sources, expr)
			}
		case *sqlparser.JoinTableExpr:
			sources = append(sources, directSources([]sqlparser.TableExpr{expr.LeftExpr, expr.RightExpr})...)
		case *sqlparser.ParenTableExpr:
			sources = append(sources, directSources(expr.Exprs)...)
		}
	}
	return sources
}

// foreignKeyLoops returns, for each CREATE TABLE diff, all the CREATE TABLE diffs that it's in a foreign key loop with,
// including itself. Likewise for DROP TABLE diffs.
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
