/*
Copyright 2025 The Vitess Authors.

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

package predicates

import (
	"vitess.io/vitess/go/vt/vterrors"

	"vitess.io/vitess/go/vt/sqlparser"
)

type (
	// Tracker is used to track expressions in join predicates and their IDs.
	// It is used to update predicates after being pushed down when the
	// join they belong to changes - like being pushed under a route
	Tracker struct {
		lastID      ID
		expressions map[ID]sqlparser.Expr

		// copies holds the predicates that were pushed into the sources of a UNION,
		// where each source keeps its own copy that cannot be restored to column form.
		copies map[ID][]ID
	}

	// ID is a unique key that references the current expression a join predicate represents.
	ID int
)

func NewTracker() *Tracker {
	return &Tracker{
		expressions: make(map[ID]sqlparser.Expr),
		copies:      make(map[ID][]ID),
	}
}

func (t *Tracker) NewJoinPredicate(org sqlparser.Expr) *JoinPredicate {
	nextID := t.nextID()
	t.expressions[nextID] = org
	return &JoinPredicate{
		ID:      nextID,
		tracker: t,
	}
}

// NewCopy creates a new JoinPredicate for one source of a UNION and records it as a copy of the parent.
func (t *Tracker) NewCopy(parent *JoinPredicate) *JoinPredicate {
	jp := t.NewJoinPredicate(parent.Current())
	t.copies[parent.ID] = append(t.copies[parent.ID], jp.ID)
	return jp
}

// HasCopies reports whether the predicate was pushed into the sources of a UNION.
func (t *Tracker) HasCopies(id ID) bool {
	return len(t.copies[id]) > 0
}

// Copies returns the copies of the predicate, including the copies that a nested UNION made of them.
func (t *Tracker) Copies(id ID) []ID {
	ids := make([]ID, 0, len(t.copies[id]))
	for _, copied := range t.copies[id] {
		ids = append(ids, copied)
		ids = append(ids, t.Copies(copied)...)
	}
	return ids
}

func (t *Tracker) nextID() ID {
	id := t.lastID
	t.lastID++
	return id
}

func (t *Tracker) Set(id ID, expr sqlparser.Expr) {
	t.expressions[id] = expr
}

func (t *Tracker) Get(id ID) (sqlparser.Expr, error) {
	expr, found := t.expressions[id]
	if !found {
		return nil, vterrors.VT13001("expression not found")
	}
	return expr, nil
}

func (t *Tracker) Skip(id ID) {
	t.expressions[id] = nil
}
