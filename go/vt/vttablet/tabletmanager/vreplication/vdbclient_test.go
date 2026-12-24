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
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql/capabilities"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/binlog/binlogplayer"
)

type recordingDBClient struct {
	queries []string
	failAt  map[int]error
	calls   int
}

func (r *recordingDBClient) Begin() error {
	r.queries = append(r.queries, "begin")
	return nil
}

func (r *recordingDBClient) Commit() error {
	r.queries = append(r.queries, "commit")
	return nil
}

func (r *recordingDBClient) Rollback() error {
	r.queries = append(r.queries, "rollback")
	return nil
}

func (r *recordingDBClient) Close() {}

func (r *recordingDBClient) ExecuteFetch(query string, _ int) (*sqltypes.Result, error) {
	r.calls++
	r.queries = append(r.queries, query)
	if err, ok := r.failAt[r.calls]; ok {
		delete(r.failAt, r.calls)
		return nil, err
	}
	return &sqltypes.Result{}, nil
}

func (r *recordingDBClient) ExecuteFetchMulti(query string, maxrows int) ([]*sqltypes.Result, error) {
	qr, err := r.ExecuteFetch(query, maxrows)
	if err != nil {
		return nil, err
	}
	return []*sqltypes.Result{qr}, nil
}

func (r *recordingDBClient) DBName() string { return "test" }

func (r *recordingDBClient) Connect() error { return nil }

func (r *recordingDBClient) IsClosed() bool { return false }

func (r *recordingDBClient) SetMultiStatements(bool) error { return nil }

func (r *recordingDBClient) SupportsCapability(capabilities.FlavorCapability) (bool, error) {
	return false, nil
}

func TestVDBClientRetryRestoresForeignKeyChecks(t *testing.T) {
	t.Run("restores true on retry after switching true to false", func(t *testing.T) {
		db := &recordingDBClient{
			failAt: map[int]error{
				// 1: initial SET true, 2: delete, 3: SET false, 4: update (deadlock)
				4: sqlerror.NewSQLError(sqlerror.ERLockDeadlock, sqlerror.SSLockDeadlock, "Deadlock"),
			},
		}
		vc := newVDBClient(db, binlogplayer.NewStats(), 100)

		_, err := vc.Execute("set @@session.foreign_key_checks=true")
		require.NoError(t, err)
		require.NoError(t, vc.Begin())
		_, err = vc.Execute("delete from parent where id=1")
		require.NoError(t, err)
		_, err = vc.Execute("set @@session.foreign_key_checks=false")
		require.NoError(t, err)
		_, err = vc.ExecuteWithRetry(context.Background(), "update gate set val=1 where id=2")
		require.NoError(t, err)
		require.NoError(t, vc.Commit())

		require.Equal(t, []string{
			"set @@session.foreign_key_checks=true",
			"begin",
			"delete from parent where id=1",
			"set @@session.foreign_key_checks=false",
			"update gate set val=1 where id=2",
			"rollback",
			"begin",
			"set @@session.foreign_key_checks=true",
			"delete from parent where id=1",
			"set @@session.foreign_key_checks=false",
			"update gate set val=1 where id=2",
			"commit",
		}, db.queries)
	})

	t.Run("restores false on retry after switching false to true", func(t *testing.T) {
		db := &recordingDBClient{
			failAt: map[int]error{
				4: sqlerror.NewSQLError(sqlerror.ERLockWaitTimeout, "HY000", "Lock wait timeout"),
			},
		}
		vc := newVDBClient(db, binlogplayer.NewStats(), 100)

		_, err := vc.Execute("set @@session.foreign_key_checks=false")
		require.NoError(t, err)
		require.NoError(t, vc.Begin())
		_, err = vc.Execute("delete from parent where id=1")
		require.NoError(t, err)
		_, err = vc.Execute("set @@session.foreign_key_checks=true")
		require.NoError(t, err)
		_, err = vc.ExecuteWithRetry(context.Background(), "update gate set val=1 where id=2")
		require.NoError(t, err)
		require.NoError(t, vc.Commit())

		require.Equal(t, []string{
			"set @@session.foreign_key_checks=false",
			"begin",
			"delete from parent where id=1",
			"set @@session.foreign_key_checks=true",
			"update gate set val=1 where id=2",
			"rollback",
			"begin",
			"set @@session.foreign_key_checks=false",
			"delete from parent where id=1",
			"set @@session.foreign_key_checks=true",
			"update gate set val=1 where id=2",
			"commit",
		}, db.queries)
	})

	t.Run("does not emit extra set when foreign_key_checks did not change", func(t *testing.T) {
		db := &recordingDBClient{
			failAt: map[int]error{
				2: sqlerror.NewSQLError(sqlerror.ERLockDeadlock, sqlerror.SSLockDeadlock, "Deadlock"),
			},
		}
		vc := newVDBClient(db, binlogplayer.NewStats(), 100)

		_, err := vc.Execute("set @@session.foreign_key_checks=true")
		require.NoError(t, err)
		require.NoError(t, vc.Begin())
		_, err = vc.ExecuteWithRetry(context.Background(), "update gate set val=1 where id=2")
		require.NoError(t, err)
		require.NoError(t, vc.Commit())

		require.Equal(t, []string{
			"set @@session.foreign_key_checks=true",
			"begin",
			"update gate set val=1 where id=2",
			"rollback",
			"begin",
			"update gate set val=1 where id=2",
			"commit",
		}, db.queries)
	})

	t.Run("preserves begin snapshot across multiple retries", func(t *testing.T) {
		db := &recordingDBClient{
			failAt: map[int]error{
				4: sqlerror.NewSQLError(sqlerror.ERLockDeadlock, sqlerror.SSLockDeadlock, "Deadlock 1"),
				8: sqlerror.NewSQLError(sqlerror.ERLockDeadlock, sqlerror.SSLockDeadlock, "Deadlock 2"),
			},
		}
		vc := newVDBClient(db, binlogplayer.NewStats(), 100)

		_, err := vc.Execute("set @@session.foreign_key_checks=true")
		require.NoError(t, err)
		require.NoError(t, vc.Begin())
		_, err = vc.Execute("delete from parent where id=1")
		require.NoError(t, err)
		_, err = vc.Execute("set @@session.foreign_key_checks=false")
		require.NoError(t, err)
		_, err = vc.ExecuteWithRetry(context.Background(), "update gate set val=1 where id=2")
		require.NoError(t, err)
		require.NoError(t, vc.Commit())

		require.Equal(t, []string{
			"set @@session.foreign_key_checks=true",
			"begin",
			"delete from parent where id=1",
			"set @@session.foreign_key_checks=false",
			"update gate set val=1 where id=2",
			"rollback",
			"begin",
			"set @@session.foreign_key_checks=true",
			"delete from parent where id=1",
			"set @@session.foreign_key_checks=false",
			"update gate set val=1 where id=2",
			"rollback",
			"begin",
			"set @@session.foreign_key_checks=true",
			"delete from parent where id=1",
			"set @@session.foreign_key_checks=false",
			"update gate set val=1 where id=2",
			"commit",
		}, db.queries)
	})
}
