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
	"context"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/replication"
	"vitess.io/vitess/go/sqltypes"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/vstreamer"
)

// seedSessionQueries make a seed connection read values the way row images
// carry them: in each column's own character set. The snapshot already reads
// TIMESTAMP values in UTC, as row images do.
var seedSessionQueries = []string{"set @@session.character_set_results = binary"}

// cascadingFKQuery finds foreign keys that let a change to another table
// change this table's rows. MySQL 8.0 and 8.4 don't binlog the changes a
// cascade makes, so such a table can't be kept from the binlog.
const cascadingFKQuery = "select constraint_name from information_schema.referential_constraints " +
	"where constraint_schema = %a and table_name = %a " +
	"and (delete_rule in ('CASCADE', 'SET NULL', 'SET DEFAULT') or update_rule in ('CASCADE', 'SET NULL', 'SET DEFAULT')) " +
	"limit 1"

// seedValue takes a consistent snapshot of the instance's table and has its
// maintainer seed a value from it. Only one seed per Config.MaxConcurrentSeeds
// runs at a time; cancelling ctx kills the seed's statements.
func (e *Engine) seedValue(ctx context.Context, in *instance) (Value, replication.Position, error) {
	select {
	case e.seedSem <- struct{}{}:
		defer func() { <-e.seedSem }()
	case <-ctx.Done():
		return nil, replication.Position{}, ctx.Err()
	}

	table := in.spec.Key().Table
	snap, err := vstreamer.StartSnapshot(ctx, e.cp, vstreamer.SnapshotOptions{
		Tables:          []string{table},
		LockWaitTimeout: e.cfg.LockWaitTimeout,
	})
	if err != nil {
		return nil, replication.Position{}, err
	}
	defer snap.Close()
	conn := snap.Conns[0]
	stop := vstreamer.KillOnDone(ctx, e.cp, conn)
	defer stop()

	if err := checkNoCascadingFK(conn, e.dbName, table); err != nil {
		return nil, replication.Position{}, err
	}
	for _, q := range seedSessionQueries {
		if _, err := conn.ExecuteFetch(q, 0, false); err != nil {
			return nil, replication.Position{}, err
		}
	}
	v, err := in.maint.Seed(ctx, in.spec, &SeedSource{Table: table, Position: snap.Position, Conn: conn})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, replication.Position{}, ctxErr
		}
		return nil, replication.Position{}, err
	}
	return v, snap.Position, nil
}

func checkNoCascadingFK(conn *mysql.Conn, dbName, table string) error {
	q, err := sqlparser.ParseAndBind(cascadingFKQuery, sqltypes.StringBindVariable(dbName), sqltypes.StringBindVariable(table))
	if err != nil {
		return err
	}
	qr, err := conn.ExecuteFetch(q, 1, false)
	if err != nil {
		return err
	}
	if len(qr.Rows) > 0 {
		return vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION,
			"table %s has a cascading foreign key (%s), whose changes the binlog doesn't carry", table, qr.Rows[0][0].ToString())
	}
	return nil
}
