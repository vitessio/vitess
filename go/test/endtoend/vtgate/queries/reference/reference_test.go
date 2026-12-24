/*
Copyright 2022 The Vitess Authors.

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

package reference

import (
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/test/endtoend/utils"
)

func start(t *testing.T) (*mysql.Conn, func()) {
	ctx := t.Context()
	vtConn, err := mysql.Connect(ctx, &vtParams)
	require.NoError(t, err)

	return vtConn, func() {
		vtConn.Close()
	}
}

// TestReferenceUnionQuery tests that a union of a reference table with a sharded table returns the
// reference rows when it is merged through the copy in the sharded keyspace. It runs before
// TestReferenceRouting changes the source, so the source and its copy still hold the same rows.
func TestReferenceUnionQuery(t *testing.T) {
	conn, closer := start(t)
	defer closer()

	// The filter keeps 2 out of the sharded branch, so only the reference branch can return it.
	utils.AssertMatchesNoOrder(t, conn,
		"select id from uks.zip_detail union select zip_detail_id from delivery_failure where zip_detail_id = 3",
		`[[INT64(1)] [INT64(2)] [INT64(3)]]`)
}

// TestGlobalReferenceRouting tests that unqualified queries for reference
// tables go to the right place.
//
// Given:
//   - Unsharded keyspace `uks` and sharded keyspace `sks`.
//   - Source table `uks.zip_detail` and a reference table `sks.zip_detail`,
//     initially with the same rows.
//   - Unsharded table `uks.zip` and sharded table `sks.delivery_failure`.
//
// When: we execute `INSERT INTO zip_detail ...`,
// Then: `zip_detail` should be routed to `uks`.
//
// When: we execute `UPDATE zip_detail ...`,
// Then: `zip_detail` should be routed to `uks`.
//
// When: we execute `SELECT ... FROM zip JOIN zip_detail ...`,
// Then: `zip_detail` should be routed to `uks`.
//
// When: we execute `SELECT ... FROM delivery_failure JOIN zip_detail ...`,
// Then: `zip_detail` should be routed to `sks`.
//
// When: we execute `DELETE FROM zip_detail ...`,
// Then: `zip_detail` should be routed to `uks`.
func TestReferenceRouting(t *testing.T) {
	conn, closer := start(t)
	defer closer()

	// Mirror only the rows supplied by this suite's TestMain, in an
	// independent plain MySQL server where a reference row exists once.
	mysqlParams, closeMySQL, err := utils.NewMySQL(clusterInstance, shardedKeyspaceName, shardedSQLSchema, `
		CREATE TABLE zip_detail (
			id BIGINT NOT NULL AUTO_INCREMENT,
			zip_id BIGINT NOT NULL,
			discontinued_at DATE,
			PRIMARY KEY(id)
		) ENGINE=InnoDB;
		INSERT INTO zip_detail(id, zip_id, discontinued_at)
		VALUES (1, 1, '2022-05-13'), (2, 2, '2022-08-15');
		INSERT INTO delivery_failure(id, zip_detail_id)
		VALUES (1, 1), (2, 2), (3, 3);`)
	require.NoError(t, err)
	t.Cleanup(closeMySQL)
	mysqlConn, err := mysql.Connect(t.Context(), &mysqlParams)
	require.NoError(t, err)
	t.Cleanup(mysqlConn.Close)

	t.Run("Reference rows are preserved once across shards", func(t *testing.T) {
		utils.AssertMatchesCompareMySQL(
			t,
			conn,
			mysqlConn,
			`SELECT zd.id, COUNT(*), COUNT(df.id)
			 FROM sks.zip_detail AS zd
			 LEFT JOIN (sks.delivery_failure AS df
			   JOIN sks.delivery_failure AS other ON other.id = df.id AND df.id != 2)
			   ON df.zip_detail_id = zd.id
			 GROUP BY zd.id ORDER BY zd.id`,
			`[[INT64(1) INT64(1) INT64(1)] [INT64(2) INT64(1) INT64(0)]]`,
		)
	})

	t.Run("Reference rows survive a nullable vindex bind", func(t *testing.T) {
		const prepareSQL = `PREPARE ref_left_join FROM '
			SELECT zd.id, df.id
			FROM sks.zip_detail AS zd
			LEFT JOIN (SELECT id, zip_detail_id FROM sks.delivery_failure WHERE id = ?) AS df
			  ON df.zip_detail_id = zd.id
			ORDER BY zd.id'`
		utils.Exec(t, conn, prepareSQL)
		t.Cleanup(func() { utils.Exec(t, conn, "DEALLOCATE PREPARE ref_left_join") })
		utils.Exec(t, mysqlConn, prepareSQL)
		t.Cleanup(func() { utils.Exec(t, mysqlConn, "DEALLOCATE PREPARE ref_left_join") })

		utils.Exec(t, conn, "SET @df_id = 1")
		utils.Exec(t, mysqlConn, "SET @df_id = 1")
		utils.AssertMatchesCompareMySQL(t, conn, mysqlConn, "EXECUTE ref_left_join USING @df_id",
			"[[INT64(1) INT64(1)] [INT64(2) NULL]]")
		utils.Exec(t, conn, "SET @df_id = NULL")
		utils.Exec(t, mysqlConn, "SET @df_id = NULL")
		utils.AssertMatchesCompareMySQL(t, conn, mysqlConn, "EXECUTE ref_left_join USING @df_id",
			"[[INT64(1) NULL] [INT64(2) NULL]]")
	})

	t.Run("Normalized reference join with a window and non-equality ON", func(t *testing.T) {
		utils.AssertMatchesCompareMySQL(t, conn, mysqlConn, `SELECT zd.id, df.id,
		  CAST(ROW_NUMBER() OVER (ORDER BY zd.id) AS SIGNED)
		  FROM sks.zip_detail AS zd
		  LEFT JOIN (SELECT id, zip_detail_id FROM sks.delivery_failure WHERE id = 2 LIMIT 2) AS df
		    ON zd.id < df.zip_detail_id
		  ORDER BY zd.id`, "[[INT64(1) INT64(2) INT64(1)] [INT64(2) NULL INT64(2)]]")
	})

	// INSERT should route an unqualified zip_detail to unsharded keyspace.
	utils.Exec(t, conn, "INSERT INTO zip_detail(id, zip_id, discontinued_at) VALUES(3, 1, DATE('2022-12-03'))")
	// Verify with qualified zip_detail queries to each keyspace. The unsharded
	// keyspace should have an extra row.
	utils.AssertMatches(
		t,
		conn,
		"SELECT COUNT(zd.id) FROM "+unshardedKeyspaceName+".zip_detail zd WHERE id = 3",
		`[[INT64(1)]]`,
	)
	utils.AssertMatches(
		t,
		conn,
		"SELECT COUNT(zd.id) FROM "+shardedKeyspaceName+".zip_detail zd WHERE id = 3",
		`[[INT64(0)]]`,
	)

	t.Run("Complex reference query", func(t *testing.T) {
		// Verify a complex query using reference tables with a left join having a derived table with an order by clause works as intended.
		utils.AssertMatches(
			t,
			conn,
			`SELECT t.id FROM (
						SELECT zd.id, zd.zip_id
						FROM `+shardedKeyspaceName+`.zip_detail AS zd
						WHERE zd.id IN (2)
						ORDER BY zd.discontinued_at
						LIMIT 1
				) AS t
				LEFT JOIN `+shardedKeyspaceName+`.zip_detail AS t0 ON t.zip_id = t0.zip_id
				ORDER BY t.id`,
			`[[INT64(2)]]`,
		)
	})

	// UPDATE should route an unqualified zip_detail to unsharded keyspace.
	utils.Exec(t, conn,
		"UPDATE zip_detail SET discontinued_at = NULL WHERE id = 2")
	// Verify with qualified zip_detail queries to each keyspace. The unsharded
	// keyspace should have a matching row, but not the sharded keyspace.
	utils.AssertMatches(
		t,
		conn,
		"SELECT COUNT(id) FROM "+unshardedKeyspaceName+".zip_detail WHERE discontinued_at IS NULL",
		`[[INT64(1)]]`,
	)
	utils.AssertMatches(
		t,
		conn,
		"SELECT COUNT(id) FROM "+shardedKeyspaceName+".zip_detail WHERE discontinued_at IS NULL",
		`[[INT64(0)]]`,
	)

	// SELECT a table in unsharded keyspace and JOIN unqualified zip_detail.
	utils.AssertMatches(
		t,
		conn,
		"SELECT COUNT(zd.id) FROM zip z JOIN zip_detail zd ON z.id = zd.zip_id WHERE zd.id = 3",
		`[[INT64(1)]]`,
	)

	// SELECT a table in sharded keyspace and JOIN unqualified zip_detail.
	// Use gen4 planner to avoid errors from gen3 planner.
	utils.AssertMatches(
		t,
		conn,
		`SELECT COUNT(zd.id)
		 FROM delivery_failure df
		 JOIN zip_detail zd ON zd.id = df.zip_detail_id WHERE zd.id = 3`,
		`[[INT64(0)]]`,
	)

	// DELETE should route an unqualified zip_detail to unsharded keyspace.
	utils.Exec(t, conn, "DELETE FROM zip_detail")
	// Verify with qualified zip_detail queries to each keyspace. The unsharded
	// keyspace should not have any rows; the sharded keyspace should.
	utils.AssertMatches(
		t,
		conn,
		"SELECT COUNT(id) FROM "+unshardedKeyspaceName+".zip_detail",
		`[[INT64(0)]]`,
	)
	utils.AssertMatches(
		t,
		conn,
		"SELECT COUNT(id) FROM "+shardedKeyspaceName+".zip_detail",
		`[[INT64(2)]]`,
	)
}

// TestMultiReferenceQuery tests that a query with multiple references with unsharded keyspace and sharded keyspace works with join.
func TestMultiReferenceQuery(t *testing.T) {
	conn, closer := start(t)
	defer closer()

	query := `select 1
		 from delivery_failure df1
		 	join delivery_failure df2 on df1.id = df2.id
		 	join uks.zip_detail zd1 on df1.zip_detail_id = zd1.zip_id
		 	join uks.zip_detail zd2 on zd1.zip_id = zd2.zip_id`

	utils.Exec(t, conn, query)
}

func TestDMLReferenceUsingShardedKS(t *testing.T) {
	conn, closer := start(t)
	defer closer()

	utils.Exec(t, conn, "use sks")
	utils.Exec(t, conn, "update zip_detail set zip_id = 1 where id = 1")
}
