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

func TestReferenceLeftJoinInsertSelectMatchesMySQL(t *testing.T) {
	conn, closeConn := start(t)
	t.Cleanup(closeConn)
	mysqlParams, closeMySQL, err := utils.NewMySQL(clusterInstance, shardedKeyspaceName, shardedSQLSchema, `
		CREATE TABLE zip_detail (id BIGINT NOT NULL PRIMARY KEY, zip_id BIGINT NOT NULL);
		CREATE TABLE zip (id BIGINT NOT NULL PRIMARY KEY, code5 INT NOT NULL);
		INSERT INTO zip_detail (id, zip_id) VALUES (1, 1), (2, 2);
		INSERT INTO delivery_failure (id, zip_detail_id) VALUES (1, 1), (2, 2), (3, 3);`)
	require.NoError(t, err)
	t.Cleanup(closeMySQL)
	mysqlConn, err := mysql.Connect(t.Context(), &mysqlParams)
	require.NoError(t, err)
	t.Cleanup(mysqlConn.Close)

	// zip is a writable table in the unsharded keyspace. The primary key
	// detects replication duplicates, and -1 represents a NULL match for
	// the preserved reference row because zip.code5 itself is NOT NULL.
	const vtInsert = `INSERT INTO uks.zip (id, code5)
		SELECT zd.id + 100000, COALESCE(df.id, -1)
		FROM sks.zip_detail AS zd
		LEFT JOIN (sks.delivery_failure AS df
			JOIN sks.delivery_failure AS other ON other.id = df.id AND df.id != 2)
			ON df.zip_detail_id = zd.id
		WHERE zd.id IN (1, 2)`
	const mysqlInsert = `INSERT INTO zip (id, code5)
		SELECT zd.id + 100000, COALESCE(df.id, -1)
		FROM zip_detail AS zd
		LEFT JOIN (delivery_failure AS df
			JOIN delivery_failure AS other ON other.id = df.id AND df.id != 2)
			ON df.zip_detail_id = zd.id
		WHERE zd.id IN (1, 2)`

	const targetRows = "SELECT id, code5 FROM zip WHERE id IN (100001, 100002) ORDER BY id"
	utils.Exec(t, conn, "USE uks")
	utils.AssertMatchesCompareMySQL(t, conn, mysqlConn, targetRows, "[]")
	t.Cleanup(func() { utils.Exec(t, conn, "DELETE FROM uks.zip WHERE id IN (100001, 100002)") })
	require.EqualValues(t, 2, utils.Exec(t, mysqlConn, mysqlInsert).RowsAffected)
	require.EqualValues(t, 2, utils.Exec(t, conn, vtInsert).RowsAffected)
	utils.AssertMatchesCompareMySQL(t, conn, mysqlConn, targetRows, "[[INT64(100001) INT32(1)] [INT64(100002) INT32(-1)]]")
}
