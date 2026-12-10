/*
Copyright 2020 The Vitess Authors.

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

package wrangler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/mysqlctl/tmutils"
	tabletmanagerdatapb "vitess.io/vitess/go/vt/proto/tabletmanagerdata"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/tmclient"
)

func TestValidateSchemaShard(t *testing.T) {
	ctx := t.Context()
	sourceShards := []string{"-80", "80-"}
	targetShards := []string{"-40", "40-80", "80-c0", "c0-"}

	tme := newTestShardMigrater(ctx, t, sourceShards, targetShards)

	schm := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
			Name:              "not_in_vschema",
			Columns:           []string{"c1", "c2"},
			PrimaryKeyColumns: []string{"c1"},
			Fields:            sqltypes.MakeTestFields("c1|c2", "int64|int64"),
		}},
	}

	// This is the vschema returned by newTestShardMigrater
	schm2 := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
			{
				Name:    "t1",
				Columns: []string{"c1"},
			},
			{
				Name:    "t2",
				Columns: []string{"c1"},
			},
			{
				Name:    "t3",
				Columns: []string{"c1"},
			},
		},
	}

	for _, primary := range tme.sourcePrimaries {
		if primary.Tablet.Shard == "80-" {
			primary.FakeMysqlDaemon.Schema = schm
		} else {
			primary.FakeMysqlDaemon.Schema = schm2
		}
	}

	// Schema Checks
	err := tme.wr.ValidateSchemaShard(ctx, "ks", "-80", nil /*excludeTables*/, true /*includeViews*/, true /*includeVSchema*/)
	require.NoError(t, err)
	shouldErr := tme.wr.ValidateSchemaShard(ctx, "ks", "80-", nil /*excludeTables*/, true /*includeViews*/, true /*includeVSchema*/)
	require.Contains(t, shouldErr.Error(), "ks/80- has tables that are not in the vschema:")

	// VSchema Specific Checks
	err = tme.wr.ValidateVSchema(ctx, "ks", []string{"-80"}, nil /*excludeTables*/, true /*includeViews*/)
	require.NoError(t, err)
	shouldErr = tme.wr.ValidateVSchema(ctx, "ks", []string{"80-"}, nil /*excludeTables*/, true /*includeVoews*/)
	require.Contains(t, shouldErr.Error(), "ks/80- has tables that are not in the vschema:")
}

func TestValidateSchemaShardSemanticallyEquivalent(t *testing.T) {
	ctx := t.Context()
	tme := newTestShardMigrater(ctx, t, []string{"-80"}, []string{"80-"})

	replica := newFakeTablet(
		t,
		tme.wr,
		"cell1",
		90,
		topodatapb.TabletType_REPLICA,
		tme.tmeDB,
		TabletKeyspaceShard(t, "ks", "-80"),
	)
	replica.FakeMysqlDaemon.SetReplicationSourceInputs = append(
		replica.FakeMysqlDaemon.SetReplicationSourceInputs,
		topoproto.MysqlAddr(tme.sourcePrimaries[0].Tablet),
	)
	replica.FakeMysqlDaemon.ExpectedExecuteSuperQueryList = []string{
		"STOP REPLICA",
		"FAKE SET SOURCE",
		"START REPLICA",
	}
	replica.StartActionLoop(t, tme.wr)
	defer replica.StopActionLoop(t)

	tme.sourcePrimaries[0].FakeMysqlDaemon.Schema = &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
			Name: "t",
			Schema: "CREATE TABLE `t` (\n" +
				"  `id` varchar(10) COLLATE utf8mb4_general_ci NOT NULL,\n" +
				"  `note` varchar(20) COLLATE utf8mb4_general_ci DEFAULT NULL\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci",
			Type: tmutils.TableBaseTable,
		}},
	}

	replica.FakeMysqlDaemon.Schema = &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
			Name: "t",
			Schema: "CREATE TABLE `t` (\n" +
				"  `id` varchar(10) COLLATE utf8mb4_general_ci NOT NULL,\n" +
				"  `note` varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci DEFAULT NULL\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci",
			Type: tmutils.TableBaseTable,
		}},
	}

	err := tme.wr.ValidateSchemaShard(
		ctx,
		"ks",
		"-80",
		nil,   // excludeTables
		true,  // includeViews
		false, // includeVSchema
	)
	require.NoError(t, err)
}

func TestValidateSchemaKeyspace(t *testing.T) {
	ctx := t.Context()
	sourceShards := []string{"-80", "80-"}
	targetShards := []string{"-40", "40-80", "80-c0", "c0-"}

	tmePass := newTestShardMigrater(ctx, t, sourceShards, targetShards)
	tmeDiffs := newTestShardMigrater(ctx, t, sourceShards, targetShards)

	schm := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
			Name:              "not_in_vschema",
			Columns:           []string{"c1", "c2"},
			PrimaryKeyColumns: []string{"c1"},
			Fields:            sqltypes.MakeTestFields("c1|c2", "int64|int64"),
		}},
	}

	// This is the vschema returned by newTestShardMigrater
	sameAsVSchema := &tabletmanagerdatapb.SchemaDefinition{
		TableDefinitions: []*tabletmanagerdatapb.TableDefinition{
			{
				Name:    "t1",
				Columns: []string{"c1"},
			},
			{
				Name:    "t2",
				Columns: []string{"c1"},
			},
			{
				Name:    "t3",
				Columns: []string{"c1"},
			},
		},
	}

	for _, primary := range append(tmePass.sourcePrimaries, tmePass.targetPrimaries...) {
		primary.FakeMysqlDaemon.Schema = sameAsVSchema
	}

	for _, primary := range append(tmeDiffs.sourcePrimaries, tmeDiffs.targetPrimaries...) {
		primary.FakeMysqlDaemon.Schema = schm
	}

	// Schema Checks
	err := tmePass.wr.ValidateSchemaKeyspace(ctx, "ks", nil /*excludeTables*/, true /*includeViews*/, true /*skipNoPrimary*/, true /*includeVSchema*/)
	require.NoError(t, err)
	err = tmePass.wr.ValidateSchemaKeyspace(ctx, "ks", nil /*excludeTables*/, true /*includeViews*/, true /*skipNoPrimary*/, false /*includeVSchema*/)
	require.NoError(t, err)
	shouldErr := tmeDiffs.wr.ValidateSchemaKeyspace(ctx, "ks", nil /*excludeTables*/, true /*includeViews*/, true /*skipNoPrimary*/, true /*includeVSchema*/)
	require.Error(t, shouldErr)
}

type applySchemaRecorderTMClient struct {
	tmclient.TabletManagerClient
	applied []string
}

func (tmc *applySchemaRecorderTMClient) ApplySchema(ctx context.Context, tablet *topodatapb.Tablet, change *tmutils.SchemaChange) (*tabletmanagerdatapb.SchemaChangeResult, error) {
	tmc.applied = append(tmc.applied, change.SQL)
	return &tabletmanagerdatapb.SchemaChangeResult{}, nil
}

// TestApplySQLShardTemplateSyntax confirms that template syntax in a copied
// schema statement, which anyone able to run DDL can put there (e.g. in a
// comment), is copied literally and is never evaluated, and that it cannot
// crash the process.
func TestApplySQLShardTemplateSyntax(t *testing.T) {
	testCases := []struct {
		name    string
		sql     string
		want    string
		wantErr string
	}{
		{
			name: "template actions",
			sql:  "CREATE TABLE `{{.DatabaseName}}`.`t1` (\n  `{{.}}` int NOT NULL COMMENT '{{printf \"%c\" 39}}'\n) ENGINE=InnoDB COMMENT='{{printf \"%c\" 39}}; SELECT 1; -- '",
			want: "CREATE TABLE `vt_ks`.`t1` (\n  `{{.}}` int NOT NULL COMMENT '{{printf \"%c\" 39}}'\n) ENGINE=InnoDB COMMENT='{{printf \"%c\" 39}}; SELECT 1; -- '",
		},
		{
			name: "malformed actions",
			sql:  "CREATE TABLE `{{.DatabaseName}}`.`t1` (\n  `id` int DEFAULT '}}{{ end }}'\n) ENGINE=InnoDB COMMENT='{{'",
			want: "CREATE TABLE `vt_ks`.`t1` (\n  `id` int DEFAULT '}}{{ end }}'\n) ENGINE=InnoDB COMMENT='{{'",
		},
		{
			name:    "multiple statements",
			sql:     "CREATE TABLE `{{.DatabaseName}}`.`t1` (\n  `id` int\n) ENGINE=InnoDB COMMENT=''; SELECT 1; -- '",
			wantErr: "must be a single statement",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tmc := &applySchemaRecorderTMClient{}
			wr := New(vtenv.NewTestEnv(), logutil.NewConsoleLogger(), memorytopo.NewServer(t.Context(), "cell1"), tmc)
			tablet := &topo.TabletInfo{Tablet: &topodatapb.Tablet{Keyspace: "ks", Shard: "0"}}
			err := wr.applySQLShard(t.Context(), tablet, tc.sql)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
				require.Empty(t, tmc.applied)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []string{tc.want}, tmc.applied)
		})
	}
}

type copySchemaTMClient struct {
	applySchemaRecorderTMClient
	schemas map[uint32]*tabletmanagerdatapb.SchemaDefinition
}

func (tmc *copySchemaTMClient) GetSchema(ctx context.Context, tablet *topodatapb.Tablet, request *tabletmanagerdatapb.GetSchemaRequest) (*tabletmanagerdatapb.SchemaDefinition, error) {
	return tmc.schemas[tablet.Alias.Uid], nil
}

// TestCopySchemaShardRefusedDefinition confirms that CopySchemaShard refuses
// a copied table definition that is more than one statement without applying
// it, and reports the refusal as a failed precondition: the source's
// definition must change before a retry can succeed.
func TestCopySchemaShardRefusedDefinition(t *testing.T) {
	ctx := t.Context()
	ts := memorytopo.NewServer(ctx, "cell1")
	for _, ks := range []string{"ks", "ks2"} {
		require.NoError(t, ts.CreateKeyspace(ctx, ks, &topodatapb.Keyspace{}))
		require.NoError(t, ts.CreateShard(ctx, ks, "0"))
	}

	source := &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "cell1", Uid: 100}, Keyspace: "ks", Shard: "0", Type: topodatapb.TabletType_PRIMARY}
	dest := &topodatapb.Tablet{Alias: &topodatapb.TabletAlias{Cell: "cell1", Uid: 200}, Keyspace: "ks2", Shard: "0", Type: topodatapb.TabletType_PRIMARY}
	require.NoError(t, ts.CreateTablet(ctx, source))
	require.NoError(t, ts.CreateTablet(ctx, dest))
	_, err := ts.UpdateShardFields(ctx, "ks2", "0", func(si *topo.ShardInfo) error {
		si.PrimaryAlias = dest.Alias
		return nil
	})
	require.NoError(t, err)

	tmc := &copySchemaTMClient{schemas: map[uint32]*tabletmanagerdatapb.SchemaDefinition{
		100: {
			DatabaseSchema: "CREATE DATABASE {{.DatabaseName}}",
			TableDefinitions: []*tabletmanagerdatapb.TableDefinition{{
				Name:   "t1",
				Schema: "CREATE TABLE `t1` (\n  `id` bigint NOT NULL\n) ENGINE=InnoDB COMMENT=''; SELECT 1; -- '",
				Type:   tmutils.TableBaseTable,
			}},
		},
		200: {},
	}}
	wr := New(vtenv.NewTestEnv(), logutil.NewConsoleLogger(), ts, tmc)

	err = wr.CopySchemaShard(ctx, source.Alias, []string{"/.*/"}, nil, false, "ks2", "0", time.Second, true)
	require.ErrorContains(t, err, "tables on the destination are not the cause")
	assert.Equal(t, vtrpcpb.Code_FAILED_PRECONDITION, vterrors.Code(err))
	// Only the CREATE DATABASE statement, which precedes the table, is applied.
	assert.Equal(t, []string{"CREATE DATABASE `vt_ks2`"}, tmc.applied)
}
