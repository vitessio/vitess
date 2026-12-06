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

package clustermigrate

import (
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"vitess.io/vitess/go/cmd/vtctldclient/cli"
	"vitess.io/vitess/go/cmd/vtctldclient/command/vreplication/common"
	"vitess.io/vitess/go/protoutil"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
	"vitess.io/vitess/go/vt/topo/topoproto"
)

var base = &cobra.Command{
	Use:                   "ClusterMigrate --workflow <workflow> --target-keyspace <keyspace> [command] [flags]",
	Short:                 "Migrate a keyspace across two independent Vitess clusters with buffering and reversible traffic switching.",
	DisableFlagsInUseLine: true,
	Aliases:               []string{"clustermigrate"},
	Args:                  cobra.ExactArgs(1),
}

var createOpts = struct {
	SourceKeyspace     string
	SourceCluster      string
	TargetCluster      string
	SourceTopoType     string
	SourceTopoAddr     string
	SourceTopoRoot     string
	SourceCells        []string
	TargetTopoType     string
	TargetTopoAddr     string
	TargetTopoRoot     string
	TargetCells        []string
	Cells              []string
	TargetVReplCells   []string
	TabletTypes        []string
	SkipSchemaCopy     bool
	AutoStart          bool
	DeferSecondaryKeys bool
	OnDDL              string
	DropForeignKeys    bool
}{
	SourceTopoType:     "etcd2",
	TargetTopoType:     "etcd2",
	AutoStart:          true,
	DeferSecondaryKeys: true,
}

var switchOpts = struct {
	TabletTypes              []string
	Timeout                  time.Duration
	MaxReplicationLagAllowed time.Duration
	Force                    bool
}{
	Timeout:                  30 * time.Second,
	MaxReplicationLagAllowed: 30 * time.Second,
}

var completeOpts = struct {
	CleanupSource        bool
	IgnoreSourceKeyspace bool
}{}

var cancelOpts = struct {
	KeepData             bool
	IgnoreSourceKeyspace bool
}{}

var createCmd = &cobra.Command{
	Use:                   "create",
	Short:                 "Create a ClusterMigrate workflow.",
	SilenceUsage:          true,
	DisableFlagsInUseLine: true,
	Args:                  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		tabletTypes, err := parseTabletTypeFlags(createOpts.TabletTypes)
		if err != nil {
			return err
		}
		cli.FinishedParsing(cmd)
		req := &vtctldatapb.ClusterMigrateCreateRequest{
			Workflow:       common.BaseOptions.Workflow,
			TargetKeyspace: common.BaseOptions.TargetKeyspace,
			SourceKeyspace: createOpts.SourceKeyspace,
			SourceCluster:  createOpts.SourceCluster,
			TargetCluster:  createOpts.TargetCluster,
			SourceTopo: &topodatapb.TopoConfig{
				TopoType: createOpts.SourceTopoType,
				Server:   createOpts.SourceTopoAddr,
				Root:     createOpts.SourceTopoRoot,
				Cells:    createOpts.SourceCells,
			},
			TargetTopo: &topodatapb.TopoConfig{
				TopoType: createOpts.TargetTopoType,
				Server:   createOpts.TargetTopoAddr,
				Root:     createOpts.TargetTopoRoot,
				Cells:    createOpts.TargetCells,
			},
			Cells:              createOpts.Cells,
			TargetCells:        createOpts.TargetVReplCells,
			TabletTypes:        tabletTypes,
			SkipSchemaCopy:     createOpts.SkipSchemaCopy,
			AutoStart:          createOpts.AutoStart,
			DeferSecondaryKeys: createOpts.DeferSecondaryKeys,
			OnDdl:              createOpts.OnDDL,
			DropForeignKeys:    createOpts.DropForeignKeys,
		}
		resp, err := common.GetClient().ClusterMigrateCreate(common.GetCommandCtx(), req)
		if err != nil {
			return err
		}
		data, err := cli.MarshalJSONPretty(resp)
		if err != nil {
			return err
		}
		fmt.Println(string(data))
		return nil
	},
}

var switchTrafficCmd = &cobra.Command{
	Use:                   "switchtraffic",
	Short:                 "Switch read and/or write traffic forward to the target cluster.",
	SilenceUsage:          true,
	DisableFlagsInUseLine: true,
	Aliases:               []string{"SwitchTraffic"},
	Args:                  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		return runSwitch(cmd, true)
	},
}

var reverseTrafficCmd = &cobra.Command{
	Use:                   "reversetraffic",
	Short:                 "Reverse read and/or write traffic back to the source cluster.",
	SilenceUsage:          true,
	DisableFlagsInUseLine: true,
	Aliases:               []string{"ReverseTraffic"},
	Args:                  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		return runSwitch(cmd, false)
	},
}

var completeCmd = &cobra.Command{
	Use:                   "complete",
	Short:                 "Complete a switched ClusterMigrate workflow.",
	SilenceUsage:          true,
	DisableFlagsInUseLine: true,
	Args:                  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		cli.FinishedParsing(cmd)
		resp, err := common.GetClient().ClusterMigrateComplete(common.GetCommandCtx(), &vtctldatapb.ClusterMigrateCompleteRequest{
			TargetKeyspace:       common.BaseOptions.TargetKeyspace,
			Workflow:             common.BaseOptions.Workflow,
			CleanupSource:        completeOpts.CleanupSource,
			IgnoreSourceKeyspace: completeOpts.IgnoreSourceKeyspace,
		})
		if err != nil {
			return err
		}
		fmt.Println(resp.Summary)
		return nil
	},
}

var cancelCmd = &cobra.Command{
	Use:                   "cancel",
	Short:                 "Cancel an unswitched ClusterMigrate workflow.",
	SilenceUsage:          true,
	DisableFlagsInUseLine: true,
	Args:                  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		cli.FinishedParsing(cmd)
		resp, err := common.GetClient().ClusterMigrateCancel(common.GetCommandCtx(), &vtctldatapb.ClusterMigrateCancelRequest{
			TargetKeyspace:       common.BaseOptions.TargetKeyspace,
			Workflow:             common.BaseOptions.Workflow,
			KeepData:             cancelOpts.KeepData,
			IgnoreSourceKeyspace: cancelOpts.IgnoreSourceKeyspace,
		})
		if err != nil {
			return err
		}
		fmt.Println(resp.Summary)
		return nil
	},
}

var statusCmd = &cobra.Command{
	Use:                   "status",
	Short:                 "Show status of a ClusterMigrate workflow.",
	SilenceUsage:          true,
	DisableFlagsInUseLine: true,
	Args:                  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		cli.FinishedParsing(cmd)
		resp, err := common.GetClient().ClusterMigrateStatus(common.GetCommandCtx(), &vtctldatapb.ClusterMigrateStatusRequest{
			TargetKeyspace: common.BaseOptions.TargetKeyspace,
			Workflow:       common.BaseOptions.Workflow,
		})
		if err != nil {
			return err
		}
		data, err := cli.MarshalJSONPretty(resp)
		if err != nil {
			return err
		}
		fmt.Println(string(data))
		return nil
	},
}

func runSwitch(cmd *cobra.Command, forward bool) error {
	tabletTypes, err := parseTabletTypeFlags(switchOpts.TabletTypes)
	if err != nil {
		return err
	}
	cli.FinishedParsing(cmd)

	req := &vtctldatapb.ClusterMigrateSwitchTrafficRequest{
		TargetKeyspace:           common.BaseOptions.TargetKeyspace,
		Workflow:                 common.BaseOptions.Workflow,
		TabletTypes:              tabletTypes,
		Timeout:                  protoutil.DurationToProto(switchOpts.Timeout),
		MaxReplicationLagAllowed: protoutil.DurationToProto(switchOpts.MaxReplicationLagAllowed),
		Force:                    switchOpts.Force,
	}
	var resp *vtctldatapb.ClusterMigrateSwitchTrafficResponse
	if forward {
		resp, err = common.GetClient().ClusterMigrateSwitchTraffic(common.GetCommandCtx(), req)
	} else {
		resp, err = common.GetClient().ClusterMigrateReverseTraffic(common.GetCommandCtx(), req)
	}
	if err != nil {
		return err
	}
	data, err := cli.MarshalJSONPretty(resp)
	if err != nil {
		return err
	}
	fmt.Println(string(data))
	return nil
}

func parseTabletTypeFlags(raw []string) ([]topodatapb.TabletType, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var types []topodatapb.TabletType
	for _, s := range raw {
		tt, err := topoproto.ParseTabletType(s)
		if err != nil {
			return nil, err
		}
		types = append(types, tt)
	}
	return types, nil
}

func registerCommands(root *cobra.Command) {
	common.AddCommonFlags(base)

	createCmd.Flags().StringVar(&createOpts.SourceKeyspace, "source-keyspace", "", "Source keyspace name.")
	createCmd.Flags().StringVar(&createOpts.SourceCluster, "source-cluster", "source", "Peer cluster name registered on target topo for the source cluster.")
	createCmd.Flags().StringVar(&createOpts.TargetCluster, "target-cluster", "target", "Peer cluster name registered on source topo for the target cluster.")
	createCmd.Flags().StringVar(&createOpts.SourceTopoType, "source-topo-type", "etcd2", "Source topology server type.")
	createCmd.Flags().StringVar(&createOpts.SourceTopoAddr, "source-topo-server", "", "Source topology server address.")
	createCmd.Flags().StringVar(&createOpts.SourceTopoRoot, "source-topo-root", "", "Source topology root path.")
	createCmd.Flags().StringSliceVar(&createOpts.SourceCells, "source-cells", nil, "Cells to watch on the source cluster.")
	createCmd.Flags().StringVar(&createOpts.TargetTopoType, "target-topo-type", "etcd2", "Target topology server type.")
	createCmd.Flags().StringVar(&createOpts.TargetTopoAddr, "target-topo-server", "", "Target topology server address.")
	createCmd.Flags().StringVar(&createOpts.TargetTopoRoot, "target-topo-root", "", "Target topology root path.")
	createCmd.Flags().StringSliceVar(&createOpts.TargetCells, "target-cells", nil, "Cells to watch on the target cluster.")
	createCmd.Flags().StringSliceVar(&createOpts.Cells, "cells", nil, "Source cluster cells to pick forward VReplication tablets from.")
	createCmd.Flags().StringSliceVar(&createOpts.TargetVReplCells, "reverse-cells", nil, "Target cluster cells to pick reverse VReplication tablets from (defaults to --target-cells).")
	createCmd.Flags().StringSliceVar(&createOpts.TabletTypes, "tablet-types", nil, "Tablet types to pick VReplication source tablets from.")
	createCmd.Flags().BoolVar(&createOpts.SkipSchemaCopy, "skip-schema-copy", false, "Skip copying table DDL from source to target.")
	createCmd.Flags().BoolVar(&createOpts.AutoStart, "auto-start", true, "Start VReplication streams immediately after creation.")
	createCmd.Flags().BoolVar(&createOpts.DeferSecondaryKeys, "defer-secondary-keys", true, "Defer secondary index creation during initial copy.")
	createCmd.Flags().StringVar(&createOpts.OnDDL, "on-ddl", "IGNORE", "VReplication behavior on DDL (IGNORE, STOP, EXEC, EXEC_IGNORE).")
	createCmd.Flags().BoolVar(&createOpts.DropForeignKeys, "drop-foreign-keys", false, "Drop foreign key constraints on target tables during schema copy.")
	_ = createCmd.MarkFlagRequired("source-keyspace")
	_ = createCmd.MarkFlagRequired("source-topo-server")
	_ = createCmd.MarkFlagRequired("source-topo-root")
	_ = createCmd.MarkFlagRequired("target-topo-server")
	_ = createCmd.MarkFlagRequired("target-topo-root")

	for _, sc := range []*cobra.Command{switchTrafficCmd, reverseTrafficCmd} {
		sc.Flags().StringSliceVar(&switchOpts.TabletTypes, "tablet-types", nil, "Tablet types to switch (primary, replica, rdonly).")
		sc.Flags().DurationVar(&switchOpts.Timeout, "timeout", 30*time.Second, "Timeout for catchup and traffic switch.")
		sc.Flags().DurationVar(&switchOpts.MaxReplicationLagAllowed, "max-replication-lag-allowed", 30*time.Second, "Maximum allowed VReplication lag before switching traffic.")
		sc.Flags().BoolVar(&switchOpts.Force, "force", false, "Proceed despite partial tablet refresh warnings.")
	}

	completeCmd.Flags().BoolVar(&completeOpts.CleanupSource, "cleanup-source", false, "Also remove routing rules, DeniedTables, and unreferenced peer registration on the source cluster.")
	completeCmd.Flags().BoolVar(&completeOpts.IgnoreSourceKeyspace, "ignore-source-keyspace", false, "Complete cleanup on target even if source cluster is unreachable.")
	cancelCmd.Flags().BoolVar(&cancelOpts.KeepData, "keep-data", false, "Keep copied tables on the target cluster.")
	cancelCmd.Flags().BoolVar(&cancelOpts.IgnoreSourceKeyspace, "ignore-source-keyspace", false, "Cancel on target even if source cluster is unreachable.")

	base.AddCommand(createCmd, switchTrafficCmd, reverseTrafficCmd, completeCmd, cancelCmd, statusCmd)
	root.AddCommand(base)
}

func init() {
	common.RegisterCommandHandler("ClusterMigrate", registerCommands)
}
