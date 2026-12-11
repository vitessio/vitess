/*
Copyright 2021 The Vitess Authors.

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

package command

import (
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"vitess.io/vitess/go/cmd/vtctldclient/cli"
	"vitess.io/vitess/go/protoutil"
	"vitess.io/vitess/go/vt/topo/topoproto"

	vtctldatapb "vitess.io/vitess/go/vt/proto/vtctldata"
)

// CompareTableChecksums makes a CompareTableChecksums gRPC request to a vtctld.
var CompareTableChecksums = &cobra.Command{
	Use:   "CompareTableChecksums --table <table> [--wait-timeout <duration>] <keyspace/shard>",
	Short: "Compares a table's maintained checksum on a shard's primary with its replicas'.",
	Long: `Compares a table's maintained checksum on a shard's primary with its replicas', each taken at the
same GTID position of the primary's. The tablets must run with --maintained-state and list the table in
--maintained-checksum-tables; with table:width there, a mismatch lists the primary key ranges that differ.

Each replica's result is MATCH, MISMATCH (the copies differ), INCOMPARABLE (the replica's position or
coverage differs from the primary's, so no claim is made), or ERROR. The command fails if any replica
mismatches.

This is a cheap, continuous pre-check: it reads no table data, but it compares only what the checksum
covers, so it complements VDiff rather than replacing it.`,
	DisableFlagsInUseLine: true,
	Args:                  cobra.ExactArgs(1),
	RunE:                  commandCompareTableChecksums,
}

var compareTableChecksumsOptions = struct {
	Table       string
	WaitTimeout time.Duration
}{}

func commandCompareTableChecksums(cmd *cobra.Command, args []string) error {
	keyspace, shard, err := topoproto.ParseKeyspaceShard(cmd.Flags().Arg(0))
	if err != nil {
		return err
	}

	cli.FinishedParsing(cmd)

	resp, err := client.CompareTableChecksums(commandCtx, &vtctldatapb.CompareTableChecksumsRequest{
		Keyspace:    keyspace,
		Shard:       shard,
		Table:       compareTableChecksumsOptions.Table,
		WaitTimeout: protoutil.DurationToProto(compareTableChecksumsOptions.WaitTimeout),
	})
	if err != nil {
		return err
	}

	data, err := cli.MarshalJSON(resp)
	if err != nil {
		return err
	}
	fmt.Printf("%s\n", data)

	for _, r := range resp.Replicas {
		if r.Result == vtctldatapb.TableChecksumComparison_MISMATCH {
			return fmt.Errorf("the checksum of %s on %s differs from the primary's", compareTableChecksumsOptions.Table, topoproto.TabletAliasString(r.TabletAlias))
		}
	}
	return nil
}

func init() {
	CompareTableChecksums.Flags().StringVar(&compareTableChecksumsOptions.Table, "table", "", "The table to compare. Required.")
	CompareTableChecksums.MarkFlagRequired("table")
	CompareTableChecksums.Flags().DurationVar(&compareTableChecksumsOptions.WaitTimeout, "wait-timeout", 10*time.Second, "How long each tablet may take to reach the primary's position.")
	Root.AddCommand(CompareTableChecksums)
}
