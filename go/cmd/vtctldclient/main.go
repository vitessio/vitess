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

package main

import (
	"log/slog"

	"vitess.io/vitess/go/acl"
	"vitess.io/vitess/go/cmd/vtctldclient/command"
	"vitess.io/vitess/go/exit"
	"vitess.io/vitess/go/vt/grpcclient"
	"vitess.io/vitess/go/vt/grpccommon"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo/zk2topo"
	"vitess.io/vitess/go/vt/vtctl/grpcclientcommon"
	"vitess.io/vitess/go/vt/vtctl/vtctlclient"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vttablet/grpctmclient"
	"vitess.io/vitess/go/vt/vttablet/tmclient"

	flagUtils "vitess.io/vitess/go/vt/utils"
)

func main() {
	defer exit.Recover()

	log.RegisterFlags(command.Root.PersistentFlags())
	log.RegisterRemovedClientFlags(command.Root.PersistentFlags())
	grpcclient.RegisterFlags(command.Root.PersistentFlags())
	grpccommon.RegisterFlags(command.Root.PersistentFlags())
	grpcclientcommon.RegisterFlags(command.Root.PersistentFlags())
	grpctmclient.RegisterFlags(command.Root.PersistentFlags())
	tmclient.RegisterFlags(command.Root.PersistentFlags())
	servenv.RegisterMySQLServerFlags(command.Root.PersistentFlags())
	vtctlclient.RegisterFlags(command.Root.PersistentFlags())
	acl.RegisterFlags(command.Root.PersistentFlags())
	// --server internal opens the topo in-process, so it needs the zk2 topo's
	// flags, --topo-zk-auth-file included, to authenticate.
	zk2topo.RegisterFlags(command.Root.PersistentFlags())

	command.Root.SetGlobalNormalizationFunc(flagUtils.NormalizeUnderscoresToDashes)
	if err := command.Root.Execute(); err != nil {
		log.Error("command failed", slog.Any("error", err), slog.String("error_code", vterrors.Code(err).String()))
		exit.Return(1)
	}
}
