/*
Copyright 2019 The Vitess Authors.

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

package grpcclient

import (
	"fmt"
	"log/slog"
	"os"

	"google.golang.org/grpc/grpclog"

	"vitess.io/vitess/go/vt/log"
)

// grpc doesn't return underlying errors. So, we have
// to rely on logs to know the root cause if a request
// fails. Using grpc's glogger is too spammy. So, we
// perform more selective logging using these functions.
func init() {
	grpclog.SetLoggerV2(&glogger{})
}

type glogger struct{}

func (g *glogger) Info(args ...any)                 {}
func (g *glogger) Infoln(args ...any)               {}
func (g *glogger) Infof(format string, args ...any) {}

func (g *glogger) Warning(args ...any) {
	log.WarnDepth(2, "gRPC warning", slog.String("grpc_message", fmt.Sprint(args...)))
}

func (g *glogger) Warningln(args ...any) {
	log.WarnDepth(2, "gRPC warning", slog.String("grpc_message", fmt.Sprint(args...)))
}

func (g *glogger) Warningf(format string, args ...any) {
	log.WarnDepth(2, "gRPC warning", slog.String("grpc_message", fmt.Sprintf(format, args...)))
}

func (g *glogger) Error(args ...any) {
	log.ErrorDepth(2, "gRPC error", slog.String("grpc_message", fmt.Sprint(args...)))
}

func (g *glogger) Errorln(args ...any) {
	log.ErrorDepth(2, "gRPC error", slog.String("grpc_message", fmt.Sprint(args...)))
}

func (g *glogger) Errorf(format string, args ...any) {
	log.ErrorDepth(2, "gRPC error", slog.String("grpc_message", fmt.Sprintf(format, args...)))
}

func (g *glogger) Fatal(args ...any) {
	log.ErrorDepth(2, "gRPC fatal error", slog.String("grpc_message", fmt.Sprint(args...)))
	os.Exit(1)
}

func (g *glogger) Fatalln(args ...any) {
	log.ErrorDepth(2, "gRPC fatal error", slog.String("grpc_message", fmt.Sprint(args...)))
	os.Exit(1)
}

func (g *glogger) Fatalf(format string, args ...any) {
	log.ErrorDepth(2, "gRPC fatal error", slog.String("grpc_message", fmt.Sprintf(format, args...)))
	os.Exit(1)
}

func (g *glogger) V(int) bool {
	return log.Enabled(slog.LevelDebug)
}
