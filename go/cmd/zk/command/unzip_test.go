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

package command

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestUnzipArgs checks that unzip accepts the documented form with a
// destination path, still accepts the archive alone, and rejects calls
// with no archive or with extra arguments. It also rejects a second argument
// that doesn't start with "/", such as an empty destination.
func TestUnzipArgs(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr bool
	}{
		{name: "archive only", args: []string{"zktree.zip"}},
		{name: "archive and root", args: []string{"zktree.zip", "/"}},
		{name: "archive and prefix", args: []string{"zktree.zip", "/zk/prefix"}},
		{name: "no arguments", args: []string{}, wantErr: true},
		{name: "too many arguments", args: []string{"zktree.zip", "/", "extra"}, wantErr: true},
		{name: "empty destination", args: []string{"zktree.zip", ""}, wantErr: true},
		{name: "relative destination", args: []string{"zktree.zip", "zk/prefix"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Unzip.Args(Unzip, tt.args)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// TestZkPathForEntry checks where unzip restores an archive entry: at its
// original path when no destination is given or the destination is "/", and
// under the destination when a prefix is given.
func TestZkPathForEntry(t *testing.T) {
	tests := []struct {
		name      string
		dstPath   string
		entryName string
		want      string
	}{
		{name: "no destination", dstPath: "", entryName: "/vt/keyspaces", want: "/vt/keyspaces"},
		{name: "root destination", dstPath: "/", entryName: "/vt/keyspaces", want: "/vt/keyspaces"},
		{name: "prefix destination", dstPath: "/zk/prefix", entryName: "/vt/keyspaces", want: "/zk/prefix/vt/keyspaces"},
		{name: "prefix with trailing slash", dstPath: "/zk/prefix/", entryName: "/vt/keyspaces", want: "/zk/prefix/vt/keyspaces"},
		{name: "nested entry", dstPath: "/restored", entryName: "/vt/keyspaces/ks/shards", want: "/restored/vt/keyspaces/ks/shards"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, zkPathForEntry(tt.dstPath, tt.entryName))
		})
	}
}
