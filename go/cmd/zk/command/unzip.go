/*
Copyright 2023 The Vitess Authors.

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
	"archive/zip"
	"fmt"
	"io"
	"path"
	"strings"

	"github.com/spf13/cobra"
	"github.com/z-division/go-zookeeper/zk"

	"vitess.io/vitess/go/vt/topo/zk2topo"
)

var Unzip = &cobra.Command{
	Use: "unzip <archive> [<path>]",
	Example: `zk unzip zktree.zip /
zk unzip zktree.zip /zk/prefix`,
	// The destination path is optional. With only the archive, the tree is
	// restored at its original paths.
	Args: func(cmd *cobra.Command, args []string) error {
		if err := cobra.RangeArgs(1, 2)(cmd, args); err != nil {
			return err
		}
		// An explicit destination has to be an absolute ZooKeeper path. This
		// rejects an empty destination, for example from an unset variable,
		// which would otherwise restore the tree at its original paths.
		if len(args) == 2 && !strings.HasPrefix(args[1], "/") {
			return fmt.Errorf("unzip: destination path must start with /: %q", args[1])
		}
		return nil
	},
	RunE: commandUnzip,
}

func commandUnzip(cmd *cobra.Command, args []string) error {
	srcPath, dstPath := cmd.Flags().Arg(0), cmd.Flags().Arg(1)

	if !strings.HasSuffix(srcPath, ".zip") {
		return fmt.Errorf("zip: need to specify src .zip path: %v", srcPath)
	}

	zipReader, err := zip.OpenReader(srcPath)
	if err != nil {
		return fmt.Errorf("zip: error %v", err)
	}
	defer zipReader.Close()

	for _, zf := range zipReader.File {
		rc, err := zf.Open()
		if err != nil {
			return fmt.Errorf("unzip: error %v", err)
		}
		data, err := io.ReadAll(rc)
		if err != nil {
			return fmt.Errorf("unzip: failed reading archive: %v", err)
		}
		zkPath := zkPathForEntry(dstPath, zf.Name)
		_, err = zk2topo.CreateRecursive(cmd.Context(), fs.Conn, zkPath, data, 0, zk2topo.ACL(zk.PermAll), 10)
		if err != nil && err != zk.ErrNodeExists {
			return fmt.Errorf("unzip: zk create failed: %v", err)
		}
		_, err = fs.Conn.Set(cmd.Context(), zkPath, data, -1)
		if err != nil {
			return fmt.Errorf("unzip: zk set failed: %v", err)
		}
		rc.Close()
	}
	return nil
}

// zkPathForEntry maps an archive entry name to the ZooKeeper path it is
// restored to. With no destination, or with "/", the entry keeps its original
// path. With any other destination, the entry is restored under that path.
func zkPathForEntry(dstPath, entryName string) string {
	if dstPath == "/" {
		return entryName
	}
	return path.Join(dstPath, entryName)
}

func init() {
	Root.AddCommand(Unzip)
}
