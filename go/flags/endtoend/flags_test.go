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

package flags

// These tests ensure that we are changing flags intentionally and do not accidentally make
// changes such as removing a flag. Since there's no way to test the command-line
// flag handling portion explicitly in the unit tests we do so here.

import (
	"bytes"
	_ "embed"
	"os"
	"os/exec"
	"testing"
	"text/template"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	//go:embed mysqlctl.txt
	mysqlctlTxt string

	//go:embed mysqlctld.txt
	mysqlctldTxt string

	//go:embed topo2topo.txt
	topo2topoTxt string

	//go:embed vtaclcheck.txt
	vtaclcheckTxt string

	//go:embed vtcombo.txt
	vtcomboTxt string

	//go:embed vtexplain.txt
	vtexplainTxt string

	//go:embed vtgate.txt
	vtgateTxt string

	//go:embed vttablet.txt
	vttabletTxt string

	//go:embed vttlstest.txt
	vttlstestTxt string

	//go:embed vtctld.txt
	vtctldTxt string

	//go:embed vtorc.txt
	vtorcTxt string

	//go:embed vtctlclient.txt
	vtctlclientTxt string

	//go:embed vtctldclient.txt
	vtctldclientTxt string

	//go:embed vtgateclienttest.txt
	vtgateclienttestTxt string

	//go:embed vttestserver.txt
	vttestserverTxt string

	//go:embed zkctld.txt
	zkctldTxt string

	//go:embed vtbackup.txt
	vtbackupTxt string

	//go:embed zkctl.txt
	zkctlTxt string

	//go:embed zk.txt
	zkTxt string

	helpOutput = map[string]string{
		"mysqlctl":         mysqlctlTxt,
		"mysqlctld":        mysqlctldTxt,
		"topo2topo":        topo2topoTxt,
		"vtaclcheck":       vtaclcheckTxt,
		"vtbackup":         vtbackupTxt,
		"vtcombo":          vtcomboTxt,
		"vtctlclient":      vtctlclientTxt,
		"vtctld":           vtctldTxt,
		"vtctldclient":     vtctldclientTxt,
		"vtexplain":        vtexplainTxt,
		"vtgate":           vtgateTxt,
		"vtgateclienttest": vtgateclienttestTxt,
		"vtorc":            vtorcTxt,
		"vttablet":         vttabletTxt,
		"vttestserver":     vttestserverTxt,
		"vttlstest":        vttlstestTxt,
		"zk":               zkTxt,
		"zkctl":            zkctlTxt,
		"zkctld":           zkctldTxt,
	}
)

func TestHelpOutput(t *testing.T) {
	wd, err := os.Getwd()
	require.NoError(t, err)
	t.Parallel()
	args := []string{"--help"}
	for binary, helptext := range helpOutput {
		t.Run(binary, func(t *testing.T) {
			tmpl, err := template.New(binary).Parse(helptext)
			require.NoError(t, err)

			var buf bytes.Buffer
			err = tmpl.Execute(&buf, struct {
				Workdir string
			}{
				Workdir: wd,
			})
			require.NoError(t, err)

			cmd := exec.Command(binary, args...)
			output := bytes.Buffer{}
			cmd.Stderr = &output
			cmd.Stdout = &output
			err = cmd.Run()
			require.NoError(t, err)
			require.Equal(t, buf.String(), output.String())
		})
	}
}

func TestRemovedClientLogFlags(t *testing.T) {
	t.Parallel()
	for _, binary := range []string{"vtctl", "vtctlclient", "vtctldclient"} {
		t.Run(binary, func(t *testing.T) {
			t.Parallel()
			cmd := exec.Command(binary, "--logtostderr", "--alsologtostderr", "--log_link=/tmp", "--logbuflevel=0", "--version")
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, string(output))
			assert.Contains(t, string(output), "Flag --logtostderr has been deprecated")
			assert.Contains(t, string(output), "Flag --alsologtostderr has been deprecated")
			assert.Contains(t, string(output), "Flag --log-link has been deprecated")
			assert.Contains(t, string(output), "Flag --logbuflevel has been deprecated")
		})
	}
}

func TestMysqlctlRejectsLogStructuredFalse(t *testing.T) {
	t.Parallel()
	const pos = "MySQL56/3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"
	cmd := exec.Command("mysqlctl", "--log-structured=false", "--tablet-uid=1", "position", "equal", pos, pos)
	output, err := cmd.CombinedOutput()
	require.Error(t, err, string(output))
	assert.Contains(t, string(output), "log: --log-structured=false is not supported, glog was removed in v25")
}
