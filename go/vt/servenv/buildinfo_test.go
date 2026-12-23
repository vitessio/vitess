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

package servenv

import (
	"os"
	"regexp"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVersionString(t *testing.T) {
	now, _ := time.Parse(time.RFC1123, "Tue, 15 Sep 2020 12:04:10 UTC")

	v := &versionInfo{
		buildHost:       "host",
		buildUser:       "user",
		buildTime:       now.Unix(),
		buildTimePretty: "time is now",
		buildGitRev:     "d54b87ca0be09b678bb4490060e8f23f890ddb92",
		buildGitBranch:  "gitBranch",
		goVersion:       "1.20.2",
		goOS:            "amiga",
		goArch:          "amd64",
		version:         "v1.2.3-SNAPSHOT",
	}

	// Test case 1: No build number or system
	assert.Equal(t, "Version: v1.2.3-SNAPSHOT (Git revision d54b87ca0be09b678bb4490060e8f23f890ddb92 branch 'gitBranch') built on time is now by user@host using 1.20.2 amiga/amd64", v.String())

	// Test case 2: With build number but no build system
	v.buildNumber = 422
	assert.Equal(t, "Version: v1.2.3-SNAPSHOT (build 422) (Git revision d54b87ca0be09b678bb4490060e8f23f890ddb92 branch 'gitBranch') built on time is now by user@host using 1.20.2 amiga/amd64", v.String())

	// Test case 3: With build number and custom build system
	v.buildSystem = "GHA"
	assert.Equal(t, "Version: v1.2.3-SNAPSHOT (GHA build 422) (Git revision d54b87ca0be09b678bb4490060e8f23f890ddb92 branch 'gitBranch') built on time is now by user@host using 1.20.2 amiga/amd64", v.String())

	assert.Equal(t, "8.4.6-Vitess", v.MySQLVersion())
}

func TestResolveGitRev(t *testing.T) {
	const commit = "d54b87ca0be09b678bb4490060e8f23f890ddb92"
	const notArchived = "$Format:%H$"

	// VCS revision present and clean: used verbatim, ldflag fallback ignored.
	assert.Equal(t, "abc123", resolveGitRev("abc123", false, "fallback", notArchived))

	// VCS revision present and dirty: "-dirty" suffix appended.
	assert.Equal(t, "abc123-dirty", resolveGitRev("abc123", true, "fallback", notArchived))

	// No VCS revision (e.g. tarball build): the ldflag fallback is used as-is,
	// regardless of the modified flag.
	assert.Equal(t, "fallback", resolveGitRev("", false, "fallback", notArchived))
	assert.Equal(t, "fallback", resolveGitRev("", true, "fallback", notArchived))

	// No VCS revision and no fallback: empty.
	assert.Empty(t, resolveGitRev("", false, "", notArchived))
	assert.Empty(t, resolveGitRev("", false, "", ""))

	// A tree git archive exported: the commit it filled in, also when the tree
	// was unpacked inside another git repository, whose revision Go stamped.
	assert.Equal(t, commit, resolveGitRev("", false, "", commit))
	assert.Equal(t, commit, resolveGitRev("abc123", true, "fallback", commit))
	sha256 := strings.Repeat("0123456789abcdef", 4)
	assert.Equal(t, sha256, resolveGitRev("", false, "", sha256))
}

func TestParseBuildTime(t *testing.T) {
	// No override and no commit time yields zero values.
	pretty, unix := parseBuildTime("", "")
	assert.Empty(t, pretty)
	assert.Equal(t, int64(0), unix)

	// RFC3339 commit time (as stamped by the Go toolchain) is parsed when no
	// override is set.
	const commitTime = "2020-09-15T12:04:10Z"
	expectedVCS, err := time.Parse(time.RFC3339, commitTime)
	require.NoError(t, err)
	pretty, unix = parseBuildTime("", commitTime)
	assert.Equal(t, commitTime, pretty)
	assert.Equal(t, expectedVCS.Unix(), unix)

	// An explicit BUILD_TIME override (UnixDate format, as emitted by `date`) is
	// used as-is. This covers package/tarball builds.
	const override = "Tue Sep 15 12:04:10 UTC 2020"
	expectedOverride, err := time.Parse(time.UnixDate, override)
	require.NoError(t, err)
	pretty, unix = parseBuildTime(override, "")
	assert.Equal(t, override, pretty)
	assert.Equal(t, expectedOverride.Unix(), unix)

	// The override takes precedence over the VCS commit time.
	pretty, unix = parseBuildTime(override, commitTime)
	assert.Equal(t, override, pretty)
	assert.Equal(t, expectedOverride.Unix(), unix)

	// An unparseable override is ignored and falls through to the VCS time.
	pretty, unix = parseBuildTime("not a date", commitTime)
	assert.Equal(t, commitTime, pretty)
	assert.Equal(t, expectedVCS.Unix(), unix)

	// An unparseable override with no VCS time yields zero values.
	pretty, unix = parseBuildTime("not a date", "")
	assert.Empty(t, pretty)
	assert.Equal(t, int64(0), unix)

	// A non-RFC3339 VCS time is unexpected from the toolchain and panics.
	assert.Panics(t, func() { parseBuildTime("", "Tue Sep 15 12:04:10 UTC 2020") })
}

func TestBuildVersionStats(t *testing.T) {
	assert.Equal(t, AppVersion.version, statsBuildVersion.Get())
}

func TestResolveVersion(t *testing.T) {
	const pseudo = "0.20261210120000-0123456789ab"
	const notArchived = "$Format:%(describe:tags,match=v[1-9]*)$"
	tests := []struct {
		name           string
		ldflagsVersion string
		archiveRelease string
		moduleVersion  string
		branch         string
		want           string
	}{
		{"the build script's version wins", "24.0.7", "v24.0.6", "v0.24.8-" + pseudo, "24.0", "24.0.7"},
		{"the build script's version of another branch", "23.0.9", notArchived, "", "24.0", "23.0.9"},
		{"a release", "", notArchived, "v0.24.7", "24.0", "24.0.7"},
		{"a release, changed", "", notArchived, "v0.24.7+dirty", "24.0", "24.0.7"},
		{"a release candidate", "", notArchived, "v0.24.0-rc1", "24.0", "24.0.0-rc1"},
		{"a commit after a release", "", notArchived, "v0.24.8-" + pseudo, "24.0", "24.0.8-SNAPSHOT"},
		{"a commit after a release, changed", "", notArchived, "v0.24.8-" + pseudo + "+dirty", "24.0", "24.0.8-SNAPSHOT"},
		{"a commit after a release candidate", "", notArchived, "v0.24.0-rc1." + pseudo, "24.0", "24.0.0-SNAPSHOT"},
		{"main at the branch cut", "", notArchived, "v0.25.0-dev", "25.0", "25.0.0-SNAPSHOT"},
		{"main after the branch cut", "", notArchived, "v0.25.0-dev." + pseudo, "25.0", "25.0.0-SNAPSHOT"},
		{"main without the dev tag, after an old tag", "", notArchived, "v0.10.3-" + pseudo, "25.0", "25.0.0-SNAPSHOT"},
		{"main right after a branch cut, before its dev tag", "", notArchived, "v0.25.0-dev." + pseudo, "26.0", "26.0.0-SNAPSHOT"},
		{"a checkout without tags", "", notArchived, "v0.0.0-20261210120000-0123456789ab", "25.0", "25.0.0-SNAPSHOT"},
		{"no version control", "", notArchived, "(devel)", "25.0", "25.0.0-SNAPSHOT"},
		{"no build info", "", notArchived, "", "25.0", "25.0.0-SNAPSHOT"},
		{"an archive of a release", "", "v24.0.7", "(devel)", "24.0", "24.0.7"},
		{"an archive of a release candidate", "", "v24.0.0-rc1", "(devel)", "24.0", "24.0.0-rc1"},
		{"an archive of a release of another branch", "", "v3.1.4", "(devel)", "24.0", "24.0.0-SNAPSHOT"},
		{"an archive of a commit after a release", "", "v24.0.7-3-g0123456789ab", "(devel)", "24.0", "24.0.0-SNAPSHOT"},
		{"an archive by a git without %(describe)", "", "%(describe:tags,match=v[1-9]*)", "(devel)", "24.0", "24.0.0-SNAPSHOT"},
		{"an archive of a commit without release tags", "", "", "(devel)", "24.0", "24.0.0-SNAPSHOT"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, resolveVersion(tt.ldflagsVersion, tt.archiveRelease, tt.moduleVersion, tt.branch))
		})
	}
}

func TestVitessModuleVersion(t *testing.T) {
	other := debug.Module{Path: "example.com/vitess-tool", Version: "v0.3.2"}
	tests := []struct {
		name string
		bi   debug.BuildInfo
		want string
	}{
		{"Vitess", debug.BuildInfo{Main: debug.Module{Path: vitessModule, Version: "v0.24.7"}}, "v0.24.7"},
		{"a program that requires Vitess", debug.BuildInfo{Main: other, Deps: []*debug.Module{{Path: "example.com/x", Version: "v0.24.1"}, {Path: vitessModule, Version: "v0.24.7"}}}, "v0.24.7"},
		{"a program that replaces Vitess with a fork", debug.BuildInfo{Main: other, Deps: []*debug.Module{{Path: vitessModule, Version: "v0.24.7", Replace: &debug.Module{Path: "example.com/fork", Version: "v0.24.8"}}}}, "v0.24.8"},
		{"a program that replaces Vitess with a directory", debug.BuildInfo{Main: other, Deps: []*debug.Module{{Path: vitessModule, Version: "v0.24.7", Replace: &debug.Module{Path: "../vitess"}}}}, ""},
		{"a program without Vitess", debug.BuildInfo{Main: other}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, vitessModuleVersion(&tt.bi))
		})
	}
}

// TestBranchVersionMatchesJava checks that branchVersion and the default
// version of the Java artifacts, which change together when a release branch
// is cut, agree.
func TestBranchVersionMatchesJava(t *testing.T) {
	pom, err := os.ReadFile("../../../java/pom.xml")
	require.NoError(t, err)
	m := regexp.MustCompile(`<revision>([^<]*)</revision>`).FindSubmatch(pom)
	require.NotNil(t, m, "java/pom.xml has no revision property")
	assert.Equal(t, branchVersion+".0-SNAPSHOT", string(m[1]))
}
