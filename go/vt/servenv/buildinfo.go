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

package servenv

import (
	"fmt"
	"log/slog"
	"regexp"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/log"
)

var (
	buildHost         = ""
	buildUser         = ""
	buildTimeOverride = ""
	buildGitRev       = ""
	buildGitBranch    = ""
	// buildVersion is set by tools/build_version_flags.sh, see resolveVersion.
	buildVersion      = ""
	statsBuildVersion *stats.String
	buildNumberStr    = ""
	buildSystem       = ""

	// version registers the command line flag to expose build info.
	version bool
)

func registerVersionFlag(fs *pflag.FlagSet) {
	fs.BoolVarP(&version, "version", "v", version, "print binary version")
}

// AppVersion is the struct to store build info.
var AppVersion versionInfo

type versionInfo struct {
	buildHost       string
	buildUser       string
	buildTime       int64
	buildTimePretty string
	buildGitRev     string
	buildGitBranch  string
	buildNumber     int64
	buildSystem     string
	goVersion       string
	goOS            string
	goArch          string
	version         string
}

// ToStringMap returns the version info as a map[string]string, allowing version
// info to be used in things like arbitrary string-tag maps (e.g. tablet tags
// in the topo).
func (v *versionInfo) ToStringMap() map[string]string {
	return map[string]string{
		"build_host":       v.buildHost,
		"build_user":       v.buildUser,
		"build_time":       v.buildTimePretty,
		"build_git_rev":    v.buildGitRev,
		"build_git_branch": v.buildGitBranch,
		"go_version":       v.goVersion,
		"goos":             v.goOS,
		"goarch":           v.goArch,
		"version":          v.version,
	}
}

func (v *versionInfo) Print() {
	fmt.Println(v)
}

func (v *versionInfo) String() string {
	buildInfo := ""
	if v.buildNumber != 0 {
		if v.buildSystem != "" {
			buildInfo = fmt.Sprintf(" (%s build %d)", v.buildSystem, v.buildNumber)
		} else {
			buildInfo = fmt.Sprintf(" (build %d)", v.buildNumber)
		}
	}
	return fmt.Sprintf("Version: %s%s (Git revision %s branch '%s') built on %s by %s@%s using %s %s/%s",
		v.version, buildInfo, v.buildGitRev, v.buildGitBranch, v.buildTimePretty, v.buildUser, v.buildHost, v.goVersion, v.goOS, v.goArch)
}

// logInfo logs the fields of String, each as its own attribute.
func (v *versionInfo) logInfo() {
	attrs := []slog.Attr{slog.String("version", v.version)}
	if v.buildNumber != 0 {
		if v.buildSystem != "" {
			attrs = append(attrs, slog.String("build_system", v.buildSystem))
		}
		attrs = append(attrs, slog.Int64("build_number", v.buildNumber))
	}
	attrs = append(attrs,
		slog.String("build_git_rev", v.buildGitRev),
		slog.String("build_git_branch", v.buildGitBranch),
		slog.String("build_time", v.buildTimePretty),
		slog.String("build_user", v.buildUser),
		slog.String("build_host", v.buildHost),
		slog.String("go_version", v.goVersion),
		slog.String("goos", v.goOS),
		slog.String("goarch", v.goArch),
	)
	log.Info("Version", attrs...)
}

func (v *versionInfo) MySQLVersion() string {
	return mySQLServerVersion
}

// readVCSInfo returns the module version, VCS revision, commit time, and dirty
// state that the Go toolchain stamps into the binary. The values are
// empty/false when the binary was built without VCS metadata (for example from
// a release tarball).
func readVCSInfo() (moduleVersion, revision, revisionTime string, modified bool) {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return "", "", "", false
	}
	moduleVersion = vitessModuleVersion(bi)
	for _, setting := range bi.Settings {
		switch setting.Key {
		case "vcs.revision":
			revision = setting.Value
		case "vcs.time":
			revisionTime = setting.Value
		case "vcs.modified":
			modified = setting.Value == "true"
		}
	}
	return moduleVersion, revision, revisionTime, modified
}

// vitessModule is the module path of Vitess.
const vitessModule = "vitess.io/vitess"

// vitessModuleVersion returns the version of the Vitess module the binary was
// built with: the main module's, when that is Vitess, else the version of the
// dependency on it (of its replacement, if it is replaced; a directory has
// none). A program in another module, that imports servenv, has a version of
// its own, which says nothing about Vitess.
func vitessModuleVersion(bi *debug.BuildInfo) string {
	if bi.Main.Path == vitessModule {
		return bi.Main.Version
	}
	for _, dep := range bi.Deps {
		if dep.Path != vitessModule {
			continue
		}
		if dep.Replace != nil {
			return dep.Replace.Version
		}
		return dep.Version
	}
	return ""
}

// resolveVersion returns the version a binary reports:
//
//  1. the one tools/build_version_flags.sh passed in with -ldflags, from
//     BUILD_VERSION or a release tag on the commit;
//  2. else the release tag that 'git archive' filled into archiveRelease, for a
//     build from a GitHub source tarball;
//  3. else the version of the Vitess module that Go stamped into the binary
//     from the Go module tags (v0.24.7 for release 24.0.7), by make build, by go
//     build in a checkout with the tags, and in a program that requires
//     vitess.io/vitess v0.24.7;
//  4. else branch, as X.Y.0-SNAPSHOT (the version of the Java artifacts too,
//     see tools/version.sh), so that tools reading the major version keep
//     working.
//
// The versions of 2 and 3 count only when they are of branch, the major and
// minor version of the code: in a clone without the newest Go module tags, Go
// takes the version from an older tag (v0.10.2, or the dev tag of the previous
// major version on main right after a branch cut).
func resolveVersion(ldflagsVersion, archiveRelease, moduleVersion, branch string) string {
	if ldflagsVersion != "" {
		return ldflagsVersion
	}
	if v, ok := archiveVersion(archiveRelease); ok && ofBranch(v, branch) {
		return v
	}
	if v, ok := fromModuleVersion(moduleVersion); ok && ofBranch(v, branch) {
		return v
	}
	return branch + ".0-SNAPSHOT"
}

// ofBranch reports whether version is a version of branch: 24.0.7 of 24.0.
func ofBranch(version, branch string) bool {
	return strings.HasPrefix(version, branch+".")
}

// releaseTagRE matches the tag of a release, v24.0.7, or of a release
// candidate, v24.0.0-rc1.
var releaseTagRE = regexp.MustCompile(`^v([1-9][0-9]*\.[0-9]+\.[0-9]+(?:-rc[0-9]+)?)$`)

// archiveVersion returns the version of the release tag that 'git archive'
// filled in. It refuses anything else: the placeholder itself, outside a tree
// git exported; %(describe:...), from a git older than 2.32, which cannot fill
// it in; and v24.0.7-3-g<commit>, for a commit after the tag.
func archiveVersion(release string) (string, bool) {
	m := releaseTagRE.FindStringSubmatch(release)
	if m == nil {
		return "", false
	}
	return m[1], true
}

// commitRE matches a full git commit id, SHA-1 or SHA-256.
var commitRE = regexp.MustCompile(`^(?:[0-9a-f]{40}|[0-9a-f]{64})$`)

// archiveRevision returns the commit that 'git archive' filled in, or "" for
// the placeholder itself, outside a tree git exported.
func archiveRevision(commit string) string {
	if !commitRE.MatchString(commit) {
		return ""
	}
	return commit
}

// moduleVersionRE matches a Go module version of vitess.io/vitess. Release X.0.Z
// is tagged vX.0.Z and, for Go, v0.X.Z: the module path has no /vN suffix, so Go
// ignores tags with a major version above 1. The groups are the major version,
// the patch version, and the pre-release without its dash; build metadata such
// as +dirty is left out.
var moduleVersionRE = regexp.MustCompile(`^v0\.([1-9][0-9]*)\.([0-9]+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$`)

// pseudoVersionRE matches the pre-release of a Go pseudo-version, which Go
// gives a commit after a tag: 0.<time>-<commit> after a release (v0.24.8-0.<time>-<commit>
// after v0.24.7), and <pre-release>.0.<time>-<commit> after a pre-release
// (v0.24.0-rc1.0.<time>-<commit> after v0.24.0-rc1).
var pseudoVersionRE = regexp.MustCompile(`(?:^|\.)0\.[0-9]{14}-[0-9A-Za-z]+$`)

// fromModuleVersion turns the Go module version of vitess.io/vitess into the
// Vitess version, the one the Java artifacts have too (tools/version.sh maven):
//
//	v0.24.7                               24.0.7
//	v0.24.0-rc1                           24.0.0-rc1
//	v0.24.8-0.<time>-<commit>             24.0.8-SNAPSHOT (a commit after v0.24.7)
//	v0.24.0-rc1.0.<time>-<commit>         24.0.0-SNAPSHOT (a commit after v0.24.0-rc1)
//	v0.25.0-dev, v0.25.0-dev.0.<time>-…   25.0.0-SNAPSHOT (main after the branch cut)
//
// It drops +dirty: the Git revision shows that the tree was changed. It refuses
// "(devel)" and the v0.0.0 pseudo-versions of builds without tags.
func fromModuleVersion(v string) (string, bool) {
	m := moduleVersionRE.FindStringSubmatch(v)
	if m == nil {
		return "", false
	}
	release := m[1] + ".0." + m[2]
	switch pre := m[3]; {
	case pre == "":
		return release, true
	case pseudoVersionRE.MatchString(pre), pre == "dev":
		return release + "-SNAPSHOT", true
	default:
		return release + "-" + pre, true
	}
}

// resolveGitRev returns the commit 'git archive' filled in, in a tree it
// exported: a GitHub source tarball unpacked inside another git repository
// would otherwise report that repository's revision. Else it prefers the
// VCS-stamped revision, falling back to the value injected via ldflags when no
// VCS metadata is available. A dirty working tree is reflected with a "-dirty"
// suffix.
func resolveGitRev(vcsRevision string, modified bool, fallback, archiveCommit string) string {
	if commit := archiveRevision(archiveCommit); commit != "" {
		return commit
	}
	if vcsRevision == "" {
		return fallback
	}
	if modified {
		return vcsRevision + "-dirty"
	}
	return vcsRevision
}

// parseBuildTime resolves the build timestamp into the pretty string and Unix
// timestamp used by AppVersion. An explicitly injected BUILD_TIME (via ldflags,
// in time.UnixDate format) takes precedence so that package/tarball builds can set
// it deliberately; otherwise it uses the VCS-stamped commit time (RFC3339), which
// the Go toolchain records for normal git builds. An unparseable override is logged
// and ignored so it falls through to the VCS time. It returns zero values when no
// usable timestamp is available.
func parseBuildTime(override, vcsTime string) (pretty string, unix int64) {
	if override != "" {
		t, err := time.Parse(time.UnixDate, override)
		if err == nil {
			return override, t.Unix()
		}
		log.Warn("Ignoring unparseable BUILD_TIME override", slog.String("build_time", override), slog.Any("error", err))
	}
	if vcsTime != "" {
		t, err := time.Parse(time.RFC3339, vcsTime)
		if err != nil {
			panic(fmt.Sprintf("Couldn't parse build timestamp %q: %v", vcsTime, err))
		}
		return vcsTime, t.Unix()
	}
	return "", 0
}

func init() {
	moduleVersion, revision, revisionTime, modified := readVCSInfo()
	gitRev := resolveGitRev(revision, modified, buildGitRev, archiveCommit)
	buildTimePretty, buildTime := parseBuildTime(buildTimeOverride, revisionTime)

	buildNumber, err := strconv.ParseInt(buildNumberStr, 10, 64)
	if err != nil {
		buildNumber = 0
	}

	AppVersion = versionInfo{
		buildHost:       buildHost,
		buildUser:       buildUser,
		buildTime:       buildTime,
		buildTimePretty: buildTimePretty,
		buildGitRev:     gitRev,
		buildGitBranch:  buildGitBranch,
		buildNumber:     buildNumber,
		buildSystem:     buildSystem,
		goVersion:       runtime.Version(),
		goOS:            runtime.GOOS,
		goArch:          runtime.GOARCH,
		version:         resolveVersion(buildVersion, archiveRelease, moduleVersion, branchVersion),
	}
	stats.NewString("BuildHost").Set(AppVersion.buildHost)
	stats.NewString("BuildUser").Set(AppVersion.buildUser)
	stats.NewGauge("BuildTimestamp", "build timestamp").Set(AppVersion.buildTime)
	statsBuildVersion = stats.NewString("BuildVersion")
	statsBuildVersion.Set(AppVersion.version)
	stats.NewString("BuildGitRev").Set(AppVersion.buildGitRev)
	stats.NewString("BuildGitBranch").Set(AppVersion.buildGitBranch)
	stats.NewGauge("BuildNumber", "build number").Set(AppVersion.buildNumber)
	stats.NewString("GoVersion").Set(AppVersion.goVersion)
	stats.NewString("GoOS").Set(AppVersion.goOS)
	stats.NewString("GoArch").Set(AppVersion.goArch)

	buildLabels := []string{"BuildHost", "BuildUser", "BuildTimestamp", "BuildGitRev", "BuildGitBranch", "BuildNumber"}
	buildValues := []string{
		AppVersion.buildHost,
		AppVersion.buildUser,
		strconv.FormatInt(AppVersion.buildTime, 10),
		AppVersion.buildGitRev,
		AppVersion.buildGitBranch,
		strconv.FormatInt(AppVersion.buildNumber, 10),
	}
	stats.NewGaugesWithMultiLabels("BuildInformation", "build information exposed via label", buildLabels).Set(buildValues, 1)

	OnParse(registerVersionFlag)
}
