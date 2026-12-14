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

package servenv

// branchVersion is the release this branch builds, major and minor: "25.0" on
// main until release-25.0 is cut, then "26.0" on main and "25.0" on the release
// branch. It changes only when a branch is cut, never for a patch release: a
// binary reports the version of its release tag, see resolveVersion in
// buildinfo.go. This is only the fallback for builds that cannot tell, such as
// `go build` in a shallow checkout without tags.
const branchVersion = "25.0"
