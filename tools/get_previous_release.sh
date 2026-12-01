#!/bin/bash

# Copyright 2022 The Vitess Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# This script is used to build and copy the Angular 2 based vtctld UI
# into the release folder (app) for checkin. Prior to running this script,
# bootstrap.sh and bootstrap_web.sh should already have been run.

# github.base_ref $1

# The upgrade/downgrade tests build this ref as the "previous" version.
# It was slack-19.0, which needs a private Go module that CI can no longer
# fetch. Upstream v22.0.3 is on this fork, is on the same release line, and
# has no private dependencies (v22.0.4 is not on the fork). Switch to the
# first Slack tag built without the private module once one exists.
target_release="v22.0.3"

echo "$target_release"
