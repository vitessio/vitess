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

// This codebase originates from https://github.com/github/freno, See https://github.com/github/freno/blob/master/LICENSE
/*
	MIT License

	Copyright (c) 2017 GitHub

	Permission is hereby granted, free of charge, to any person obtaining a copy
	of this software and associated documentation files (the "Software"), to deal
	in the Software without restriction, including without limitation the rights
	to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
	copies of the Software, and to permit persons to whom the Software is
	furnished to do so, subject to the following conditions:

	The above copyright notice and this permission notice shall be included in all
	copies or substantial portions of the Software.

	THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
	IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
	FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
	AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
	LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
	OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
	SOFTWARE.
*/

package base

import (
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

// Probe is the minimal configuration required to connect to a MySQL server
type Probe struct {
	Alias           string
	Tablet          *topodatapb.Tablet
	CacheMillis     int
	QueryInProgress int64
}

// Probes maps tablet aliases to probe(s)
type Probes map[string](*Probe)

// ClusterProbes has the probes for a specific cluster
type ClusterProbes struct {
	IgnoreHostsCount     int
	IgnoreHostsThreshold float64
	TabletProbes         Probes
	// Generation is the inventory refresh that collected the probes. Refreshes collect in the background, so
	// an earlier refresh's probes can be delivered after a later refresh's; the generation tells them apart.
	Generation uint64
}

// NewProbes creates Probes
func NewProbes() Probes {
	return Probes{}
}

// NewProbe creates Probe
func NewProbe() *Probe {
	return &Probe{}
}

// String returns a human readable string of this struct
func (p *Probe) String() string {
	return "probe alias=" + p.Alias
}
