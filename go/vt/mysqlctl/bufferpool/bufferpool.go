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

// Package bufferpool parses InnoDB buffer pool dump and load status strings,
// builds the dump file path, and translates a page list's tablespace IDs
// between MySQL instances.
package bufferpool

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"strconv"
	"strings"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

// MaxLines is the most page list lines Translate reads before it fails.
const MaxLines = 1 << 27

// State is the state of an InnoDB buffer pool dump or load.
type State int

const (
	StateNotStarted State = iota
	StateInProgress
	StateCompleted
	StateAborted
	StateFailed
)

// Status is a parsed Innodb_buffer_pool_dump_status or
// Innodb_buffer_pool_load_status value. Done and Total are set only by a
// "Loaded X/Y pages" load status.
type Status struct {
	State       State
	Done, Total uint64
	Raw         string
}

// ParseDumpStatus parses an Innodb_buffer_pool_dump_status value.
func ParseDumpStatus(raw string) Status {
	s := Status{State: StateFailed, Raw: raw}
	switch {
	case strings.HasPrefix(raw, "Dumping of buffer pool not started"):
		s.State = StateNotStarted
	case strings.HasPrefix(raw, "Dumping buffer pool"):
		s.State = StateInProgress
	case strings.HasPrefix(raw, "Buffer pool(s) dump completed at"):
		s.State = StateCompleted
	}
	return s
}

// ParseLoadStatus parses an Innodb_buffer_pool_load_status value.
func ParseLoadStatus(raw string) Status {
	s := Status{State: StateFailed, Raw: raw}
	switch {
	case strings.HasPrefix(raw, "Loading of buffer pool not started"):
		s.State = StateNotStarted
	case strings.HasPrefix(raw, "Loading buffer pool(s) from"):
		s.State = StateInProgress
	case strings.HasPrefix(raw, "Loaded "):
		done, total, ok := parseLoaded(strings.TrimPrefix(raw, "Loaded "))
		if ok {
			s.State, s.Done, s.Total = StateInProgress, done, total
		}
	case strings.HasPrefix(raw, "Buffer pool(s) load completed at"):
		s.State = StateCompleted
	case strings.HasPrefix(raw, "Buffer pool(s) load aborted on request"):
		s.State = StateAborted
	}
	return s
}

// parseLoaded parses the "X/Y pages" remainder of a "Loaded " status.
func parseLoaded(rest string) (done, total uint64, ok bool) {
	rest, found := strings.CutSuffix(rest, " pages")
	if !found {
		return 0, 0, false
	}
	doneStr, totalStr, found := strings.Cut(rest, "/")
	if !found {
		return 0, 0, false
	}
	done, err := strconv.ParseUint(doneStr, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	total, err = strconv.ParseUint(totalStr, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return done, total, true
}

// FilePath returns the path of the buffer pool dump file. MySQL always puts
// the file under innodb_data_home_dir, or under datadir when that is empty.
func FilePath(dataHomeDir, dataDir, fileName string) string {
	dir := dataHomeDir
	if dir == "" {
		dir = dataDir
	}
	return filepath.Join(dir, fileName)
}

// ByName inverts a tablespace ID to name map.
func ByName(ids map[uint32]string) map[string]uint32 {
	byName := make(map[string]uint32, len(ids))
	for id, name := range ids {
		byName[name] = id
	}
	return byName
}

// Translate copies the page list in r to w, mapping each tablespace ID from
// the primary's to the replica's through the tablespace name. Space 0 is kept
// as is. Lines are dropped when the ID is unknown on the primary, when the
// tablespace is temporary or an undo tablespace, or when the replica has no
// tablespace of that name. It stops without error after maxPages lines are
// written, and fails with INVALID_ARGUMENT after MaxLines lines are read or on
// a malformed line. A read error fails it, even after maxPages lines, and the
// line that the error cut short is not written; at io.EOF, a last line without
// a newline is. It returns the number of lines written.
func Translate(
	r io.Reader,
	w io.Writer,
	primary map[uint32]string,
	replica map[string]uint32,
	maxPages uint64,
) (uint64, error) {
	input := &readErrRecorder{r: r}
	scanner := bufio.NewScanner(input)
	scanner.Split(input.splitLines)
	out := bufio.NewWriter(w)
	var read, written uint64
	var buf []byte
	for written < maxPages && scanner.Scan() {
		read++
		if read > MaxLines {
			return written, vterrors.Errorf(
				vtrpcpb.Code_INVALID_ARGUMENT, "page list has more than %d lines", MaxLines)
		}
		id, page, err := parseLine(scanner.Text())
		if err != nil {
			return written, vterrors.Wrapf(err, "page list line %d", read)
		}
		if id != 0 {
			var ok bool
			if id, ok = translateID(id, primary, replica); !ok {
				continue
			}
		}
		buf = strconv.AppendUint(buf[:0], uint64(id), 10)
		buf = append(buf, ',')
		buf = strconv.AppendUint(buf, uint64(page), 10)
		buf = append(buf, '\n')
		if _, err := out.Write(buf); err != nil {
			return written, vterrors.Wrapf(err, "writing page list")
		}
		written++
	}
	if err := scanner.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return written, vterrors.Errorf(
				vtrpcpb.Code_INVALID_ARGUMENT, "page list line %d: %v", read+1, err)
		}
		return written, vterrors.Wrapf(err, "reading page list")
	}
	if err := out.Flush(); err != nil {
		return written, vterrors.Wrapf(err, "writing page list")
	}
	return written, nil
}

// readErrRecorder reads from r and keeps the first error other than io.EOF, so
// that its split function can tell a line that a read error cut short from a
// last line without a newline.
type readErrRecorder struct {
	r   io.Reader
	err error
}

func (rec *readErrRecorder) Read(p []byte) (int, error) {
	n, err := rec.r.Read(p)
	if err == nil || errors.Is(err, io.EOF) {
		return n, err
	}
	if rec.err == nil {
		rec.err = err
	}
	return n, err
}

// splitLines is bufio.ScanLines, except that it fails with the read error
// instead of returning the unterminated rest of the input as a last line.
func (rec *readErrRecorder) splitLines(data []byte, atEOF bool) (int, []byte, error) {
	if atEOF && rec.err != nil {
		if bytes.IndexByte(data, '\n') < 0 {
			return 0, nil, rec.err
		}
	}
	return bufio.ScanLines(data, atEOF)
}

// translateID maps a primary tablespace ID to the replica's, reporting false
// when the line must be dropped.
func translateID(id uint32, primary map[uint32]string, replica map[string]uint32) (uint32, bool) {
	name, ok := primary[id]
	if !ok {
		return 0, false
	}
	if name == "innodb_temporary" || strings.HasPrefix(name, "innodb_undo") {
		return 0, false
	}
	replicaID, ok := replica[name]
	return replicaID, ok
}

func malformedLine(line string) error {
	return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "malformed page list line %q", line)
}

// parseLine parses an "<id>,<page>" line of two base-10 uint32s.
func parseLine(line string) (id, page uint32, err error) {
	idStr, pageStr, found := strings.Cut(line, ",")
	if !found {
		return 0, 0, malformedLine(line)
	}
	id64, err := strconv.ParseUint(idStr, 10, 32)
	if err != nil {
		return 0, 0, malformedLine(line)
	}
	page64, err := strconv.ParseUint(pageStr, 10, 32)
	if err != nil {
		return 0, 0, malformedLine(line)
	}
	return uint32(id64), uint32(page64), nil
}
