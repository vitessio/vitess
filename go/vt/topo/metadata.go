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

package topo

import (
	"context"
	"path"

	"vitess.io/vitess/go/vt/sqlparser"

	"vitess.io/vitess/go/event"
	"vitess.io/vitess/go/vt/topo/events"
)

// UpsertMetadata sets the key/value in the metadata if it doesn't exist, otherwise it updates the content
func (ts *Server) UpsertMetadata(ctx context.Context, key string, val string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	keyPath := path.Join(MetadataPath, key)

	_, _, err := ts.globalCell.Get(ctx, keyPath)
	status := "updated"

	if err != nil {
		if !IsErrType(err, NoNode) {
			return err
		}

		status = "created"
	}

	// nil version means that it will insert if keyPath does not exist
	if _, err := ts.globalCell.Update(ctx, keyPath, []byte(val), nil); err != nil {
		return err
	}

	dispatchEvent(keyPath, status)
	return nil
}

// GetMetadata retrieves all metadata value that matches the given key regular expression. If empty all values are returned.
func (ts *Server) GetMetadata(ctx context.Context, keyFilter string) (map[string]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	keys, err := ts.globalCell.ListDir(ctx, MetadataPath, false)
	if err != nil {
		return nil, err
	}

	re := sqlparser.LikeToRegexp(keyFilter)

	result := make(map[string]string)
	for _, k := range keys {
		if !re.MatchString(k.Name) {
			continue
		}

		val, err := ts.getMetadata(ctx, k.Name)
		if err != nil {
			if IsErrType(err, NoNode) {
				continue
			}
			return nil, err
		}
		result[k.Name] = val
	}

	return result, nil
}

// GetMetadataWithVersion fetches a single metadata key and its current topo
// version for optimistic compare-and-swap updates. Returns ("", nil, NoNode)
// if the key does not exist.
func (ts *Server) GetMetadataWithVersion(ctx context.Context, key string) (string, Version, error) {
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	keyPath := path.Join(MetadataPath, key)
	contents, ver, err := ts.globalCell.Get(ctx, keyPath)
	if err != nil {
		return "", nil, err
	}
	return string(contents), ver, nil
}

// SaveMetadataWithVersion creates key when version is nil (failing with
// NodeExists if another writer created it first) or updates key using
// compare-and-swap against version (failing with BadVersion on conflict).
func (ts *Server) SaveMetadataWithVersion(ctx context.Context, key, val string, version Version) (Version, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	keyPath := path.Join(MetadataPath, key)
	var (
		newVer Version
		err    error
		status string
	)
	if version == nil {
		newVer, err = ts.globalCell.Create(ctx, keyPath, []byte(val))
		status = "created"
	} else {
		newVer, err = ts.globalCell.Update(ctx, keyPath, []byte(val), version)
		status = "updated"
	}
	if err != nil {
		return nil, err
	}
	dispatchEvent(keyPath, status)
	return newVer, nil
}

// DeleteMetadataWithVersion deletes key only if its current topo version
// matches version (or unconditionally if version is nil).
func (ts *Server) DeleteMetadataWithVersion(ctx context.Context, key string, version Version) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	keyPath := path.Join(MetadataPath, key)
	if err := ts.globalCell.Delete(ctx, keyPath, version); err != nil {
		return err
	}
	dispatchEvent(keyPath, "deleted")
	return nil
}

// DeleteMetadata deletes the key in the metadata
func (ts *Server) DeleteMetadata(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	keyPath := path.Join(MetadataPath, key)

	// nil version means that it will insert if keyPath does not exist
	if err := ts.globalCell.Delete(ctx, keyPath, nil); err != nil {
		return err
	}

	dispatchEvent(keyPath, "deleted")
	return nil
}

func (ts *Server) getMetadata(ctx context.Context, key string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}

	keyPath := path.Join(MetadataPath, key)
	contents, _, err := ts.globalCell.Get(ctx, keyPath)
	if err != nil {
		return "", err
	}

	return string(contents), nil
}

func dispatchEvent(key string, status string) {
	event.Dispatch(&events.MetadataChange{
		Key:    key,
		Status: status,
	})
}
