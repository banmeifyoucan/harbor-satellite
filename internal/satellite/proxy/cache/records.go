// Package cache tracks content the proxy fetched from upstream on a local miss.
package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/container-registry/harbor-satellite/internal/shared/logger"
)

// FileName is the cache records file kept in the OCI store directory.
const FileName = "cache-records.json"

const fileVersion = 1

// Record holds the times for one reference filled on a proxy miss.
type Record struct {
	FetchedAt  time.Time `json:"fetched_at"`
	LastUsedAt time.Time `json:"last_used_at"`
}

type recordsFile struct {
	Version int               `json:"version"`
	Records map[string]Record `json:"records"`
}

// Records is an in-memory set of cache records backed by one file. MarkUsed
// only changes memory; callers persist with Save.
type Records struct {
	path string
	now  func() time.Time

	mu      sync.RWMutex
	records map[string]Record
	// dirty is true when memory has changes Save has not written yet.
	dirty bool

	// saveMu keeps one Save writing the file at a time without holding mu
	// during disk I/O.
	saveMu sync.Mutex
}

// New returns empty records that Save writes to path. It does not read path;
// callers use it when Load fails, since cached content can be fetched again.
func New(path string, now func() time.Time) *Records {
	if now == nil {
		now = time.Now
	}
	return &Records{path: path, now: now, records: make(map[string]Record)}
}

// Load reads records from path. A missing file starts with no records.
func Load(path string, now func() time.Time) (*Records, error) {
	r := New(path, now)

	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return r, nil
		}
		return nil, fmt.Errorf("read cache records: %w", err)
	}
	var file recordsFile
	if err := json.Unmarshal(data, &file); err != nil {
		return nil, fmt.Errorf("parse cache records %s: %w", path, err)
	}
	if file.Version != fileVersion {
		return nil, fmt.Errorf("cache records %s: unsupported version %d", path, file.Version)
	}
	for reference, record := range file.Records {
		r.records[reference] = record
	}
	return r, nil
}

// RecordFill records a fresh fill of reference. A repeat fill means new content
// was fetched, so both times are reset.
func (r *Records) RecordFill(reference string) {
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records[reference] = Record{FetchedAt: now, LastUsedAt: now}
	r.dirty = true
}

// MarkUsed updates the last used time of a known reference. Unknown references
// are replicated content or were never filled, so they are ignored.
func (r *Records) MarkUsed(reference string) {
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	record, ok := r.records[reference]
	if !ok {
		return
	}
	record.LastUsedAt = now
	r.records[reference] = record
	r.dirty = true
}

// Get returns the record for reference.
func (r *Records) Get(reference string) (Record, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	record, ok := r.records[reference]
	return record, ok
}

// Len returns the number of records.
func (r *Records) Len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.records)
}

// Save writes all records to the file through a temp file and rename, so a
// crash leaves either the old or the new file.
func (r *Records) Save() error {
	r.saveMu.Lock()
	defer r.saveMu.Unlock()
	return r.save(true)
}

// Run saves changed records every interval until ctx is done. It does not save
// on return: the caller saves once the proxy has stopped serving.
func (r *Records) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.saveMu.Lock()
			err := r.save(false)
			r.saveMu.Unlock()
			if err != nil {
				logger.FromContext(ctx).Warn().Err(err).Str("path", r.path).Msg("Failed to save proxy cache records")
			}
		}
	}
}

// save must be called with saveMu held. Unless force is set, it skips the
// write when nothing changed since the last save.
func (r *Records) save(force bool) error {
	r.mu.Lock()
	if !force && !r.dirty {
		r.mu.Unlock()
		return nil
	}
	file := recordsFile{Version: fileVersion, Records: make(map[string]Record, len(r.records))}
	for reference, record := range r.records {
		file.Records[reference] = record
	}
	r.dirty = false
	r.mu.Unlock()

	data, err := json.MarshalIndent(file, "", "  ")
	if err == nil {
		err = writeFileAtomic(r.path, data)
	}
	if err != nil {
		r.mu.Lock()
		r.dirty = true
		r.mu.Unlock()
		return fmt.Errorf("save cache records: %w", err)
	}
	return nil
}

func writeFileAtomic(path string, data []byte) (err error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return fmt.Errorf("create cache records temp file: %w", err)
	}
	tmpName := tmp.Name()
	defer func() {
		if err != nil {
			err = errors.Join(err, removeIfExists(tmpName))
		}
	}()

	if _, err = tmp.Write(data); err != nil {
		return errors.Join(fmt.Errorf("write cache records: %w", err), tmp.Close())
	}
	if err = tmp.Sync(); err != nil {
		return errors.Join(fmt.Errorf("sync cache records: %w", err), tmp.Close())
	}
	if err = tmp.Close(); err != nil {
		return fmt.Errorf("close cache records: %w", err)
	}
	if err = os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("replace cache records: %w", err)
	}
	return nil
}

func removeIfExists(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
