package image_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/container-registry/harbor-satellite/internal/satellite/proxy"
	"github.com/container-registry/harbor-satellite/internal/satellite/proxy/cache"
	"github.com/container-registry/harbor-satellite/internal/satellite/proxy/process/image"
	"github.com/container-registry/harbor-satellite/internal/satellite/store"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/errdef"
)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock() *testClock {
	return &testClock{now: time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// fillingStore misses until Replicate succeeds, then serves payload locally.
func fillingStore(descriptor ocispec.Descriptor, payload []byte, replicateErr error) *fakeStore {
	var available atomic.Bool
	return &fakeStore{
		pull: func(context.Context, store.Artifact, store.PullResource, int32) (ocispec.Descriptor, error) {
			if !available.Load() {
				return ocispec.Descriptor{}, errdef.ErrNotFound
			}
			return descriptor, nil
		},
		fetch: func(context.Context, store.Artifact, ocispec.Descriptor) (io.ReadCloser, error) {
			return &readSeekCloser{Reader: bytes.NewReader(payload)}, nil
		},
		replicate: func(context.Context, store.Store, []store.Artifact) error {
			if replicateErr != nil {
				return replicateErr
			}
			available.Store(true)
			return nil
		},
	}
}

func newCacheRecords(t *testing.T, clock *testClock) (*cache.Records, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), cache.FileName)
	records, err := cache.Load(path, clock.Now)
	require.NoError(t, err)
	return records, path
}

func newCachePull(t *testing.T, mode proxy.Mode, local, remote store.Store, records *cache.Records) http.Handler {
	t.Helper()
	handler, err := image.NewPull(context.Background(), mode, local, remote, image.WithCacheRecords(records))
	require.NoError(t, err)
	return proxy.New(handler).Handler()
}

func loadRecord(t *testing.T, path, reference string, now func() time.Time) (cache.Record, bool) {
	t.Helper()
	records, err := cache.Load(path, now)
	require.NoError(t, err)
	return records.Get(reference)
}

func TestNewPullCacheModeRequiresRecords(t *testing.T) {
	_, err := image.NewPull(context.Background(), proxy.ModeCache, &fakeStore{}, &fakeStore{})
	require.ErrorContains(t, err, "cache records")
}

func TestCacheModeRecordsManifestFillAndSavesImmediately(t *testing.T) {
	clock := newTestClock()
	payload := []byte(`{"schemaVersion":2}`)
	descriptor := descriptorFor(ocispec.MediaTypeImageManifest, payload)
	records, path := newCacheRecords(t, clock)
	handler := newCachePull(t, proxy.ModeCache, fillingStore(descriptor, payload, nil), descriptorStore(descriptor, payload), records)

	response := serve(handler, http.MethodGet, "/v2/team/app/manifests/latest", nil)
	require.Equal(t, http.StatusOK, response.Code)

	record, ok := records.Get("team/app:latest")
	require.True(t, ok)
	require.Equal(t, clock.Now(), record.FetchedAt)
	require.Equal(t, clock.Now(), record.LastUsedAt)

	saved, ok := loadRecord(t, path, "team/app:latest", clock.Now)
	require.True(t, ok, "a fill must be saved to disk right away")
	require.True(t, clock.Now().Equal(saved.FetchedAt))
}

func TestCacheModeRecordsStandaloneBlobFill(t *testing.T) {
	clock := newTestClock()
	payload := []byte("layer")
	descriptor := descriptorFor("application/octet-stream", payload)
	records, _ := newCacheRecords(t, clock)
	handler := newCachePull(t, proxy.ModeCache, fillingStore(descriptor, payload, nil), descriptorStore(descriptor, payload), records)

	response := serve(handler, http.MethodGet, "/v2/team/app/blobs/"+descriptor.Digest.String(), nil)
	require.Equal(t, http.StatusOK, response.Code)

	_, ok := records.Get("team/app@" + descriptor.Digest.String())
	require.True(t, ok)
}

func TestCacheModeHitMarksUsedWithoutWritingToDisk(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			clock := newTestClock()
			payload := []byte(`{"schemaVersion":2}`)
			descriptor := descriptorFor(ocispec.MediaTypeImageManifest, payload)
			records, path := newCacheRecords(t, clock)
			local := fillingStore(descriptor, payload, nil)
			remote := descriptorStore(descriptor, payload)
			handler := newCachePull(t, proxy.ModeCache, local, remote, records)
			require.Equal(t, http.StatusOK, serve(handler, http.MethodGet, "/v2/team/app/manifests/latest", nil).Code)
			fetchedAt := clock.Now()

			clock.Advance(time.Hour)
			response := serve(handler, method, "/v2/team/app/manifests/latest", nil)
			require.Equal(t, http.StatusOK, response.Code)

			record, ok := records.Get("team/app:latest")
			require.True(t, ok)
			require.Equal(t, fetchedAt, record.FetchedAt)
			require.Equal(t, clock.Now(), record.LastUsedAt)
			require.Equal(t, int32(1), local.replicateCalls.Load(), "a hit must not fill again")

			saved, ok := loadRecord(t, path, "team/app:latest", clock.Now)
			require.True(t, ok)
			require.True(t, fetchedAt.Equal(saved.LastUsedAt), "a hit must not write to disk")
		})
	}
}

func TestCacheModeHeadMissDoesNotRecord(t *testing.T) {
	clock := newTestClock()
	payload := []byte(`{"schemaVersion":2}`)
	descriptor := descriptorFor(ocispec.MediaTypeImageManifest, payload)
	records, _ := newCacheRecords(t, clock)
	handler := newCachePull(t, proxy.ModeCache, fillingStore(descriptor, payload, nil), descriptorStore(descriptor, payload), records)

	response := serve(handler, http.MethodHead, "/v2/team/app/manifests/latest", nil)
	require.Equal(t, http.StatusOK, response.Code)
	require.Zero(t, records.Len())
}

func TestCacheModeFailedFillDoesNotRecord(t *testing.T) {
	clock := newTestClock()
	payload := []byte(`{"schemaVersion":2}`)
	descriptor := descriptorFor(ocispec.MediaTypeImageManifest, payload)
	records, _ := newCacheRecords(t, clock)
	local := fillingStore(descriptor, payload, errors.New("upstream unavailable"))
	handler := newCachePull(t, proxy.ModeCache, local, descriptorStore(descriptor, payload), records)

	response := serve(handler, http.MethodGet, "/v2/team/app/manifests/latest", nil)
	require.NotEqual(t, http.StatusOK, response.Code)
	require.Zero(t, records.Len())
}

func TestProxyModeDoesNotRecordEvenWithRecords(t *testing.T) {
	clock := newTestClock()
	payload := []byte(`{"schemaVersion":2}`)
	descriptor := descriptorFor(ocispec.MediaTypeImageManifest, payload)
	records, _ := newCacheRecords(t, clock)
	handler := newCachePull(t, proxy.ModeProxy, fillingStore(descriptor, payload, nil), descriptorStore(descriptor, payload), records)

	response := serve(handler, http.MethodGet, "/v2/team/app/manifests/latest", nil)
	require.Equal(t, http.StatusOK, response.Code)
	require.Zero(t, records.Len())
}
