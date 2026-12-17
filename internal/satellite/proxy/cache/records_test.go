package cache_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/container-registry/harbor-satellite/internal/satellite/proxy/cache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newRecords(t *testing.T, clock *fakeClock) (*cache.Records, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cache-records.json")
	records, err := cache.Load(path, clock.Now)
	require.NoError(t, err)
	return records, path
}

func TestRecordFillCreatesRecord(t *testing.T) {
	clock := newFakeClock()
	records, _ := newRecords(t, clock)

	records.RecordFill("library/nginx:1.25")

	record, ok := records.Get("library/nginx:1.25")
	require.True(t, ok)
	require.Equal(t, clock.Now(), record.FetchedAt)
	require.Equal(t, clock.Now(), record.LastUsedAt)
}

func TestMarkUsedUpdatesLastUsedOnly(t *testing.T) {
	clock := newFakeClock()
	records, _ := newRecords(t, clock)
	records.RecordFill("library/nginx:1.25")
	fetchedAt := clock.Now()

	clock.Advance(time.Hour)
	records.MarkUsed("library/nginx:1.25")

	record, ok := records.Get("library/nginx:1.25")
	require.True(t, ok)
	require.Equal(t, fetchedAt, record.FetchedAt)
	require.Equal(t, clock.Now(), record.LastUsedAt)
}

func TestMarkUsedIgnoresUnknownReference(t *testing.T) {
	records, _ := newRecords(t, newFakeClock())

	records.MarkUsed("library/nginx:1.25")

	_, ok := records.Get("library/nginx:1.25")
	require.False(t, ok)
}

func TestRecordsAreIndependentPerReference(t *testing.T) {
	clock := newFakeClock()
	records, _ := newRecords(t, clock)
	records.RecordFill("library/nginx:1.25")
	nginxFetched := clock.Now()

	clock.Advance(time.Hour)
	records.RecordFill("library/redis@sha256:" + fmt.Sprintf("%064d", 1))
	clock.Advance(time.Hour)
	records.MarkUsed("library/nginx:1.25")

	nginx, ok := records.Get("library/nginx:1.25")
	require.True(t, ok)
	require.Equal(t, nginxFetched, nginx.FetchedAt)
	require.Equal(t, clock.Now(), nginx.LastUsedAt)

	redis, ok := records.Get("library/redis@sha256:" + fmt.Sprintf("%064d", 1))
	require.True(t, ok)
	require.Equal(t, nginxFetched.Add(time.Hour), redis.FetchedAt)
	require.Equal(t, nginxFetched.Add(time.Hour), redis.LastUsedAt)
}

func TestSaveAndLoadPreservesRecords(t *testing.T) {
	clock := newFakeClock()
	records, path := newRecords(t, clock)
	records.RecordFill("library/nginx:1.25")
	clock.Advance(time.Hour)
	records.RecordFill("library/redis:7")
	clock.Advance(time.Hour)
	records.MarkUsed("library/nginx:1.25")
	require.NoError(t, records.Save())

	loaded, err := cache.Load(path, clock.Now)
	require.NoError(t, err)
	for _, reference := range []string{"library/nginx:1.25", "library/redis:7"} {
		want, ok := records.Get(reference)
		require.True(t, ok)
		got, ok := loaded.Get(reference)
		require.True(t, ok, reference)
		require.True(t, want.FetchedAt.Equal(got.FetchedAt), reference)
		require.True(t, want.LastUsedAt.Equal(got.LastUsedAt), reference)
	}
}

func TestLoadMissingFileStartsEmpty(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache-records.json")

	records, err := cache.Load(path, newFakeClock().Now)
	require.NoError(t, err)
	require.Zero(t, records.Len())
}

func TestLoadCorruptedFileReturnsError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache-records.json")
	require.NoError(t, os.WriteFile(path, []byte("{not json"), 0o600))

	_, err := cache.Load(path, newFakeClock().Now)
	require.Error(t, err)
}

func TestMarkUsedDoesNotWriteToDisk(t *testing.T) {
	clock := newFakeClock()
	records, path := newRecords(t, clock)
	records.RecordFill("library/nginx:1.25")
	require.NoError(t, records.Save())
	savedAt := clock.Now()

	clock.Advance(time.Hour)
	records.MarkUsed("library/nginx:1.25")

	onDisk, err := cache.Load(path, clock.Now)
	require.NoError(t, err)
	record, ok := onDisk.Get("library/nginx:1.25")
	require.True(t, ok)
	require.True(t, savedAt.Equal(record.LastUsedAt))
}

func TestRepeatFillResetsBothTimestamps(t *testing.T) {
	clock := newFakeClock()
	records, _ := newRecords(t, clock)
	records.RecordFill("library/nginx:latest")

	clock.Advance(time.Hour)
	records.MarkUsed("library/nginx:latest")
	clock.Advance(time.Hour)
	records.RecordFill("library/nginx:latest")

	record, ok := records.Get("library/nginx:latest")
	require.True(t, ok)
	require.Equal(t, clock.Now(), record.FetchedAt)
	require.Equal(t, clock.Now(), record.LastUsedAt)
}

func TestRecordsAreSafeForConcurrentUse(t *testing.T) {
	clock := newFakeClock()
	records, _ := newRecords(t, clock)

	var wg sync.WaitGroup
	for i := range 20 {
		reference := fmt.Sprintf("library/app:%d", i%5)
		wg.Add(3)
		go func() {
			defer wg.Done()
			records.RecordFill(reference)
		}()
		go func() {
			defer wg.Done()
			records.MarkUsed(reference)
			records.Get(reference)
		}()
		go func() {
			defer wg.Done()
			assert.NoError(t, records.Save())
		}()
	}
	wg.Wait()

	require.Equal(t, 5, records.Len())
	require.NoError(t, records.Save())
}

func readRecordsFile(t *testing.T, path string, now func() time.Time) *cache.Records {
	t.Helper()
	records, err := cache.Load(path, now)
	require.NoError(t, err)
	return records
}

func TestNewStartsEmptyWithoutReadingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache-records.json")
	require.NoError(t, os.WriteFile(path, []byte("{not json"), 0o600))

	records := cache.New(path, newFakeClock().Now)
	require.Zero(t, records.Len())
}

func TestRunSavesChangesPeriodically(t *testing.T) {
	clock := newFakeClock()
	records, path := newRecords(t, clock)
	records.RecordFill("library/nginx:1.25")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go records.Run(ctx, 10*time.Millisecond)

	require.Eventually(t, func() bool {
		_, ok := readRecordsFile(t, path, clock.Now).Get("library/nginx:1.25")
		return ok
	}, time.Second, 5*time.Millisecond)

	clock.Advance(time.Hour)
	records.MarkUsed("library/nginx:1.25")
	require.Eventually(t, func() bool {
		record, _ := readRecordsFile(t, path, clock.Now).Get("library/nginx:1.25")
		return record.LastUsedAt.Equal(clock.Now())
	}, time.Second, 5*time.Millisecond)
}

func TestRunSkipsSaveWhenNothingChanged(t *testing.T) {
	records, path := newRecords(t, newFakeClock())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go records.Run(ctx, 5*time.Millisecond)

	require.Never(t, func() bool {
		_, err := os.Stat(path)
		return err == nil
	}, 50*time.Millisecond, 5*time.Millisecond)
}

func TestRunStopsWhenContextIsCancelled(t *testing.T) {
	records, _ := newRecords(t, newFakeClock())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		records.Run(ctx, time.Hour)
		close(done)
	}()

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return after its context was cancelled")
	}
}
