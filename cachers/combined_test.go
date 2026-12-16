package cachers

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeRemote is a RemoteCache whose Put reads putRead bytes of the body and
// then returns putErr.
type fakeRemote struct {
	putRead int64
	putErr  error
	puts    int
}

func (f *fakeRemote) Kind() string                { return "fake-remote" }
func (f *fakeRemote) Start(context.Context) error { return nil }
func (f *fakeRemote) Close() error                { return nil }
func (f *fakeRemote) Get(context.Context, string) (string, int64, io.ReadCloser, error) {
	return "", 0, nil, nil
}

func (f *fakeRemote) Put(_ context.Context, _, _ string, _ int64, body io.Reader) error {
	f.puts++
	if _, err := io.CopyN(io.Discard, body, f.putRead); err != nil {
		return err
	}
	return f.putErr
}

func newTestCombinedCache(t *testing.T, remote RemoteCache) (LocalCache, *SimpleDiskCache) {
	t.Helper()
	disk := NewSimpleDiskCache(false, t.TempDir())
	cache := NewCombinedCache(disk, remote, false)
	require.NoError(t, cache.Start(context.Background()))
	t.Cleanup(func() { _ = cache.Close() })
	return cache, disk
}

// assertDiskEntry checks that disk holds the complete output of actionID.
func assertDiskEntry(t *testing.T, disk *SimpleDiskCache, actionID, outputID, want string) {
	t.Helper()
	gotOutputID, diskPath, err := disk.Get(context.Background(), actionID)
	require.NoError(t, err)
	assert.Equal(t, outputID, gotOutputID)
	data, err := os.ReadFile(diskPath)
	require.NoError(t, err)
	assert.Equal(t, want, string(data))
}

func TestCombinedCachePut(t *testing.T) {
	ctx := context.Background()
	const body = "hello world"
	size := int64(len(body))
	errRemote := errors.New("remote put failed")

	for _, tt := range []struct {
		name   string
		remote *fakeRemote
	}{
		{"remote put succeeds", &fakeRemote{putRead: size}},
		{"remote put fails after a partial read", &fakeRemote{putRead: 3, putErr: errRemote}},
		{"remote put fails with no read", &fakeRemote{putErr: errRemote}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cache, disk := newTestCombinedCache(t, tt.remote)
			_, err := cache.Put(ctx, "a1", "b2", size, strings.NewReader(body))
			require.NoError(t, err)
			assert.Equal(t, 1, tt.remote.puts)
			assertDiskEntry(t, disk, "a1", "b2", body)
		})
	}

	t.Run("body read error stores no partial entry", func(t *testing.T) {
		errRead := errors.New("read failed")
		cache, disk := newTestCombinedCache(t, &fakeRemote{putRead: size})
		src := io.MultiReader(strings.NewReader(body[:3]), iotest.ErrReader(errRead))
		_, err := cache.Put(ctx, "a1", "b2", size, src)
		assert.ErrorIs(t, err, errRead)
		entries, err := os.ReadDir(disk.dir)
		require.NoError(t, err)
		assert.Empty(t, entries)
	})

	t.Run("disk put error is returned when the remote put fails too", func(t *testing.T) {
		// The disk cache rejects an empty outputID before it reads the body.
		cache, _ := newTestCombinedCache(t, &fakeRemote{putErr: errRemote})
		_, err := cache.Put(ctx, "a1", "", size, strings.NewReader(body))
		assert.Error(t, err)
	})
}

// The server answers before it reads the body, so net/http can return from
// the remote Put while its transport still reads the body.
func TestCombinedCachePutHTTPEarlyResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)
	cache, disk := newTestCombinedCache(t, NewHttpCache(srv.URL, false))

	ctx := context.Background()
	for i := range 20 {
		data := make([]byte, 1<<20+i)
		_, _ = rand.NewChaCha8([32]byte{byte(i)}).Read(data)
		actionID, outputID := fmt.Sprintf("a%d", i), fmt.Sprintf("%04x", i)
		_, err := cache.Put(ctx, actionID, outputID, int64(len(data)), bytes.NewReader(data))
		require.NoError(t, err, "put %d", i)
		_, diskPath, err := disk.Get(ctx, actionID)
		require.NoError(t, err)
		got, err := os.ReadFile(diskPath)
		require.NoError(t, err)
		assert.Equal(t, sha256.Sum256(data), sha256.Sum256(got), "put %d", i)
	}
}
