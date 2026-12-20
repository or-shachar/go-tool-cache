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

// fakeRemote is a RemoteCache whose Put reads putRead bytes of the body into
// got and then returns putErr; putRes records what Put returned. Get returns
// getOutput as getOutputID, or a miss when getOutputID is empty.
type fakeRemote struct {
	putRead     int64
	putErr      error
	puts        int
	got         bytes.Buffer
	putRes      error
	getOutputID string
	getOutput   string
	gets        int
}

func (f *fakeRemote) Kind() string                { return "fake-remote" }
func (f *fakeRemote) Start(context.Context) error { return nil }
func (f *fakeRemote) Close() error                { return nil }
func (f *fakeRemote) Get(context.Context, string) (string, int64, io.ReadCloser, error) {
	f.gets++
	if f.getOutputID == "" {
		return "", 0, nil, nil
	}
	return f.getOutputID, int64(len(f.getOutput)), io.NopCloser(strings.NewReader(f.getOutput)), nil
}

func (f *fakeRemote) Put(_ context.Context, _, _ string, _ int64, body io.Reader) error {
	f.puts++
	_, err := io.CopyN(&f.got, body, f.putRead)
	if err == nil {
		err = f.putErr
	}
	f.putRes = err
	return err
}

func newTestCombinedCache(t *testing.T, remote RemoteCache, remoteReadOnly bool) (LocalCache, *SimpleDiskCache) {
	t.Helper()
	disk := NewSimpleDiskCache(false, t.TempDir())
	cache := NewCombinedCache(disk, remote, false, remoteReadOnly)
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
		name       string
		remote     *fakeRemote
		wantRemote string
	}{
		{"remote put succeeds", &fakeRemote{putRead: size}, body},
		{"remote put fails after a partial read", &fakeRemote{putRead: 3, putErr: errRemote}, body[:3]},
		{"remote put fails with no read", &fakeRemote{putErr: errRemote}, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cache, disk := newTestCombinedCache(t, tt.remote, false)
			_, err := cache.Put(ctx, "a1", "b2", size, strings.NewReader(body))
			require.NoError(t, err)
			assert.Equal(t, 1, tt.remote.puts)
			assert.Equal(t, tt.wantRemote, tt.remote.got.String(), "bytes the remote Put read")
			assert.Equal(t, tt.remote.putErr, tt.remote.putRes, "result of the remote Put")
			assertDiskEntry(t, disk, "a1", "b2", body)
		})
	}

	t.Run("body read error stores no partial entry", func(t *testing.T) {
		errRead := errors.New("read failed")
		cache, disk := newTestCombinedCache(t, &fakeRemote{putRead: size}, false)
		src := io.MultiReader(strings.NewReader(body[:3]), iotest.ErrReader(errRead))
		_, err := cache.Put(ctx, "a1", "b2", size, src)
		assert.ErrorIs(t, err, errRead)
		entries, err := os.ReadDir(disk.dir)
		require.NoError(t, err)
		assert.Empty(t, entries)
	})

	t.Run("disk put error is returned when the remote put fails too", func(t *testing.T) {
		// The disk cache rejects an empty outputID before it reads the body.
		cache, _ := newTestCombinedCache(t, &fakeRemote{putErr: errRemote}, false)
		_, err := cache.Put(ctx, "a1", "", size, strings.NewReader(body))
		assert.Error(t, err)
	})
}

func TestCombinedCacheRemoteReadOnly(t *testing.T) {
	ctx := context.Background()
	remote := &fakeRemote{putRead: 11, getOutputID: "c3", getOutput: "from remote"}
	cache, disk := newTestCombinedCache(t, remote, true)

	_, err := cache.Put(ctx, "a1", "b2", 11, strings.NewReader("hello world"))
	require.NoError(t, err)
	assert.Zero(t, remote.puts)
	assertDiskEntry(t, disk, "a1", "b2", "hello world")

	// A local miss still reads from the remote cache.
	outputID, _, err := cache.Get(ctx, "d4")
	require.NoError(t, err)
	assert.Equal(t, 1, remote.gets)
	assert.Equal(t, "c3", outputID)
	assertDiskEntry(t, disk, "d4", "c3", "from remote")
}

// The server answers before it reads the body, so net/http can return from
// the remote Put while its transport still reads the body.
func TestCombinedCachePutHTTPEarlyResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)
	cache, disk := newTestCombinedCache(t, NewHttpCache(srv.URL, false), false)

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
