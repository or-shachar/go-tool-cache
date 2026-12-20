package cachers

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"sync"

	"golang.org/x/sync/errgroup"
)

// CombinedCache is a LocalCache that wraps a LocalCache and a RemoteCache.
// It also keeps times for the remote cache Download/Uploads
type CombinedCache struct {
	verbose     bool
	localCache  LocalCache
	remoteCache RemoteCache
	putsMetrics *timeKeeper
	getsMetrics *timeKeeper

	// remoteReadOnly turns off remote puts: Put writes only the local cache.
	remoteReadOnly bool
}

var _ LocalCache = &CombinedCache{}

func NewCombinedCache(localCache LocalCache, remoteCache RemoteCache, verbose, remoteReadOnly bool) LocalCache {
	cache := &CombinedCache{
		verbose:        verbose,
		localCache:     localCache,
		remoteCache:    remoteCache,
		putsMetrics:    newTimeKeeper(),
		getsMetrics:    newTimeKeeper(),
		remoteReadOnly: remoteReadOnly,
	}
	if verbose {
		cache.localCache = NewLocalCacheStates(localCache)
		cache.remoteCache = NewRemoteCacheStats(remoteCache)
		return NewLocalCacheStates(cache)
	}
	return cache
}

func (l *CombinedCache) Kind() string {
	return "combined"
}

func (l *CombinedCache) Start(ctx context.Context) error {
	err := l.localCache.Start(ctx)
	if err != nil {
		return fmt.Errorf("local cache start failed: %w", err)
	}
	err = l.remoteCache.Start(ctx)
	if err != nil {
		_ = l.localCache.Close()
		return fmt.Errorf("remote cache start failed: %w", err)
	}
	l.putsMetrics.Start(ctx)
	l.getsMetrics.Start(ctx)
	if l.verbose && l.remoteReadOnly {
		log.Printf("[%s]\tread-only mode: remote puts are off", l.remoteCache.Kind())
	}
	return nil
}

func (l *CombinedCache) Get(ctx context.Context, actionID string) (string, string, error) {
	outputID, diskPath, err := l.localCache.Get(ctx, actionID)
	if err == nil && outputID != "" {
		return outputID, diskPath, nil
	}
	outputID, size, output, err := l.remoteCache.Get(ctx, actionID)
	if err != nil {
		return "", "", err
	}
	if outputID == "" {
		return "", "", nil
	}
	diskPath, err = l.getsMetrics.DoWithMeasure(size, func() (string, error) {
		defer output.Close() //nolint:errcheck
		return l.localCache.Put(ctx, actionID, outputID, size, output)
	})
	if err != nil {
		return "", "", err
	}
	return outputID, diskPath, nil
}

func (l *CombinedCache) Put(ctx context.Context, actionID, outputID string, size int64, body io.Reader) (diskPath string, err error) {
	pr, pw := io.Pipe()
	wg, _ := errgroup.WithContext(ctx)
	wg.Go(func() error {
		var putBody io.Reader = pr
		if size == 0 {
			putBody = bytes.NewReader(nil)
		}
		var err2 error
		diskPath, err2 = l.localCache.Put(ctx, actionID, outputID, size, putBody)
		// If the disk Put returned before the end of the body, fail the
		// writes that are left instead of blocking them.
		_ = pr.CloseWithError(err2)
		return err2
	})

	var putBody io.Reader
	var guard *guardedReader
	if size == 0 {
		// Special case the empty file so NewRequest sets "Content-Length: 0",
		// as opposed to thinking we didn't set it and not being able to sniff its size
		// from the type.
		putBody = bytes.NewReader(nil)
	} else {
		guard = &guardedReader{r: io.TeeReader(body, pw)}
		putBody = guard
	}
	var remoteErr error
	if !l.remoteReadOnly {
		// tolerate remote write errors
		_, remoteErr = l.putsMetrics.DoWithMeasure(size, func() (string, error) {
			e := l.remoteCache.Put(ctx, actionID, outputID, size, putBody)
			return "", e
		})
	}
	if guard != nil {
		// The remote Put can return before it reads the whole body, for
		// example on an error, and in read-only mode it does not run. Stop
		// its reads, then copy the rest so that the disk Put gets all of it,
		// or pass a read error on so that the disk Put fails.
		guard.stop()
		_, err := io.Copy(io.Discard, guard.r)
		_ = pw.CloseWithError(err)
	}
	if remoteErr != nil && l.verbose {
		log.Printf("[%s]\tput error: %v", l.remoteCache.Kind(), remoteErr)
	}
	_ = pw.Close()
	if err := wg.Wait(); err != nil {
		log.Printf("[%s]\terror: %v", l.localCache.Kind(), err)
		return "", err
	}
	return diskPath, nil

}

// guardedReader passes reads to r until stop is called; after that, Read
// returns io.ErrClosedPipe. A remote Put can return while another goroutine
// still reads its body (net/http can return the response before it has sent
// the whole request body). When stop returns, no such read is in progress and
// none can start, so the caller can read r safely.
type guardedReader struct {
	mu      sync.Mutex
	r       io.Reader
	stopped bool
}

func (g *guardedReader) Read(p []byte) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped {
		return 0, io.ErrClosedPipe
	}
	return g.r.Read(p)
}

func (g *guardedReader) stop() {
	g.mu.Lock()
	g.stopped = true
	g.mu.Unlock()
}

func (l *CombinedCache) Close() error {
	var errAll error
	if err := l.localCache.Close(); err != nil {
		errAll = errors.Join(fmt.Errorf("local cache stop failed: %w", err), errAll)
	}
	if err := l.remoteCache.Close(); err != nil {
		errAll = errors.Join(fmt.Errorf("remote cache stop failed: %w", err), errAll)
	}
	if err := l.putsMetrics.Stop(); err != nil {
		errAll = errors.Join(fmt.Errorf("puts metrics stop failed: %w", err), errAll)
	}
	if err := l.getsMetrics.Stop(); err != nil {
		errAll = errors.Join(fmt.Errorf("gets metrics stop failed: %w", err), errAll)
	}
	if l.verbose {
		log.Printf("[%s]\tDownloads: %s, Uploads %s", l.remoteCache.Kind(), l.getsMetrics.Summary(), l.putsMetrics.Summary())
	}
	return errAll
}

// VisitCounts walks the wrapped local and remote caches so a top-level
// collector sees per-layer counts (via the stats wrappers, when present).
// CombinedCache itself holds no Counts.
func (l *CombinedCache) VisitCounts(fn func(kind string, c *Counts)) {
	if v, ok := l.localCache.(CountsVisitor); ok {
		v.VisitCounts(fn)
	}
	if v, ok := l.remoteCache.(CountsVisitor); ok {
		v.VisitCounts(fn)
	}
}
