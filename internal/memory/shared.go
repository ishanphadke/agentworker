package memory

import (
	"context"
	"path/filepath"
	"sync"
)

// shared is this process's open stores by directory. It is package state
// because what it stands for is the process's: the directory's lock admits
// one handle per process, whoever in it is asking.
var shared = struct {
	mu   sync.Mutex
	dirs map[string]*sharedDir
}{dirs: map[string]*sharedDir{}}

// sharedDir is one directory's store and how many handles are out on it.
type sharedDir struct {
	// sem is held while the store is opened, closed or counted. It is a
	// channel so that waiting for another caller's open ends with ctx.
	sem   chan struct{}
	store *Store
	users int
}

// OpenShared is Open with the default options for a process that runs
// several things at once over one directory. The first caller opens the
// store, the ones that come while it is open share it, and it closes with
// the last of them, so the directory is held only while something here is
// using it.
//
// Sharing is safe because nothing about a run is in the Store: a run is a
// branch, every operation names the one it is for, and operations take
// turns. What two runs wrote to one group meets in Merge, which refuses to
// clobber.
func OpenShared(ctx context.Context, dir string) (*Store, error) {
	key, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	// Two names for one directory are one lock.
	if real, err := filepath.EvalSymlinks(key); err == nil {
		key = real
	}

	shared.mu.Lock()
	d := shared.dirs[key]
	if d == nil {
		d = &sharedDir{sem: make(chan struct{}, 1)}
		shared.dirs[key] = d
	}
	shared.mu.Unlock()

	select {
	case d.sem <- struct{}{}:
		defer func() { <-d.sem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if d.store == nil {
		s, err := Open(ctx, dir, Options{})
		if err != nil {
			return nil, err
		}
		d.store = s
	}
	d.users++

	handle := *d.store
	handle.release = sync.OnceValue(d.leave)
	return &handle, nil
}

// leave gives back one handle, and closes the store with the last. The
// next opener waits for the close, rather than meeting its lock.
func (d *sharedDir) leave() error {
	d.sem <- struct{}{}
	defer func() { <-d.sem }()
	if d.users--; d.users > 0 {
		return nil
	}
	s := d.store
	d.store = nil
	return s.Close()
}
