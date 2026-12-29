package memory

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// Runs going at once over one directory each get a handle that works, write
// without losing anything, and close without closing it under the others.
// Once all have closed, the directory is free.
func TestOpenSharedGivesEachRunAHandleAndFreesTheDirectoryAfterTheLast(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	const runs = 5
	var wg sync.WaitGroup
	for i := range runs {
		wg.Go(func() {
			if err := func() error {
				s, err := OpenShared(ctx, []string{dir, link}[i%2])
				if err != nil {
					return err
				}
				defer s.Close()
				if err := s.CreateGroup(ctx, "notes"); err != nil {
					return err
				}
				run, err := s.Fork(ctx, "notes", fmt.Sprint("t", i))
				if err != nil {
					return err
				}
				if _, _, err := s.PutRecord(ctx, run, Origin{Thread: run.Thread}, fmt.Sprintf("fact number %d", i)); err != nil {
					return err
				}
				return s.Merge(ctx, run)
			}(); err != nil {
				t.Errorf("run %d: %v", i, err)
			}
		})
	}
	wg.Wait()

	s, err := OpenShared(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	other, err := OpenShared(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	// Closing twice gives back one handle, not two.
	s.Close()
	s.Close()
	records, err := other.Records(ctx, "notes")
	if err != nil || len(records) != runs {
		t.Errorf("the group holds %d records (err %v), want %d", len(records), err, runs)
	}
	other.Close()

	if _, err := os.Stat(filepath.Join(dir, holderName)); !os.IsNotExist(err) {
		t.Errorf("the directory still names a holder after the last close: %v", err)
	}
	alone, err := Open(ctx, dir, Options{})
	if err != nil {
		t.Fatalf("opening the directory after the last close: %v", err)
	}
	alone.Close()
}
