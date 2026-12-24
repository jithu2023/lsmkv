package lsm

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// The manifest records which SSTables are live and at which level. It is
// rewritten in full on every change: write MANIFEST.tmp, fsync it, rename it
// over MANIFEST, fsync the directory. Rename is atomic, so after a crash the
// manifest is either the old version or the new one, never half of each.
type manifest struct {
	NextFile uint64        `json:"next_file"`
	Levels   [][]tableMeta `json:"levels"`
}

func manifestPath(dir string) string { return filepath.Join(dir, "MANIFEST") }

func loadManifest(dir string) (*manifest, error) {
	b, err := os.ReadFile(manifestPath(dir))
	if errors.Is(err, os.ErrNotExist) {
		return &manifest{NextFile: 1, Levels: make([][]tableMeta, numLevels)}, nil
	}
	if err != nil {
		return nil, err
	}
	m := &manifest{}
	if err := json.Unmarshal(b, m); err != nil {
		return nil, fmt.Errorf("%w: manifest: %v", ErrCorrupt, err)
	}
	for len(m.Levels) < numLevels {
		m.Levels = append(m.Levels, nil)
	}
	return m, nil
}

func (m *manifest) save(dir string) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tmp := manifestPath(dir) + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, manifestPath(dir)); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func tablePath(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.sst", num))
}

func walPath(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.log", num))
}
