package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

const formattingMarker = ".formatting.json"
const arenaName = "arena.bin"
const indexName = "index.json"

type intent struct {
	Format     int    `json:"format"`
	Pool       string `json:"pool"`
	Capacity   int64  `json:"capacity"`
	BlockBytes int64  `json:"block_bytes"`
}

func (a *Arena) recoverFormat(pool string, capacity, blockBytes int64) error {
	path := filepath.Join(a.root, formattingMarker)
	want := intent{Format: FormatVersion, Pool: pool, Capacity: capacity, BlockBytes: blockBytes}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		_, dataErr := os.Stat(filepath.Join(a.root, arenaName))
		if dataErr == nil {
			return fmt.Errorf("arena exists without an index or format intent")
		}
		if !errors.Is(dataErr, os.ErrNotExist) {
			return dataErr
		}
		if err = writeIntent(a.root, want); err != nil {
			return err
		}
	} else {
		if err != nil {
			return err
		}
		var current intent
		if err = json.Unmarshal(raw, &current); err != nil {
			return fmt.Errorf("read format intent: %w", err)
		}
		if current != want {
			return fmt.Errorf("pending arena format has a different geometry")
		}
	}
	data := filepath.Join(a.root, arenaName)
	info, err := os.Stat(data)
	if errors.Is(err, os.ErrNotExist) {
		if err = a.allocate(capacity); err != nil {
			return err
		}
	} else {
		if err != nil {
			return err
		}
		if info.Size() != capacity {
			return fmt.Errorf("incomplete initial arena length")
		}
	}
	initial := index{
		Version: FormatVersion, Pool: pool, Revision: 1, BlockSize: blockBytes, CapacityBlocks: capacity / blockBytes,
		Pieces: map[string]Piece{}, Released: map[string]Release{},
	}
	if err = a.store(initial); err != nil {
		return err
	}
	return a.finishFormat()
}

func writeIntent(root string, next intent) error {
	tmp, err := os.CreateTemp(root, "format-intent-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if err = json.NewEncoder(tmp).Encode(next); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), filepath.Join(root, formattingMarker)); err != nil {
		return err
	}
	return syncDirectory(root)
}

func (a *Arena) finishFormat() error {
	err := os.Remove(filepath.Join(a.root, formattingMarker))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return syncDirectory(a.root)
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}
