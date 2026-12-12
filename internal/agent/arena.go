package agent

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"poolballast/internal/wire"
)

type Arena struct {
	mu             sync.RWMutex
	root           string
	file           *os.File
	lock           *os.File
	state          index
	closed         bool
	storageFailure error
}

func Open(root, pool string, capacity, blockSize int64) (*Arena, error) {
	if !wire.Name(pool) || blockSize < 512 || blockSize > 1<<20 || blockSize&(blockSize-1) != 0 ||
		capacity <= 0 || capacity%blockSize != 0 || capacity > MaxArenaBytes {
		return nil, fmt.Errorf("invalid pool, capacity or block size")
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(root, "arena.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("arena already open: %w", err)
	}
	a := &Arena{root: root, lock: lock}
	if err = a.openIndex(pool, capacity, blockSize); err != nil {
		a.Close()
		return nil, err
	}
	return a, nil
}

func (a *Arena) openIndex(pool string, capacity, blockSize int64) error {
	path := filepath.Join(a.root, indexName)
	encoded, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		if err = a.recoverFormat(pool, capacity, blockSize); err != nil {
			return err
		}
	} else {
		if err != nil {
			return err
		}
		if err = json.Unmarshal(encoded, &a.state); err != nil {
			return fmt.Errorf("read arena index: %w", err)
		}
		if a.state.Pool != pool || a.state.BlockSize != blockSize || a.state.CapacityBlocks != capacity/blockSize {
			return fmt.Errorf("existing arena geometry differs from the configured pool")
		}
		if err = a.state.validate(); err != nil {
			return err
		}
		if err = a.finishFormat(); err != nil {
			return err
		}
	}
	a.file, err = os.OpenFile(filepath.Join(a.root, arenaName), os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	stat, err := a.file.Stat()
	if err != nil {
		return err
	}
	if stat.Size() != capacity {
		return fmt.Errorf("arena has %d bytes, expected %d", stat.Size(), capacity)
	}
	return nil
}

func (a *Arena) allocate(capacity int64) error {
	// A formatted empty arena contains real allocated blocks from its first use.
	tmp, err := os.CreateTemp(a.root, "format-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	buffer := bytes.Repeat([]byte{0xa7}, wire.MaxChunk)
	for written := int64(0); written < capacity; {
		length := min(int64(len(buffer)), capacity-written)
		n, writeErr := tmp.Write(buffer[:length])
		if writeErr != nil {
			return writeErr
		}
		written += int64(n)
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), filepath.Join(a.root, arenaName)); err != nil {
		return err
	}
	return syncDirectory(a.root)
}

func (a *Arena) store(next index) error {
	tmp, err := os.CreateTemp(a.root, "index-")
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
	directory, err := os.Open(a.root)
	if err != nil {
		return err
	}
	defer directory.Close()
	if err = os.Rename(tmp.Name(), filepath.Join(a.root, indexName)); err != nil {
		return err
	}
	// After the rename, no requests may observe the old in-memory version.
	a.state = next
	if err = directory.Sync(); err != nil {
		a.storageFailure = err
		return err
	}
	return nil
}

func (a *Arena) next() index {
	next := a.state
	next.Revision++
	next.Pieces = maps.Clone(a.state.Pieces)
	next.Released = maps.Clone(a.state.Released)
	return next
}

func (a *Arena) status() error {
	if a.closed {
		return wire.Unavailable("arena closed")
	}
	if a.storageFailure != nil {
		return wire.Unavailable("arena needs a storage restart")
	}
	return nil
}

func (a *Arena) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil
	}
	a.closed = true
	var err error
	if a.file != nil {
		err = a.file.Close()
	}
	if a.lock != nil {
		err = errors.Join(err, a.lock.Close())
	}
	return err
}

func (a *Arena) Reserve(token string, size int64) (Piece, error) {
	if !wire.Name(token) || size <= 0 || size > wire.MaxObject {
		return Piece{}, wire.Bad("invalid token or size")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.status(); err != nil {
		return Piece{}, err
	}
	if _, ok := a.state.Released[token]; ok {
		return Piece{}, wire.Conflict("token already released")
	}
	if p, ok := a.state.Pieces[token]; ok {
		if p.Size != size {
			return Piece{}, wire.Conflict("token has a different size")
		}
		return p, nil
	}
	blocks := (size-1)/a.state.BlockSize + 1
	for _, hole := range a.state.inventory().Holes {
		if hole.Blocks < blocks {
			continue
		}
		now := time.Now().UTC()
		p := Piece{Token: token, Size: size, Start: hole.Start, Blocks: blocks, CreatedAt: now, ModifiedAt: now}
		next := a.next()
		next.Pieces[token] = p
		if err := a.store(next); err != nil {
			return Piece{}, err
		}
		return p, nil
	}
	return Piece{}, wire.Full("no contiguous extent large enough")
}

func (a *Arena) inspect(token string) (Piece, error) {
	p, ok := a.state.Pieces[token]
	if !ok {
		return Piece{}, wire.Missing("physical piece not found")
	}
	return p, nil
}

func (a *Arena) Piece(token string) (Piece, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if err := a.status(); err != nil {
		return Piece{}, err
	}
	return a.inspect(token)
}

func (a *Arena) Inventory() (Inventory, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if err := a.status(); err != nil {
		return Inventory{}, err
	}
	return a.state.inventory(), nil
}

func (a *Arena) Write(token string, offset int64, data []byte) (Piece, error) {
	if len(data) == 0 || len(data) > wire.MaxChunk || offset < 0 {
		return Piece{}, wire.Bad("invalid chunk")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.status(); err != nil {
		return Piece{}, err
	}
	p, err := a.inspect(token)
	if err != nil {
		return Piece{}, err
	}
	length := int64(len(data))
	if offset > p.Size || length > p.Size-offset {
		return Piece{}, wire.Bad("chunk exceeds piece")
	}
	if offset > p.Written {
		return Piece{}, wire.Conflict("chunk would leave an unwritten gap")
	}
	at := p.Start*a.state.BlockSize + offset
	if offset < p.Written {
		if length > p.Written-offset {
			return Piece{}, wire.Conflict("chunk crosses the write cursor")
		}
		old := make([]byte, len(data))
		if _, err = a.file.ReadAt(old, at); err != nil {
			return Piece{}, err
		}
		if !bytes.Equal(old, data) {
			return Piece{}, wire.Conflict("different bytes already stored")
		}
		return p, nil
	}
	if p.Sealed() {
		return Piece{}, wire.Conflict("piece sealed")
	}
	if _, err = a.file.WriteAt(data, at); err != nil {
		return Piece{}, err
	}
	if err = a.file.Sync(); err != nil {
		return Piece{}, err
	}
	next := a.next()
	p.Written += length
	p.ModifiedAt = time.Now().UTC()
	next.Pieces[token] = p
	if err = a.store(next); err != nil {
		return Piece{}, err
	}
	return p, nil
}

func (a *Arena) Seal(token string) (Piece, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.status(); err != nil {
		return Piece{}, err
	}
	p, err := a.inspect(token)
	if err != nil {
		return Piece{}, err
	}
	if p.Sealed() {
		return p, nil
	}
	if p.Written != p.Size {
		return Piece{}, wire.Conflict("piece is incomplete")
	}
	digest, err := a.digest(p)
	if err != nil {
		return Piece{}, err
	}
	next := a.next()
	p.Digest = digest
	p.ModifiedAt = time.Now().UTC()
	next.Pieces[token] = p
	if err = a.store(next); err != nil {
		return Piece{}, err
	}
	return p, nil
}

func (a *Arena) digest(p Piece) (string, error) {
	hash := sha256.New()
	region := io.NewSectionReader(a.file, p.Start*a.state.BlockSize, p.Size)
	if n, err := io.Copy(hash, region); err != nil || n != p.Size {
		return "", errors.Join(err, io.ErrUnexpectedEOF)
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func (a *Arena) Read(token string, offset, limit int64) ([]byte, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if err := a.status(); err != nil {
		return nil, err
	}
	p, err := a.inspect(token)
	if err != nil {
		return nil, err
	}
	if !p.Sealed() {
		return nil, wire.Conflict("piece is staged")
	}
	if offset < 0 || offset > p.Size || limit < 0 || limit > wire.MaxChunk {
		return nil, wire.Bad("invalid read range")
	}
	data := make([]byte, min(limit, p.Size-offset))
	if len(data) > 0 {
		if _, err = a.file.ReadAt(data, p.Start*a.state.BlockSize+offset); err != nil {
			return nil, err
		}
	}
	return data, nil
}

// ReadPrefix returns staged bytes at or below the durable write cursor. It is
// used to copy an upload that is still in progress, so unlike Read it does not
// require a sealed piece.
func (a *Arena) ReadPrefix(token string, offset, limit int64) ([]byte, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if err := a.status(); err != nil {
		return nil, err
	}
	p, err := a.inspect(token)
	if err != nil {
		return nil, err
	}
	if offset < 0 || offset > p.Written || limit < 0 || limit > wire.MaxChunk {
		return nil, wire.Bad("invalid prefix range")
	}
	data := make([]byte, min(limit, p.Written-offset))
	if len(data) > 0 {
		if _, err = a.file.ReadAt(data, p.Start*a.state.BlockSize+offset); err != nil {
			return nil, err
		}
	}
	return data, nil
}

func (a *Arena) Verify(token string) (string, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if err := a.status(); err != nil {
		return "", err
	}
	p, err := a.inspect(token)
	if err != nil {
		return "", err
	}
	if !p.Sealed() {
		return "", wire.Conflict("piece is staged")
	}
	return a.digest(p)
}

func (a *Arena) Release(token string) (Release, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.status(); err != nil {
		return Release{}, err
	}
	if record, ok := a.state.Released[token]; ok {
		return record, nil
	}
	p, err := a.inspect(token)
	if err != nil {
		return Release{}, err
	}
	result := Release{token, p.Blocks, time.Now().UTC()}
	next := a.next()
	delete(next.Pieces, token)
	next.Released[token] = result
	return result, a.store(next)
}
