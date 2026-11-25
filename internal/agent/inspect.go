package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"poolballast/internal/wire"
)

type InspectOptions struct {
	Digest bool
	After  string
	Limit  int
}

type DiskReport struct {
	Pool               string      `json:"pool"`
	Format             int         `json:"format"`
	Revision           uint64      `json:"revision"`
	CapacityBytes      int64       `json:"capacity_bytes"`
	FileBytes          int64       `json:"file_bytes"`
	FileAllocatedBytes int64       `json:"file_allocated_bytes"`
	UsedBlocks         int64       `json:"used_blocks"`
	FreeBlocks         int64       `json:"free_blocks"`
	LargestExtent      int64       `json:"largest_extent"`
	SealedPieces       int         `json:"sealed_pieces"`
	StagedPieces       int         `json:"staged_pieces"`
	ReleaseRecords     int         `json:"release_records"`
	Pieces             []DiskPiece `json:"pieces"`
	Issues             []DiskIssue `json:"issues"`
	Next               string      `json:"next,omitempty"`
	InspectedAt        time.Time   `json:"inspected_at"`
}

type DiskIssue struct {
	Code    string `json:"code"`
	Token   string `json:"token,omitempty"`
	Message string `json:"message"`
}

type DiskPiece struct {
	Piece
	ReadBytes    int64  `json:"read_bytes,omitempty"`
	ActualDigest string `json:"actual_digest,omitempty"`
	Verified     bool   `json:"verified"`
}

// Inspect examines an offline arena without changing its index, contents or
// timestamps stored in receipts. A shared lock prevents an Agent from opening
// the arena while the index and physical file are being compared.
func Inspect(ctx context.Context, root string, opts InspectOptions) (DiskReport, error) {
	if opts.Limit < 1 || opts.Limit > 4096 || (opts.After != "" && !wire.Name(opts.After)) {
		return DiskReport{}, fmt.Errorf("invalid offline inspection cursor")
	}
	lock, err := os.Open(filepath.Join(root, "arena.lock"))
	if err != nil {
		return DiskReport{}, err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		return DiskReport{}, fmt.Errorf("stop the agent before offline inspection: %w", err)
	}

	current, err := readIndex(filepath.Join(root, "index.json"))
	if err != nil {
		return DiskReport{}, err
	}
	if err = current.validate(); err != nil {
		return DiskReport{}, err
	}
	f, err := os.Open(filepath.Join(root, "arena.bin"))
	if err != nil {
		return DiskReport{}, err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return DiskReport{}, err
	}
	out := describe(current, stat)
	if stat.Size() != out.CapacityBytes {
		out.Issues = append(out.Issues, DiskIssue{
			Code: "arena_length", Message: fmt.Sprintf("arena is %d bytes, index expects %d", stat.Size(), out.CapacityBytes),
		})
	}
	keys := make([]string, 0, len(current.Pieces))
	for key := range current.Pieces {
		if key > opts.After {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	if len(keys) > opts.Limit {
		out.Next = keys[opts.Limit-1]
		keys = keys[:opts.Limit]
	}
	for _, token := range keys {
		if err = ctx.Err(); err != nil {
			return out, err
		}
		piece := DiskPiece{Piece: current.Pieces[token]}
		if opts.Digest && piece.Sealed() {
			out.inspectDigest(ctx, f, current.BlockSize, &piece)
		}
		out.Pieces = append(out.Pieces, piece)
	}
	return out, ctx.Err()
}

func readIndex(path string) (index, error) {
	var current index
	f, err := os.Open(path)
	if err != nil {
		return current, err
	}
	defer f.Close()
	d := json.NewDecoder(io.LimitReader(f, 128<<20))
	if err = d.Decode(&current); err != nil {
		return current, fmt.Errorf("decode physical index: %w", err)
	}
	if err = d.Decode(new(any)); err != io.EOF {
		return current, fmt.Errorf("trailing data in physical index")
	}
	if current.BlockSize < 512 || current.BlockSize > 1<<20 || current.BlockSize&(current.BlockSize-1) != 0 ||
		current.CapacityBlocks < 1 || current.CapacityBlocks > MaxArenaBytes/current.BlockSize {
		return current, fmt.Errorf("physical index describes unsupported geometry")
	}
	return current, nil
}

func describe(current index, stat os.FileInfo) DiskReport {
	view := current.inventory()
	result := DiskReport{
		Pool: current.Pool, Format: current.Version, Revision: current.Revision,
		CapacityBytes: current.BlockSize * current.CapacityBlocks, FileBytes: stat.Size(),
		UsedBlocks: view.UsedBlocks, FreeBlocks: view.FreeBlocks, LargestExtent: view.LargestFree,
		ReleaseRecords: len(current.Released), Pieces: []DiskPiece{}, Issues: []DiskIssue{},
		InspectedAt: time.Now().UTC(),
	}
	if physical, ok := stat.Sys().(*syscall.Stat_t); ok {
		result.FileAllocatedBytes = physical.Blocks * 512
	}
	for _, p := range view.Pieces {
		if p.Sealed() {
			result.SealedPieces++
		} else {
			result.StagedPieces++
		}
	}
	return result
}

func (r *DiskReport) inspectDigest(ctx context.Context, file io.ReaderAt, blockSize int64, piece *DiskPiece) {
	hash, n, err := readDigest(ctx, file, piece.Start*blockSize, piece.Size)
	piece.ReadBytes = n
	piece.ActualDigest = hash
	if err != nil {
		r.Issues = append(r.Issues, DiskIssue{Code: "piece_unreadable", Token: piece.Token, Message: err.Error()})
		return
	}
	if hash != piece.Digest {
		r.Issues = append(r.Issues, DiskIssue{Code: "digest_mismatch", Token: piece.Token, Message: "physical digest differs from sealed digest"})
		return
	}
	piece.Verified = true
}

func readDigest(ctx context.Context, store io.ReaderAt, offset, length int64) (string, int64, error) {
	hash := sha256.New()
	r := io.NewSectionReader(store, offset, length)
	var count int64
	buffer := make([]byte, 128<<10)
	for count < length {
		if err := ctx.Err(); err != nil {
			return "", count, err
		}
		n, err := r.Read(buffer[:min(length-count, int64(len(buffer)))])
		if n > 0 {
			_, _ = hash.Write(buffer[:n])
			count += int64(n)
		}
		if err != nil && (!errors.Is(err, io.EOF) || count != length) {
			return "", count, fmt.Errorf("read physical digest after %d of %d bytes: %w", count, length, err)
		}
	}
	return hex.EncodeToString(hash.Sum(nil)), count, nil
}
