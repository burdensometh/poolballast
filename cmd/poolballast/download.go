package main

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
	"strconv"

	"poolballast/internal/catalog"
	"poolballast/internal/wire"
)

type downloadResult struct {
	Object          catalog.Object `json:"object"`
	Output          string         `json:"output"`
	Bytes           int64          `json:"bytes"`
	Digest          string         `json:"digest"`
	PoolTransitions []string       `json:"pools_observed"`
}

type downloadOptions struct {
	name       string
	path       string
	generation int64
	partSize   int64
	replace    bool
}

func downloadFile(ctx context.Context, args []string) error {
	cfg := flags("get")
	address := cfg.String("url", env("BALLAST_URL", "http://127.0.0.1:8100"), "control URL")
	options := downloadOptions{}
	cfg.StringVar(&options.name, "name", "", "object name")
	cfg.StringVar(&options.path, "output", "", "destination file")
	cfg.Int64Var(&options.generation, "generation", 0, "required generation, or zero for current")
	cfg.Int64Var(&options.partSize, "part-bytes", wire.MaxChunk, "maximum bytes in one range request")
	cfg.BoolVar(&options.replace, "replace", false, "atomically replace an existing destination after verifying the object")
	if err := cfg.Parse(args); err != nil {
		return err
	}
	if cfg.NArg() != 0 || !wire.Name(options.name) || options.path == "" || options.path == "-" ||
		options.partSize < 1 || options.partSize > wire.MaxChunk || options.generation < 0 {
		return fmt.Errorf("get requires -name, -output and a valid range request size")
	}
	client, err := newAPI(*address)
	if err != nil {
		return err
	}
	result, err := client.download(ctx, options)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

func (c apiClient) loadObject(ctx context.Context, name string, generation int64) (catalog.Object, error) {
	var object catalog.Object
	path := "/v1/objects/" + name
	if generation > 0 {
		path += "?generation=" + strconv.FormatInt(generation, 10)
	}
	res, err := c.do(ctx, "GET", path, "", nil)
	if err != nil {
		return object, err
	}
	defer res.Body.Close()
	if err = json.NewDecoder(io.LimitReader(res.Body, 16<<10)).Decode(&object); err != nil {
		return object, err
	}
	if object.Name != name || object.Size <= 0 || object.Size > wire.MaxObject ||
		object.Generation < 1 || len(object.Digest) != 64 || !wire.Name(object.Pool) {
		return object, fmt.Errorf("response contains an incomplete object descriptor")
	}
	return object, nil
}

func (c apiClient) download(ctx context.Context, opts downloadOptions) (downloadResult, error) {
	var result downloadResult
	object, err := c.loadObject(ctx, opts.name, opts.generation)
	if err != nil {
		return result, err
	}
	if opts.generation != 0 && opts.generation != object.Generation {
		return result, fmt.Errorf("requested generation %d, current generation is %d", opts.generation, object.Generation)
	}
	if object.Generation < 1 {
		return result, fmt.Errorf("response contains an incomplete object descriptor")
	}
	dir := filepath.Dir(opts.path)
	if !opts.replace {
		if _, err = os.Lstat(opts.path); err == nil {
			return result, fmt.Errorf("destination already exists")
		}
		if !errors.Is(err, os.ErrNotExist) {
			return result, err
		}
	}
	tmp, err := os.CreateTemp(dir, ".ballast-download-")
	if err != nil {
		return result, err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	result, err = c.downloadRanges(ctx, opts, object, tmp)
	if err != nil {
		return result, err
	}
	if err = tmp.Sync(); err != nil {
		return result, err
	}
	if err = tmp.Close(); err != nil {
		return result, err
	}
	return result, installDownload(dir, tmp.Name(), opts)
}

func (c apiClient) downloadRanges(ctx context.Context, opts downloadOptions, object catalog.Object, out io.Writer) (downloadResult, error) {
	hash := sha256.New()
	writer := io.MultiWriter(hash, out)
	result := downloadResult{Object: object, Output: opts.path, PoolTransitions: []string{}}
	for offset := int64(0); offset < object.Size; {
		size := min(opts.partSize, object.Size-offset)
		pool, err := c.downloadRange(ctx, object, offset, size, writer)
		if err != nil {
			return result, err
		}
		if count := len(result.PoolTransitions); count == 0 || result.PoolTransitions[count-1] != pool {
			result.PoolTransitions = append(result.PoolTransitions, pool)
		}
		offset += size
		result.Bytes = offset
	}
	result.Digest = hex.EncodeToString(hash.Sum(nil))
	if result.Digest != object.Digest {
		return result, fmt.Errorf("downloaded bytes do not match object digest")
	}
	return result, nil
}

func (c apiClient) downloadRange(ctx context.Context, object catalog.Object, offset, size int64, out io.Writer) (string, error) {
	path := fmt.Sprintf("/v1/objects/%s/bytes?offset=%d&limit=%d&generation=%d", object.Name, offset, size, object.Generation)
	res, err := c.do(ctx, "GET", path, "", nil)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	expectedGeneration := strconv.FormatInt(object.Generation, 10)
	pool := res.Header.Get("X-Object-Pool")
	if res.Header.Get("X-Object-Generation") != expectedGeneration ||
		res.Header.Get("X-Object-Digest") != object.Digest || !wire.Name(pool) {
		return "", fmt.Errorf("object changed during transfer at byte %d", offset)
	}
	if res.ContentLength != size {
		return "", fmt.Errorf("range at byte %d declared %d bytes, expected %d", offset, res.ContentLength, size)
	}
	n, err := io.CopyN(out, res.Body, size)
	if err != nil {
		return "", fmt.Errorf("range at byte %d stopped after %d bytes: %w", offset, n, err)
	}
	return pool, nil
}

func installDownload(dir, path string, opts downloadOptions) error {
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer handle.Close()
	if opts.replace {
		err = os.Rename(path, opts.path)
	} else {
		// link preserves the no-overwrite condition even if a third party
		// creates a file after the initial check.
		err = os.Link(path, opts.path)
	}
	if err != nil {
		return err
	}
	return handle.Sync()
}
