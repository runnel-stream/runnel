// Command decompress is the decompress rill: a transform that writes its
// input decompressed, gzip, zlib or the first file of a zip, by default
// told apart by their first bytes.
package main

import (
	"archive/zip"
	"bufio"
	"compress/gzip"
	"compress/zlib"
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	Format string `json:"format"` // auto (default), gzip, zlib or zip
}

func main() {
	ctx, stop := rill.SignalContext()
	defer stop()
	os.Exit(run(ctx, rill.ConfigPath, os.Stdin, os.Stdout, os.Stderr))
}

func run(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) int {
	if err := decompress(ctx, configPath, stdin, stdout, stderr); err != nil {
		if ctx.Err() != nil {
			return 0 // stopped
		}
		fmt.Fprintf(stderr, "decompress: %v\n", err)
		return 1
	}
	return 0
}

func decompress(ctx context.Context, configPath string, stdin io.Reader, stdout, stderr io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	switch cfg.Format {
	case "", "auto", "gzip", "zlib", "zip":
	default:
		return fmt.Errorf("config: format %q is not auto, gzip, zlib or zip", cfg.Format)
	}
	w := bufio.NewWriterSize(stdout, 64<<10)
	// What is decompressed is passed on whenever the input pauses.
	in := bufio.NewReaderSize(rill.FlushingReader(ctxReader{ctx, stdin}, w.Flush), 64<<10)
	format := cfg.Format
	if format == "" || format == "auto" {
		head, _ := in.Peek(4)
		format = detect(head)
		if format == "" {
			return errors.New("the input is not gzip, zlib or zip (its first bytes are none of theirs)")
		}
	}
	var r io.Reader
	switch format {
	case "gzip":
		zr, err := gzip.NewReader(in)
		if err != nil {
			return fmt.Errorf("gzip: %w", err)
		}
		r = zr
	case "zlib":
		zr, err := zlib.NewReader(in)
		if err != nil {
			return fmt.Errorf("zlib: %w", err)
		}
		r = zr
	case "zip":
		f, name, cleanup, err := firstZipFile(in)
		if err != nil {
			return fmt.Errorf("zip: %w", err)
		}
		defer cleanup()
		fmt.Fprintf(stderr, "decompress: writing %q, the zip's first file\n", name)
		r = f
	}
	if _, err := io.Copy(w, r); err != nil {
		_ = w.Flush()
		return fmt.Errorf("%s: %w", format, err)
	}
	return w.Flush()
}

// detect names the format whose magic bytes head starts with, or "".
func detect(head []byte) string {
	switch {
	case len(head) >= 2 && head[0] == 0x1f && head[1] == 0x8b:
		return "gzip"
	case len(head) >= 4 && string(head[:4]) == "PK\x03\x04":
		return "zip"
	case len(head) >= 2 && head[0]&0x0f == 8 && head[0]>>4 <= 7 && (uint16(head[0])<<8|uint16(head[1]))%31 == 0:
		return "zlib" // deflate, window at most 32 KiB, header check
	}
	return ""
}

// firstZipFile spools the zip into a temporary file (a zip's directory is
// at its end) and opens its first file that is not a directory.
func firstZipFile(in io.Reader) (io.Reader, string, func(), error) {
	tmp, err := os.CreateTemp("", "decompress-*.zip")
	if err != nil {
		return nil, "", nil, err
	}
	cleanup := func() {
		tmp.Close()
		os.Remove(tmp.Name())
	}
	size, err := io.Copy(tmp, in)
	if err != nil {
		cleanup()
		return nil, "", nil, fmt.Errorf("reading the input: %w", err)
	}
	zr, err := zip.NewReader(tmp, size)
	if err != nil {
		cleanup()
		return nil, "", nil, err
	}
	for _, f := range zr.File {
		if f.FileInfo().IsDir() {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			cleanup()
			return nil, "", nil, fmt.Errorf("%s: %w", f.Name, err)
		}
		return rc, f.Name, func() { rc.Close(); cleanup() }, nil
	}
	cleanup()
	return nil, "", nil, errors.New("the zip holds no file")
}

// ctxReader ends reading when ctx ends.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}
