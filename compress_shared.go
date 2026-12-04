package websocket

import (
	"io"
	"sync"
)

// DeflateCodec provides the DEFLATE implementation used by the
// permessage-deflate extension. Use it to change the compression level or
// to swap in another implementation, such as
// github.com/klauspost/compress/flate. Defaults to compress/flate at
// flate.BestSpeed.
//
// Both fields must be set. Reuse one DeflateCodec across connections; it
// pools the readers and writers it creates and must not be copied after
// first use.
//
// Ignored on Wasm, where the browser controls compression.
type DeflateCodec struct {
	// NewWriter returns a raw DEFLATE (RFC 1951) writer that writes to w.
	// Flush must perform a sync flush, which ends the output with the
	// bytes 00 00 ff ff. See RFC 7692 section 7.2.1.
	NewWriter func(w io.Writer) DeflateWriter

	// NewReader returns a raw DEFLATE reader that reads from r with dict as
	// the preset dictionary. dict is nil without context takeover.
	NewReader func(r io.Reader, dict []byte) DeflateReader

	writers sync.Pool
	readers sync.Pool
}

// DeflateWriter is a resettable raw DEFLATE writer, such as *flate.Writer.
type DeflateWriter interface {
	io.Writer
	Flush() error
	Reset(w io.Writer)
}

// DeflateReader is a resettable raw DEFLATE reader, such as the reader
// returned by flate.NewReaderDict.
type DeflateReader interface {
	io.Reader
	Reset(r io.Reader, dict []byte) error
}
