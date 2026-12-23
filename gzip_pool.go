// Licensed to Elasticsearch B.V. under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Elasticsearch B.V. licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package docappender

import (
	"bufio"
	"bytes"
	"io"
	"sync"

	"github.com/klauspost/compress/gzip"
)

// gzipPools holds one pool per compression level, so a pooled writer is only
// ever reused at the level it was created with. Index is level-gzipMinLevel.
// Levels outside [gzipMinLevel, gzipMaxLevel] (gzip.StatelessCompression and
// klauspost's levels above 9) are not pooled. BulkIndexerConfig.Validate only
// accepts [-1, 9], but BulkIndexerPool creates indexers without validating.
const (
	gzipMinLevel = gzip.HuffmanOnly
	gzipMaxLevel = gzip.BestCompression
	// gzipBufSize coalesces small writes in front of gzip.Writer so
	// klauspost/compress/gzip hashes larger chunks with SIMD crc32 instead of
	// falling back to scalar crc32 on writes below 64 bytes.
	gzipBufSize = 8 << 10
)

var gzipPools [gzipMaxLevel - gzipMinLevel + 1]sync.Pool

type pooledGzipEntry struct {
	zw *gzip.Writer
	bw *bufio.Writer
}

// pooledGzipWriter compresses into buf using a gzip.Writer and bufio.Writer
// borrowed from a process-wide pool. flate.NewWriter allocates several hundred
// KiB of state, which is wasteful when a BulkIndexer sends a single request.
//
// The entry is checked out lazily on the first Write and returned by release.
// While pooled, both writers are attached to io.Discard so they never
// reference a BulkIndexer buffer owned by another request.
type pooledGzipWriter struct {
	level int
	buf   *bytes.Buffer
	entry *pooledGzipEntry
}

func (w *pooledGzipWriter) Write(p []byte) (int, error) {
	if w.entry == nil {
		entry, err := getGzipWriter(w.level, w.buf)
		if err != nil {
			return 0, err
		}
		w.entry = entry
	}
	if w.entry.bw != nil {
		return w.entry.bw.Write(p)
	}
	return w.entry.zw.Write(p)
}

// Close flushes any pending buffered and compressed data to the buffer. It is
// a no-op if nothing was written since the last release.
func (w *pooledGzipWriter) Close() error {
	if w.entry == nil {
		return nil
	}
	if w.entry.bw != nil {
		if err := w.entry.bw.Flush(); err != nil {
			return err
		}
	}
	return w.entry.zw.Close()
}

// release discards any state and returns the entry to the pool. The next
// Write checks out an entry again.
func (w *pooledGzipWriter) release() {
	if w.entry == nil {
		return
	}
	putGzipWriter(w.level, w.entry)
	w.entry = nil
}

func getGzipWriter(level int, dst io.Writer) (*pooledGzipEntry, error) {
	pooled := level >= gzipMinLevel && level <= gzipMaxLevel
	if pooled {
		if entry, ok := gzipPools[level-gzipMinLevel].Get().(*pooledGzipEntry); ok {
			entry.zw.Reset(dst)
			entry.bw.Reset(entry.zw)
			return entry, nil
		}
	}
	zw, err := gzip.NewWriterLevel(dst, level)
	if err != nil {
		return nil, err
	}
	entry := &pooledGzipEntry{zw: zw}
	if pooled {
		entry.bw = bufio.NewWriterSize(zw, gzipBufSize)
	}
	return entry, nil
}

func putGzipWriter(level int, entry *pooledGzipEntry) {
	if level < gzipMinLevel || level > gzipMaxLevel {
		return
	}
	entry.zw.Reset(io.Discard)
	if entry.bw != nil {
		entry.bw.Reset(io.Discard)
	}
	gzipPools[level-gzipMinLevel].Put(entry)
}
