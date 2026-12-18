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
)

var gzipPools [gzipMaxLevel - gzipMinLevel + 1]sync.Pool

// pooledGzipWriter compresses into buf using a gzip.Writer borrowed from a
// process-wide pool. flate.NewWriter allocates several hundred KiB of state,
// which is wasteful when a BulkIndexer sends a single request.
//
// The writer is checked out lazily on the first Write and returned by
// release. A pooled writer is always attached to io.Discard, so it never
// references a BulkIndexer buffer owned by another request.
type pooledGzipWriter struct {
	level int
	buf   *bytes.Buffer
	zw    *gzip.Writer
}

func (w *pooledGzipWriter) Write(p []byte) (int, error) {
	if w.zw == nil {
		zw, err := getGzipWriter(w.level, w.buf)
		if err != nil {
			return 0, err
		}
		w.zw = zw
	}
	return w.zw.Write(p)
}

// Close flushes any pending compressed data to the buffer. It is a no-op if
// nothing was written since the last release.
func (w *pooledGzipWriter) Close() error {
	if w.zw == nil {
		return nil
	}
	return w.zw.Close()
}

// release discards any state and returns the writer to the pool. The next
// Write checks out a writer again.
func (w *pooledGzipWriter) release() {
	if w.zw == nil {
		return
	}
	putGzipWriter(w.level, w.zw)
	w.zw = nil
}

func getGzipWriter(level int, dst io.Writer) (*gzip.Writer, error) {
	if level >= gzipMinLevel && level <= gzipMaxLevel {
		if zw, ok := gzipPools[level-gzipMinLevel].Get().(*gzip.Writer); ok {
			zw.Reset(dst)
			return zw, nil
		}
	}
	return gzip.NewWriterLevel(dst, level)
}

func putGzipWriter(level int, zw *gzip.Writer) {
	if level < gzipMinLevel || level > gzipMaxLevel {
		return
	}
	zw.Reset(io.Discard)
	gzipPools[level-gzipMinLevel].Put(zw)
}
