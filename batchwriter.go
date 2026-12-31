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
	"context"
	"io"
)

// maxBatchSize is the most documents a BatchWriter enqueues at once, and the
// capacity of the storage the Appender recycles.
const maxBatchSize = 128

// itemsBuf is the recyclable storage of a batch. It is what the Appender queues.
type itemsBuf struct {
	items []BulkIndexerItem
}

// BatchWriter adds documents to an Appender in batches. Every Appender.Add
// costs a semaphore acquire and a channel send on queues shared by all
// producers, which become the bottleneck with many concurrent producers. A
// BatchWriter pays that once per batch of up to 128 documents.
//
// A BatchWriter is for a single goroutine and a short task, such as handling
// one request: Add documents, Flush, and Close it.
type BatchWriter struct {
	a   *Appender
	buf *itemsBuf
}

// NewBatchWriter returns a BatchWriter that adds documents to a.
func (a *Appender) NewBatchWriter() *BatchWriter {
	return &BatchWriter{a: a}
}

// Add adds a document for appending to index, like Appender.Add. When a batch
// is full, Add first enqueues it, blocking like Appender.Add.
//
// Add returns an error if index is empty or document is nil, or if enqueuing
// the full batch fails. In both cases the document was not added and the
// writer no longer references it, while the earlier documents stay in the
// writer, so the caller should stop adding and Close it.
func (w *BatchWriter) Add(ctx context.Context, index string, document io.WriterTo) error {
	switch {
	case index == "":
		return errMissingIndex
	case document == nil:
		return errMissingBody
	}
	if w.buf != nil && len(w.buf.items) >= w.a.batchCap {
		if err := w.Flush(ctx); err != nil {
			return err
		}
	}
	if w.buf == nil {
		w.buf = w.a.getItemsBuf()
	}
	w.buf.items = append(w.buf.items, BulkIndexerItem{Index: index, Body: document})
	return nil
}

// Flush enqueues the pending documents, blocking like Appender.Add. If it fails,
// the documents stay in the writer.
func (w *BatchWriter) Flush(ctx context.Context) error {
	if w.buf == nil {
		return nil
	}
	if err := w.a.acquireSlots(ctx, int64(len(w.buf.items))); err != nil {
		return err
	}
	if err := w.a.send(w.buf); err != nil {
		return err
	}
	w.buf = nil
	return nil
}

// Close discards the documents that were not enqueued, and recycles the
// writer's storage. It does nothing after a successful Flush.
func (w *BatchWriter) Close() {
	if w.buf == nil {
		return
	}
	w.a.putItemsBuf(w.buf)
	w.buf = nil
}

func (a *Appender) getItemsBuf() *itemsBuf {
	return a.itemsPool.Get().(*itemsBuf)
}

// putItemsBuf recycles buf.
func (a *Appender) putItemsBuf(buf *itemsBuf) {
	clear(buf.items)
	buf.items = buf.items[:0]
	a.itemsPool.Put(buf)
}
