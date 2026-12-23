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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"unsafe"

	jsoniter "github.com/json-iterator/go"
	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/s2"
	"go.elastic.co/fastjson"

	"github.com/elastic/elastic-transport-go/v8/elastictransport"
)

// At the time of writing, the go-elasticsearch BulkIndexer implementation
// sends all items to a channel, and multiple persistent worker goroutines will
// receive those items and independently fill up their own buffers. Each one
// will independently flush when their buffer is filled up, or when the flush
// interval elapses. If there are many workers, then this may lead to sparse
// bulk requests.
//
// We take a different approach, where we fill up one bulk request at a time.
// When the buffer is filled up, or the flush interval elapses, we start a new
// goroutine to send the request in the background, with a limit on the number
// of concurrent bulk requests. This way we can ensure bulk requests have the
// maximum possible size, based on configuration and throughput.

const (
	// Actions are all the actions that can be used when indexing data.
	// `create` will be used by default.
	ActionCreate = "create"
	ActionDelete = "delete"
	ActionIndex  = "index"
	ActionUpdate = "update"

	// DefaultFilterPath is the default `filter_path` used when
	// sending the Bulk request.
	DefaultFilterPath        = "items.*._index,items.*.status,items.*.failure_store,items.*.error.type,items.*.error.reason"
	HeaderEventCount         = "X-Elastic-Event-Count"
	HeaderUncompressedLength = "X-Elastic-Uncompressed-Request-Length"
)

// newline is a read-only NDJSON record separator shared by BulkIndexer.Add
// calls to avoid per-document heap allocation when passed through io.Writer.
var newline = []byte{'\n'}

// BulkIndexer issues bulk requests to Elasticsearch. It is NOT safe for concurrent use
// by multiple goroutines.
type BulkIndexer struct {
	config             BulkIndexerConfig
	itemsAdded         int
	bytesFlushed       int
	bytesUncompFlushed int
	jsonw              fastjson.Writer
	writer             *countWriter
	comp               *bodyCompressor
	buf                bytes.Buffer
	// retryCounts holds the retry count of each retried document in the
	// buffer, by position. Flush writes the retried documents first, so they
	// are the first len(retryCounts) documents; documents added later have no
	// entry. resetBuf drops the counts with the buffer.
	retryCounts []int
	// tags holds caller-set tags by buffer position. It stays nil until a
	// non-zero tag is added, so len(tags) <= itemsAdded and any position past
	// len(tags) has tag 0. resetBuf drops it with the buffer.
	tags              []int
	requireDataStream bool
}

type BulkIndexerResponseStat struct {
	// Indexed contains the total number of successfully indexed documents.
	Indexed int64
	// IndexStats contains document counts per destination index, as reported
	// by the `_index` field of the response. It is only populated when
	// BulkIndexerConfig.PopulateIndexStats is set.
	IndexStats map[string]BulkIndexerIndexStat
	// RetriedDocs contains the total number of retried documents.
	RetriedDocs int64
	// FailureStoreDocs contains failure store specific document stats.
	FailureStoreDocs FailureStoreDocsStat
	// GreatestRetry contains the greatest observed retry count in the entire
	// bulk request.
	GreatestRetry int
	// FailedDocs contains the failed documents.
	FailedDocs []BulkIndexerResponseItem
}

// FailureStoreDocsStat contains the number of documents per failure store status.
type FailureStoreDocsStat struct {
	// Used contains the total number of documents indexed to failure store.
	Used int64
	// Failed contains the total number of documents which failed when indexed to failure store.
	Failed int64
	// NotEnabled contains the total number of documents which could have been indexed to failure store
	// if it was enabled.
	NotEnabled int64
}

// add counts a document with the given failure store status. For the stats track
// only actionable explicit failure store statuses "used", "failed" and "not_enabled".
func (s *FailureStoreDocsStat) add(status FailureStoreStatus) {
	switch status {
	case FailureStoreStatusUsed:
		s.Used++
	case FailureStoreStatusFailed:
		s.Failed++
	case FailureStoreStatusNotEnabled:
		s.NotEnabled++
	}
}

// BulkIndexerIndexStat holds the document counts of a single destination index.
type BulkIndexerIndexStat struct {
	// Indexed contains the number of successfully indexed documents.
	// It includes the documents indexed to the failure store.
	Indexed int64
	// Failed contains the number of documents that failed permanently,
	// i.e. those in BulkIndexerResponseStat.FailedDocs. Documents that
	// are pending a retry are not included.
	Failed int64
	// FailureStoreDocs contains failure store specific document stats.
	FailureStoreDocs FailureStoreDocsStat
}

// BulkIndexerResponseItem represents the Elasticsearch response item.
type BulkIndexerResponseItem struct {
	Index  string `json:"_index"`
	Status int    `json:"status"`

	Position int
	// Tag is the BulkIndexerItem.Tag of the failed document, carried across
	// retries. Documents added with AddBuffer get 0.
	Tag int `json:"-"`

	Error struct {
		Type   string `json:"type"`
		Reason string `json:"reason"`
	} `json:"error,omitempty"`

	Input string `json:"-"`
}

// FailureStoreStatus defines enumeration type for all known failure store statuses.
type FailureStoreStatus string

const (
	// FailureStoreStatusUnknown implicit status which represents that there is no information about
	// this response or that the failure store is not applicable.
	FailureStoreStatusUnknown FailureStoreStatus = "not_applicable_or_unknown"
	// FailureStoreStatusUsed status which represents that this document was stored in the failure store successfully.
	FailureStoreStatusUsed FailureStoreStatus = "used"
	// FailureStoreStatusFailed status which represents that this document was rejected from the failure store.
	FailureStoreStatusFailed FailureStoreStatus = "failed"
	// FailureStoreStatusNotEnabled status which represents that this document was rejected, but
	// it could have ended up in the failure store if it was enabled.
	FailureStoreStatusNotEnabled FailureStoreStatus = "not_enabled"
)

func init() {
	jsoniter.RegisterTypeDecoderFunc("docappender.BulkIndexerResponseStat", func(ptr unsafe.Pointer, iter *jsoniter.Iterator) {
		_, iter.Error = decodeBulkResponse(iter, (*BulkIndexerResponseStat)(ptr), false)
	})
}

// decodeBulkResponse reads through the closing brace. On error, resp may hold partial counts.
func decodeBulkResponse(iter *jsoniter.Iterator, resp *BulkIndexerResponseStat, requireStatus bool) (int, error) {
	var items int
	var seenItems bool
	var err error
	iter.ReadMapCB(func(i *jsoniter.Iterator, field string) bool {
		if field != "items" {
			i.Skip()
			return i.Error == nil
		}
		if seenItems {
			err = errors.New("response has more than one items field")
			return false
		}
		seenItems = true
		if i.WhatIsNext() != jsoniter.ArrayValue {
			err = errors.New("items is not a JSON array")
			return false
		}
		return i.ReadArrayCB(func(i *jsoniter.Iterator) bool {
			item := BulkIndexerResponseItem{Position: items}
			failureStore, itemErr := decodeBulkItem(i, &item)
			err = itemErr
			if err != nil || i.Error != nil {
				return false
			}
			if requireStatus && item.Status == 0 {
				err = fmt.Errorf("item %d has no status", items)
				return false
			}
			items++

			// Count failure store results after decoding the index name.
			resp.FailureStoreDocs.add(failureStore)
			if m := resp.IndexStats; m != nil && failureStore != "" {
				s := m[item.Index]
				s.FailureStoreDocs.add(failureStore)
				m[item.Index] = s
			}
			if item.Error.Type != "" || item.Status > 201 {
				resp.FailedDocs = append(resp.FailedDocs, item)
			} else {
				resp.Indexed++
				if m := resp.IndexStats; m != nil {
					s := m[item.Index]
					s.Indexed++
					m[item.Index] = s
				}
			}
			return true
		})
	})
	if iter.Error != nil {
		return items, iter.Error
	}
	return items, err
}

func decodeBulkItem(iter *jsoniter.Iterator, item *BulkIndexerResponseItem) (FailureStoreStatus, error) {
	var failureStore FailureStoreStatus
	var seenAction bool
	var err error
	ok := iter.ReadMapCB(func(i *jsoniter.Iterator, _ string) bool {
		if seenAction {
			err = fmt.Errorf("item %d has more than one action", item.Position)
			return false
		}
		seenAction = true
		if i.WhatIsNext() != jsoniter.ObjectValue {
			err = fmt.Errorf("item %d action result is not a JSON object", item.Position)
			return false
		}
		return i.ReadMapCB(func(i *jsoniter.Iterator, field string) bool {
			switch field {
			case "_index":
				item.Index = i.ReadString()
			case "status":
				if item.Status != 0 {
					err = fmt.Errorf("item %d has more than one status field", item.Position)
					return false
				}
				item.Status = i.ReadInt()
				if item.Status < 200 || item.Status > 599 {
					err = fmt.Errorf("item %d has invalid status %d", item.Position, item.Status)
					return false
				}
			case "failure_store":
				failureStore = FailureStoreStatus(i.ReadString())
			case "error":
				return i.ReadMapCB(func(i *jsoniter.Iterator, field string) bool {
					switch field {
					case "type":
						item.Error.Type = i.ReadString()
					case "reason":
						item.Error.Reason = i.ReadString()
					default:
						i.Skip()
					}
					return i.Error == nil
				})
			default:
				i.Skip()
			}
			return i.Error == nil
		})
	})
	if ok && !seenAction {
		err = fmt.Errorf("item %d has no action", item.Position)
	}
	return failureStore, err
}

// bulkResponseReader saves the first read error, including one returned with data.
// jsoniter ignores read errors returned with data and can include body text in parse errors.
type bulkResponseReader struct {
	io.Reader
	err error
}

func (r *bulkResponseReader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	n, err := r.Reader.Read(p)
	r.err = err
	return n, err
}

func readBulkResponse(body io.Reader, resp *BulkIndexerResponseStat, requireStatus, redact bool) (int, error) {
	r := &bulkResponseReader{Reader: body}
	iter := jsoniter.Parse(jsoniter.ConfigDefault, r, 512)
	var items int
	var err error
	if iter.WhatIsNext() == jsoniter.ObjectValue {
		items, err = decodeBulkResponse(iter, resp, requireStatus)
	} else {
		err = errors.New("response body is not a JSON object")
	}
	if err == nil {
		// Read to EOF to reject extra data and catch errors after the closing brace.
		iter.WhatIsNext()
		if iter.Error != io.EOF {
			err = errors.New("unexpected data after response object")
		}
	}
	if r.err != nil && r.err != io.EOF {
		return items, r.err
	}
	if redact && err != nil && iter.Error != nil {
		return items, errors.New("invalid JSON in response body")
	}
	return items, err
}

type countWriter struct {
	bytesWritten int
	io.Writer
}

func (cw *countWriter) Write(p []byte) (int, error) {
	cw.bytesWritten += len(p)
	return cw.Writer.Write(p)
}

// NewBulkIndexer returns a bulk indexer that issues bulk requests to Elasticsearch.
// It is only tested with v8 go-elasticsearch client. Use other clients at your own risk.
// The returned BulkIndexer is NOT safe for concurrent use by multiple goroutines.
func NewBulkIndexer(cfg BulkIndexerConfig) (*BulkIndexer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return newBulkIndexer(cfg), nil
}

func newBulkIndexer(cfg BulkIndexerConfig) *BulkIndexer {
	b := &BulkIndexer{
		config:            cfg,
		requireDataStream: cfg.RequireDataStream,
	}

	// use a len check instead of a nil check because document level retries
	// should be disabled using MaxDocumentRetries instead.
	if len(b.config.RetryOnDocumentStatus) == 0 {
		b.config.RetryOnDocumentStatus = []int{http.StatusTooManyRequests}
	}
	b.comp = newBodyCompressor(&b.buf, cfg)
	writer := io.Writer(&b.buf)
	if b.comp != nil {
		writer = b.comp
	}
	b.writer = &countWriter{0, writer}
	return b
}

// bodyCompressor compresses the bulk buffer. Document retry opens a reader on
// the compressed bytes, copies the NDJSON for the documents to retry, and
// writes those bytes back through the compressor.
type bodyCompressor struct {
	w        io.WriteCloser
	encoding string
	reset    func(io.Writer)
	open     func(io.Reader) (io.Reader, error)
	closed   bool
}

func newBodyCompressor(buf *bytes.Buffer, cfg BulkIndexerConfig) *bodyCompressor {
	switch cfg.Compression {
	case CompressionSnappy:
		// Concurrency 1 writes compressed bytes on this goroutine, so Len and
		// Reset can use the buffer without additional synchronization.
		// WriterSnappyCompat emits the Snappy framing stream id (sNaPpY), which
		// Elasticsearch's HTTP decompressor accepts for Content-Encoding: snappy.
		sw := s2.NewWriter(buf, s2.WriterSnappyCompat(), s2.WriterConcurrency(1))
		return &bodyCompressor{
			w:        sw,
			encoding: "snappy",
			reset:    func(w io.Writer) { sw.Reset(w) },
			open:     openSnappyReader,
		}
	case CompressionNone:
		return nil
	default:
		if cfg.CompressionLevel == gzip.NoCompression {
			return nil
		}
		zw, _ := gzip.NewWriterLevel(buf, cfg.CompressionLevel)
		return &bodyCompressor{
			w:        zw,
			encoding: "gzip",
			reset:    func(w io.Writer) { zw.Reset(w) },
			open: func(r io.Reader) (io.Reader, error) {
				return gzip.NewReader(r)
			},
		}
	}
}

func (c *bodyCompressor) Write(p []byte) (int, error) {
	if c.closed {
		return 0, fmt.Errorf("%s: writer is closed", c.encoding)
	}
	return c.w.Write(p)
}

func (c *bodyCompressor) Close() error {
	if c.closed {
		return nil
	}
	c.closed = true
	return c.w.Close()
}

func (c *bodyCompressor) Reset(w io.Writer) {
	c.closed = false
	c.reset(w)
}

func openSnappyReader(r io.Reader) (io.Reader, error) {
	br := bufio.NewReader(r)
	const magic = "\xff\x06\x00\x00sNaPpY"
	hdr, err := br.Peek(len(magic))
	if err != nil {
		return nil, fmt.Errorf("snappy: read stream identifier: %w", err)
	}
	if string(hdr) != magic {
		return nil, errors.New("snappy: invalid stream identifier")
	}
	// Framed snappy blocks are at most 64KiB. The writer uses snappy-compat mode.
	return s2.NewReader(br, s2.ReaderMaxBlockSize(64<<10)), nil
}

// Reset resets bulk indexer, ready for a new request.
func (b *BulkIndexer) Reset() {
	b.bytesFlushed = 0
	b.bytesUncompFlushed = 0
}

// SetClient resets the client used by the bulk indexer.
func (b *BulkIndexer) SetClient(client elastictransport.Interface) {
	b.config.Client = client
}

// ResetBuf resets the internal ndjson buffer and item counter so that the
// BulkIndexer can be reused without discarding the configuration.  Unlike
// Flush, this does NOT send any buffered items to Elasticsearch.  It is
// intended for use in benchmarks and tests.
func (b *BulkIndexer) ResetBuf() {
	b.resetBuf()
}

// resetBuf discards the buffered documents, their tags, and their retry counts.
func (b *BulkIndexer) resetBuf() {
	b.itemsAdded = 0
	b.retryCounts = nil
	b.tags = nil
	b.writer.bytesWritten = 0
	b.buf.Reset()
	if b.comp != nil {
		b.comp.Reset(&b.buf)
	}
}

// Items returns the number of buffered items.
func (b *BulkIndexer) Items() int {
	return b.itemsAdded
}

// Len returns the number of buffered bytes.
func (b *BulkIndexer) Len() int {
	return b.buf.Len()
}

// UncompressedLen returns the number of uncompressed buffered bytes.
func (b *BulkIndexer) UncompressedLen() int {
	return b.writer.bytesWritten
}

// BytesFlushed returns the number of bytes flushed by the bulk indexer.
func (b *BulkIndexer) BytesFlushed() int {
	return b.bytesFlushed
}

// BytesUncompressedFlushed returns the number of uncompressed bytes flushed by the bulk indexer.
func (b *BulkIndexer) BytesUncompressedFlushed() int {
	return b.bytesUncompFlushed
}

type BulkIndexerItem struct {
	Index            string
	DocumentID       string
	Pipeline         string
	Action           string
	Body             io.WriterTo
	DynamicTemplates map[string]string
	// DynamicTemplateParams maps a field path to a set of parameters for its
	// dynamic template (e.g. {"metrics.foo.bar":{"unit":"{percentage}"}}).
	//
	// Requires Elasticsearch >= v9.3.0. Older versions do not recognize
	// `dynamic_template_params` bulk action field.
	DynamicTemplateParams map[string]map[string]string
	RequireDataStream     bool
	// Tag is returned unchanged in BulkIndexerResponseItem.Tag if the document
	// fails, also after retries. Setting a non-zero Tag requires the bulk
	// response to include one item with a status per sent document, even with
	// a custom FilterPath; otherwise Flush returns an error and drops the
	// batch, even if Elasticsearch indexed it.
	Tag int
}

// Add encodes an item in the buffer.
func (b *BulkIndexer) Add(item BulkIndexerItem) error {
	action := item.Action
	if action == "" {
		action = ActionCreate
	}

	switch action {
	case ActionCreate, ActionDelete, ActionIndex, ActionUpdate:
	default:
		return fmt.Errorf("%s is not a valid action", action)
	}

	b.writeMeta(
		item.Index,
		item.DocumentID,
		item.Pipeline,
		action,
		item.DynamicTemplates,
		item.DynamicTemplateParams,
		item.RequireDataStream,
	)
	if _, err := item.Body.WriteTo(b.writer); err != nil {
		return fmt.Errorf("failed to write bulk indexer item: %w", err)
	}
	if _, err := b.writer.Write(newline); err != nil {
		return fmt.Errorf("failed to write newline: %w", err)
	}
	b.appendItem(item.Tag)
	return nil
}

// appendItem records a buffered item at the current position, storing its tag
// lazily so untagged bulks leave b.tags nil.
func (b *BulkIndexer) appendItem(tag int) {
	if tag != 0 {
		if gap := b.itemsAdded - len(b.tags); gap > 0 {
			b.tags = append(b.tags, make([]int, gap)...)
		}
		b.tags = append(b.tags, tag)
	}
	b.itemsAdded++
}

func tagAt(tags []int, pos int) int {
	if pos < len(tags) {
		return tags[pos]
	}
	return 0
}

func (b *BulkIndexer) writeMeta(
	index, documentID, pipeline, action string,
	dynamicTemplates map[string]string,
	dynamicTemplateParams map[string]map[string]string,
	requireDataStream bool,
) {
	writeItemMetaTo(
		&b.jsonw,
		b.writer,
		index,
		documentID,
		pipeline,
		action,
		dynamicTemplates,
		dynamicTemplateParams,
		requireDataStream,
	)
}

func (b *BulkIndexer) newBulkIndexRequest(ctx context.Context) (*http.Request, error) {
	// We should not pass the original b.buf bytes.Buffer down to the client/http layer because
	// the indexer will reuse the buffer. The underlying http client/transport implementation may keep
	// reading from the buffer after the request is done and the call to `req.Do` has returned.
	// This may happen in HTTP error cases when the server isn't required to read the full
	// request body before sending a response.
	// This can cause undefined behavior (and panics) due to concurrent reads/writes to bytes.Buffer
	// internal member variables (b.buf.off, b.buf.lastRead).
	// See: https://github.com/golang/go/issues/51907
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "/_bulk", bytes.NewReader(b.buf.Bytes()))
	if err != nil {
		return nil, err
	}

	req.Header.Add("Content-Type", "application/json")
	req.Header.Add(HeaderEventCount, strconv.Itoa(b.itemsAdded))
	req.Header.Add(HeaderUncompressedLength, strconv.Itoa(b.UncompressedLen()))
	v := req.URL.Query()

	for key, valSlice := range b.config.QueryParams {
		for _, value := range valSlice {
			v.Add(key, value)
		}
	}

	if b.config.Pipeline != "" {
		v.Set("pipeline", b.config.Pipeline)
	}
	if b.config.RequireDataStream {
		v.Set("require_data_stream", strconv.FormatBool(b.config.RequireDataStream))
	}
	if b.config.FilterPath == "" {
		v.Set("filter_path", DefaultFilterPath)
	} else {
		v.Set("filter_path", b.config.FilterPath)
	}
	if b.config.IncludeSourceOnError != Unset {
		switch b.config.IncludeSourceOnError {
		case False:
			v.Set("include_source_on_error", "false")
		case True:
			v.Set("include_source_on_error", "true")
		}
	}

	req.URL.RawQuery = v.Encode()

	return req, nil
}

// AddBuffer appends all items from buf into the BulkIndexer's internal ndjson
// stream.  Items are accumulated in the buffer (zero intermediate allocation),
// and when they are ready to be sent to Elasticsearch, AddBuffer loads them
// into the indexer in a single write before calling Flush.
func (b *BulkIndexer) AddBuffer(buf BulkIndexerBuffer) error {
	count := buf.ItemCount()
	if count < 0 {
		return fmt.Errorf("invalid bulk indexer buffer item count: %d", count)
	}
	if count == 0 {
		return nil
	}
	if _, err := buf.WriteTo(b.writer); err != nil {
		return fmt.Errorf("failed to write bulk indexer buffer: %w", err)
	}
	b.itemsAdded += count
	return nil
}

// Flush executes a bulk request if there are any items buffered, and clears out
// the buffer. When PopulateFailedDocsOnRequestFailure is enabled, FailedDocs in
// the returned stat can be non-empty even when err is non-nil.
func (b *BulkIndexer) Flush(ctx context.Context) (BulkIndexerResponseStat, error) {
	if b.itemsAdded == 0 {
		return BulkIndexerResponseStat{}, nil
	}
	if ctx == nil {
		return BulkIndexerResponseStat{}, errors.New("failed to create bulk index request: nil context")
	}

	if b.comp != nil {
		if err := b.comp.Close(); err != nil {
			return BulkIndexerResponseStat{}, fmt.Errorf("failed closing the %s writer: %w", b.comp.encoding, err)
		}
	}

	req, err := b.newBulkIndexRequest(ctx)
	if err != nil {
		return BulkIndexerResponseStat{}, fmt.Errorf("failed to create bulk index request: %w", err)
	}

	if b.comp != nil {
		req.Header.Set("Content-Encoding", b.comp.encoding)
	}

	sentItems := b.itemsAdded
	sentTags := b.tags
	bytesFlushed := b.buf.Len()
	bytesUncompFlushed := b.writer.bytesWritten
	res, err := b.config.Client.Perform(req)
	if err != nil {
		b.resetBuf()
		return b.requestFailedStat(sentItems, sentTags, 0), fmt.Errorf("failed to execute the request: %w", err)
	}
	defer res.Body.Close()

	// Failed documents may need to be read from the sent request body.
	bodyBuf := b.buf.Bytes()
	// Keep the retry counts of the sent documents, by position in the bulk
	// request, before resetBuf drops them.
	sentRetryCounts := b.retryCounts

	// Reset the buffer and compressor so they can be reused when document
	// level retries need to recompress a subset of the sent body.
	b.resetBuf()

	b.bytesFlushed = bytesFlushed
	b.bytesUncompFlushed = bytesUncompFlushed
	redact := b.config.IncludeSourceOnError == Unset
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return b.requestFailedStat(sentItems, sentTags, res.StatusCode), flushResponseError(res, redact)
	}

	var resp BulkIndexerResponseStat
	if b.config.PopulateIndexStats {
		resp.IndexStats = make(map[string]BulkIndexerIndexStat)
	}
	// A custom filter path can omit items or statuses unless
	// PopulateFailedDocsOnRequestFailure is on or the batch has tags, both of
	// which rely on one positional status per sent document.
	fullResponse := b.config.FilterPath == "" || b.config.PopulateFailedDocsOnRequestFailure || len(sentTags) > 0
	decodedItems, err := readBulkResponse(res.Body, &resp, fullResponse, redact)
	if err != nil {
		return b.requestFailedStat(sentItems, sentTags, 0), fmt.Errorf("error decoding bulk response: %w", err)
	}
	if decodedItems > sentItems || (fullResponse && decodedItems != sentItems) {
		return b.requestFailedStat(sentItems, sentTags, 0), fmt.Errorf(
			"invalid bulk response: item count %d does not match document count %d", decodedItems, sentItems,
		)
	}

	if redact {
		for i := range resp.FailedDocs {
			resp.FailedDocs[i].Error.Reason = ""
		}
	}
	if len(sentTags) > 0 {
		for i := range resp.FailedDocs {
			resp.FailedDocs[i].Tag = tagAt(sentTags, resp.FailedDocs[i].Position)
		}
	}

	if (b.config.MaxDocumentRetries > 0 || b.config.PopulateFailedDocsInput) && len(resp.FailedDocs) > 0 {
		if err := b.processFailedDocs(&resp, bodyBuf, sentRetryCounts); err != nil {
			b.resetBuf()
			return b.requestFailedStat(sentItems, sentTags, 0), err
		}
	}

	// Failures are counted here, rather than in the response decoder, so that
	// documents pending a retry are not included.
	if resp.IndexStats != nil {
		for _, doc := range resp.FailedDocs {
			s := resp.IndexStats[doc.Index]
			s.Failed++
			resp.IndexStats[doc.Index] = s
		}
	}

	return resp, nil
}

// processFailedDocs extracts failed document inputs and re-queues retriable
// documents into b's buffer. On error, the caller must call resetBuf to discard
// any partially queued retries.
func (b *BulkIndexer) processFailedDocs(resp *BulkIndexerResponseStat, bodyBuf []byte, sentRetryCounts []int) error {
	// Retries write to b.buf, so the scan needs its own copy of the request.
	// Compressed bodies are decompressed here and the selected documents are
	// written back through b.writer, which compresses them again.
	buf := bytes.Clone(bodyBuf)
	var src io.Reader
	var scratch []byte
	if b.comp != nil {
		var err error
		src, err = b.comp.open(bytes.NewReader(buf))
		if err != nil {
			return fmt.Errorf("failed to decompress request body: %w", err)
		}
		if closer, ok := src.(io.Closer); ok {
			defer closer.Close()
		}
		buf = nil
		scratch = make([]byte, 4096)
	}

	// Failed documents arrive in request order, so scan the body once.
	// Write a contiguous slice for the part of each chunk to copy.
	line := 0
	advance := func(to io.Writer, targetLine int) error {
		for line < targetLine {
			if len(buf) == 0 {
				if src == nil {
					return io.ErrUnexpectedEOF
				}
				n, err := src.Read(scratch)
				if err == io.EOF && n == 0 {
					return io.ErrUnexpectedEOF
				}
				if err != nil && err != io.EOF {
					return err
				}
				buf = scratch[:n]
			}

			end := 0
			for line < targetLine {
				n := bytes.IndexByte(buf[end:], '\n')
				if n == -1 {
					end = len(buf)
					break
				}
				end += n + 1
				line++
			}
			if to != nil {
				if _, err := to.Write(buf[:end]); err != nil {
					return err
				}
			}
			buf = buf[end:]
		}
		return nil
	}

	// Each document uses two lines: the action and the source.
	writeItemAtPos := func(to io.Writer, pos int) error {
		err := advance(nil, pos*2)
		if err == nil {
			err = advance(to, pos*2+2)
		}
		if err != nil {
			return fmt.Errorf("failed to extract document at position %d: %w", pos, err)
		}
		return nil
	}

	var inputBuf bytes.Buffer
	nonRetriable := resp.FailedDocs[:0]
	appendNonRetriable := func(item BulkIndexerResponseItem) error {
		if b.config.PopulateFailedDocsInput {
			inputBuf.Reset()
			if err := writeItemAtPos(&inputBuf, item.Position); err != nil {
				return err
			}
			item.Input = inputBuf.String()
		}
		nonRetriable = append(nonRetriable, item)
		return nil
	}

	for _, item := range resp.FailedDocs {
		if b.config.MaxDocumentRetries > 0 && b.shouldRetryOnStatus(item.Status) {
			count := 1
			if item.Position < len(sentRetryCounts) {
				count += sentRetryCounts[item.Position]
			}
			// check if we are above the maxDocumentRetry setting
			if count > b.config.MaxDocumentRetries {
				// do not retry, return the document as failed
				if err := appendNonRetriable(item); err != nil {
					return err
				}
				continue
			}
			if err := writeItemAtPos(b.writer, item.Position); err != nil {
				return err
			}
			// Record the retry state only for a document that is in the buffer.
			b.retryCounts = append(b.retryCounts, count)
			b.appendItem(item.Tag)
			resp.RetriedDocs++
			if resp.GreatestRetry < count {
				resp.GreatestRetry = count
			}
		} else {
			// If it's not a retriable error, treat the document as failed
			if err := appendNonRetriable(item); err != nil {
				return err
			}
		}
	}

	resp.FailedDocs = nonRetriable
	return nil
}

func (b *BulkIndexer) requestFailedStat(sentItems int, sentTags []int, status int) BulkIndexerResponseStat {
	if !b.config.PopulateFailedDocsOnRequestFailure {
		return BulkIndexerResponseStat{}
	}
	failed := make([]BulkIndexerResponseItem, sentItems)
	for i := range failed {
		failed[i] = BulkIndexerResponseItem{
			Position: i,
			Tag:      tagAt(sentTags, i),
			Status:   status,
		}
	}
	return BulkIndexerResponseStat{FailedDocs: failed}
}

func flushResponseError(res *http.Response, redact bool) error {
	e := ErrorFlushFailed{statusCode: res.StatusCode}
	switch {
	case res.StatusCode == 429:
		e.tooMany = true
	case res.StatusCode >= 500:
		e.serverError = true
	case res.StatusCode >= 400:
		e.clientError = true
	}
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return errors.Join(e, fmt.Errorf("failed to read response body: %w", err))
	}
	if !redact {
		e.resp = string(body)
		return e
	}

	var redacted struct {
		Error struct {
			Type     string `json:"type,omitempty"`
			CausedBy struct {
				Type string `json:"type,omitempty"`
			} `json:"caused_by,omitempty"`
		} `json:"error,omitempty"`
	}
	if json.Unmarshal(body, &redacted) == nil {
		body, _ = json.Marshal(&redacted)
		e.resp = string(body)
	}
	return e
}

func (b *BulkIndexer) shouldRetryOnStatus(docStatus int) bool {
	for _, status := range b.config.RetryOnDocumentStatus {
		if docStatus == status {
			return true
		}
	}
	return false
}

type ErrorFlushFailed struct {
	resp        string
	statusCode  int
	tooMany     bool
	clientError bool
	serverError bool
}

func (e ErrorFlushFailed) StatusCode() int {
	return e.statusCode
}

func (e ErrorFlushFailed) ResponseBody() string {
	return e.resp
}

func (e ErrorFlushFailed) Error() string {
	return fmt.Sprintf("flush failed (%d): %s", e.statusCode, e.resp)
}

// WriteItemMeta encodes the Elasticsearch bulk metadata line for item into w,
// including the trailing newline. It returns the number of bytes written.
//
// This is the authoritative encoding of the Elasticsearch bulk API meta format.
// External callers (e.g. an exporter that buffers items independently) should
// use this function rather than duplicating the encoding logic.
//
// An empty item.Action defaults to ActionCreate. An unrecognised action returns
// an error and nothing is written to w. item.Tag is ignored because it is not
// part of the bulk wire format.
func WriteItemMeta(w io.Writer, item BulkIndexerItem) (int, error) {
	action := item.Action
	if action == "" {
		action = ActionCreate
	}
	switch action {
	case ActionCreate, ActionDelete, ActionIndex, ActionUpdate:
	default:
		return 0, fmt.Errorf("%s is not a valid action", action)
	}
	var jsonw fastjson.Writer
	return writeItemMetaTo(&jsonw, w, item.Index, item.DocumentID, item.Pipeline, action, item.DynamicTemplates, item.DynamicTemplateParams, item.RequireDataStream)
}

// writeItemMetaTo is the shared encoding kernel used by both WriteItemMeta and
// BulkIndexer.writeMeta. Callers supply their own *fastjson.Writer so that
// hot-path callers (BulkIndexer) can reuse the writer across items without
// allocating on every call.
func writeItemMetaTo(
	jsonw *fastjson.Writer,
	w io.Writer,
	index, documentID, pipeline, action string,
	dynamicTemplates map[string]string,
	dynamicTemplateParams map[string]map[string]string,
	requireDataStream bool,
) (int, error) {
	jsonw.RawString(`{"`)
	jsonw.RawString(action)
	jsonw.RawString(`":{`)

	first := true
	if documentID != "" {
		jsonw.RawString(`"_id":`)
		jsonw.String(documentID)
		first = false
	}
	if index != "" {
		if !first {
			jsonw.RawByte(',')
		}
		jsonw.RawString(`"_index":`)
		jsonw.String(index)
		first = false
	}
	if pipeline != "" {
		if !first {
			jsonw.RawByte(',')
		}
		jsonw.RawString(`"pipeline":`)
		jsonw.String(pipeline)
		first = false
	}
	if len(dynamicTemplates) > 0 {
		if !first {
			jsonw.RawByte(',')
		}
		jsonw.RawString(`"dynamic_templates":{`)
		firstDynamicTemplate := true
		for k, v := range dynamicTemplates {
			if !firstDynamicTemplate {
				jsonw.RawByte(',')
			}
			jsonw.String(k)
			jsonw.RawByte(':')
			jsonw.String(v)
			firstDynamicTemplate = false
		}
		jsonw.RawByte('}')
		first = false
	}
	// dynamic_template_params requires Elasticsearch >= v9.3.0
	if len(dynamicTemplateParams) > 0 {
		if !first {
			jsonw.RawByte(',')
		}
		jsonw.RawString(`"dynamic_template_params":{`)
		firstDynamicTemplateParam := true
		for field, params := range dynamicTemplateParams {
			if !firstDynamicTemplateParam {
				jsonw.RawByte(',')
			}
			jsonw.String(field)
			jsonw.RawByte(':')
			jsonw.RawByte('{')
			firstDynamicTemplateParamInnerObject := true
			for param, value := range params {
				if !firstDynamicTemplateParamInnerObject {
					jsonw.RawByte(',')
				}
				jsonw.String(param)
				jsonw.RawByte(':')
				jsonw.String(value)
				firstDynamicTemplateParamInnerObject = false
			}
			jsonw.RawByte('}')
			firstDynamicTemplateParam = false
		}
		jsonw.RawByte('}')
		first = false
	}
	if requireDataStream {
		if !first {
			jsonw.RawByte(',')
		}
		jsonw.RawString(`"require_data_stream":true`)
	}
	jsonw.RawString("}}\n")
	n, err := w.Write(jsonw.Bytes())
	jsonw.Reset()
	return n, err
}
