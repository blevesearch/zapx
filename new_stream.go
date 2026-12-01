//  Copyright (c) 2026 Couchbase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// 		http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package zap

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/golang/snappy"

	index "github.com/blevesearch/bleve_index_api"
	segment "github.com/blevesearch/scorch_segment_api/v2"
)

// Streaming segment construction.
//
// The batch path walks the document slice four times, so every document stays
// reachable until the segment is finished and GC mark cost scales with batch
// size. This path touches each document once and drops it, at two costs:
// field IDs are assigned in ARRIVAL order (see the fieldsSame note in Done()),
// and sections cannot pre-size their backing arrays, so they grow by append.
//
// Every registered section is fed, as on the batch path. Nested documents are
// the one thing not supported: they need the parent/child edge list that
// flattenNestedDocuments builds, so they are rejected rather than mis-indexed.

func (z *ZapPlugin) NewStreamingSegment(config map[string]interface{}) (
	segment.StreamingSegmentBuilder, error) {
	return newStreamBuilder(DefaultChunkMode, config)
}

type streamBuilder struct {
	bytesWritten uint64 // atomic; kept first for alignment on 32-bit

	chunkMode uint32
	config    map[string]interface{}
	stats     *segment.Stats

	br bytes.Buffer
	w  *FileWriter

	// name -> field id + 1, assigned in arrival order
	fieldsMap     map[string]uint16
	fieldsInv     []string
	fieldsOptions map[string]index.FieldIndexingOptions

	opaque map[int]resetable

	docNum uint32

	// stored-field state, written per document as it arrives
	metaBuf          bytes.Buffer
	tmp0, tmp1       []byte
	docStoredOffsets []uint64
	docStoredFields  map[uint16]interimStoredField

	done bool
}

func newStreamBuilder(chunkMode uint32, config map[string]interface{}) (
	*streamBuilder, error) {
	zapStats, ok := config[segment.StatsKey].(*segment.Stats)
	if !ok || zapStats == nil {
		zapStats = new(segment.Stats)
	}

	s := &streamBuilder{
		chunkMode:       chunkMode,
		config:          config,
		stats:           zapStats,
		fieldsMap:       map[string]uint16{},
		fieldsOptions:   map[string]index.FieldIndexingOptions{},
		opaque:          map[int]resetable{},
		docStoredFields: map[uint16]interimStoredField{},
	}
	s.w = NewFileWriterEmpty(NewCountHashWriter(&s.br))

	// _id is always field 0, always indexed and stored: it is the canonical
	// document identifier and must be retrievable regardless of user options.
	s.getOrDefineField("_id")
	s.fieldsOptions["_id"] = index.IndexField | index.StoreField

	args := map[string]interface{}{
		"chunkMode":     s.chunkMode,
		"fieldsMap":     s.fieldsMap,
		"fieldsInv":     s.fieldsInv,
		"fieldsOptions": s.fieldsOptions,
		"stats":         s.stats,
		"streaming":     true,
	}
	if config != nil {
		args["config"] = config
	}
	for i, x := range segmentSections {
		s.opaque[int(i)] = x.InitOpaque(args)
	}

	return s, nil
}

func (s *streamBuilder) getOrDefineField(fieldName string) int {
	fieldIDPlus1, exists := s.fieldsMap[fieldName]
	if !exists {
		fieldIDPlus1 = uint16(len(s.fieldsInv) + 1)
		s.fieldsMap[fieldName] = fieldIDPlus1
		s.fieldsInv = append(s.fieldsInv, fieldName)
		// the slice header changed, so re-publish it to the sections
		for _, op := range s.opaque {
			op.Set("fieldsInv", s.fieldsInv)
		}
	}
	return int(fieldIDPlus1 - 1)
}

func (s *streamBuilder) AddDocuments(docs []index.Document) error {
	for _, doc := range docs {
		if err := s.addDocument(doc); err != nil {
			return err
		}
	}
	return nil
}

func (s *streamBuilder) addDocument(doc index.Document) error {
	if s.done {
		return fmt.Errorf("zapx streaming: AddDocuments after Done")
	}
	// Nested documents need the parent/child edge list that the batch path
	// builds in flattenNestedDocuments; not wired up here.
	if nd, ok := doc.(index.NestedDocument); ok {
		nested := 0
		nd.VisitNestedDocuments(func(index.Document) { nested++ })
		if nested > 0 {
			return fmt.Errorf("zapx streaming: nested documents unsupported")
		}
	}

	docNum := s.docNum

	// --- index the fields into the section opaques ---
	// Every registered section sees every field, as the batch path does; each
	// one type-asserts for the fields it handles. Ranging over segmentSections
	// rather than indexing it also keeps the build tags honest, since the faiss
	// section is only registered under `vectors`.
	visit := func(field index.Field) {
		fieldID := uint16(s.getOrDefineField(field.Name()))
		s.fieldsOptions[field.Name()] |= field.Options()

		for _, section := range segmentSections {
			section.Process(s.opaque, docNum, field, fieldID)
		}
	}
	doc.VisitComposite(func(field index.CompositeField) { visit(field) })
	doc.VisitFields(visit)

	// MaxUint16 signals "done with this document" so a section can flush its
	// per-document accumulation.
	for _, section := range segmentSections {
		section.Process(s.opaque, docNum, nil, math.MaxUint16)
	}

	// --- write this document's stored fields immediately ---
	if err := s.writeStoredFieldsForDoc(doc); err != nil {
		return err
	}

	s.docNum++
	atomic.AddUint64(&s.stats.TotNewDocsProcessed, 1)
	return nil
}

func (s *streamBuilder) writeStoredFieldsForDoc(doc index.Document) error {
	varBuf := make([]byte, binary.MaxVarintLen64)
	metaEncode := func(val uint64) (int, error) {
		wb := binary.PutUvarint(varBuf, val)
		return s.metaBuf.Write(varBuf[:wb])
	}

	clear(s.docStoredFields)

	var validationErr error
	doc.VisitFields(func(field index.Field) {
		fieldID := uint16(s.getOrDefineField(field.Name()))
		if field.Options().IsStored() {
			isf := s.docStoredFields[fieldID]
			isf.vals = append(isf.vals, field.Value())
			isf.typs = append(isf.typs, field.EncodedFieldType())
			isf.arrayposs = append(isf.arrayposs, field.ArrayPositions())
			s.docStoredFields[fieldID] = isf
		}
		if err := ValidateDocFields(field); err != nil && validationErr == nil {
			validationErr = err
		}
	})
	if validationErr != nil {
		return validationErr
	}

	idField, ok := s.docStoredFields[uint16(0)]
	if !ok || len(idField.vals) == 0 {
		return fmt.Errorf("zapx streaming: document has no _id stored field")
	}
	idFieldVal := idField.vals[0]

	s.metaBuf.Reset()
	data := s.tmp0[:0]

	// _id first, as a length prefix, so ExternalID() can read it without
	// decompressing the rest -- same layout the batch path produces.
	if _, err := metaEncode(uint64(len(idFieldVal))); err != nil {
		return err
	}

	// Remaining fields in ascending fieldID order. IDs are arrival order rather
	// than sorted, which is fine: the reader recovers fieldID from the metadata
	// rather than from position.
	var curr int
	var err error
	for fieldID := 1; fieldID < len(s.fieldsInv); fieldID++ {
		isf, exists := s.docStoredFields[uint16(fieldID)]
		if !exists {
			continue
		}
		curr, data, err = persistStoredFieldValues(fieldID,
			isf.vals, isf.typs, isf.arrayposs, curr, metaEncode, data)
		if err != nil {
			return err
		}
	}

	metaBytes := s.metaBuf.Bytes()
	compressed := snappy.Encode(s.tmp1[:cap(s.tmp1)], data)
	s.tmp0, s.tmp1 = data, compressed
	atomic.AddUint64(&s.bytesWritten, uint64(len(compressed)))

	s.docStoredOffsets = append(s.docStoredOffsets, uint64(s.w.Count()))

	combined := make([]byte, len(idFieldVal)+len(compressed))
	copy(combined, idFieldVal)
	copy(combined[len(idFieldVal):], compressed)

	bufMeta := s.w.process(metaBytes)
	bufCompressed := s.w.process(combined)
	if _, err := writeUvarints(s.w,
		uint64(len(bufMeta)), uint64(len(bufCompressed))); err != nil {
		return err
	}
	if _, err := s.w.Write(bufMeta); err != nil {
		return err
	}
	if _, err := s.w.Write(bufCompressed); err != nil {
		return err
	}
	return nil
}

func (s *streamBuilder) Done() (segment.Segment, uint64, error) {
	if s.done {
		return nil, 0, fmt.Errorf("zapx streaming: Done called twice")
	}
	s.done = true

	// the stored-field index: one offset per document
	storedIndexOffset := uint64(s.w.Count())
	for _, offset := range s.docStoredOffsets {
		if err := binary.Write(s.w, binary.BigEndian, offset); err != nil {
			return nil, 0, err
		}
	}

	// The child -> parent edge count MUST follow the stored index even when
	// zero: CountRoot() reads it, and omitting it makes the reader parse
	// whatever comes next as the count, silently under-reporting DocCount.
	// Streaming rejects nested documents, so this is always 0.
	edgeBuf := make([]byte, binary.MaxVarintLen64)
	n := binary.PutUvarint(edgeBuf, 0)
	if _, err := s.w.Write(edgeBuf[:n]); err != nil {
		return nil, 0, err
	}

	// tell the sections how many documents they are sizing for -- the batch
	// path derives this from len(results), which a streaming builder has not
	// got until now
	for _, op := range s.opaque {
		op.Set("numDocs", uint64(s.docNum))
	}

	for _, x := range segmentSections {
		if err := x.Persist(s.opaque, s.w); err != nil {
			return nil, 0, err
		}
	}
	for _, opaque := range s.opaque {
		if io, ok := opaque.(segment.DiskStatsReporter); ok {
			atomic.AddUint64(&s.bytesWritten, io.BytesWritten())
		}
	}

	// NOTE: fieldsInv is emitted in ARRIVAL order, not sorted. mergeFields()
	// compares field lists positionally to decide fieldsSame, which gates the
	// byte-copy fast path in merge. Arrival order is stable for a given
	// mapping, so fieldsSame holds in practice, but a heterogeneous corpus
	// could fall off that path.
	sectionsIndexOffset, err := persistFieldsSection(s.fieldsInv, s.fieldsOptions, s.w, s.opaque)
	if err != nil {
		return nil, 0, err
	}

	sb, err := InitSegmentBase(s.br.Bytes(), s.w.Sum32(), s.chunkMode,
		uint64(s.docNum), storedIndexOffset, sectionsIndexOffset, s.config, s.stats)
	if err != nil {
		return nil, 0, err
	}
	sb.setBytesWritten(atomic.LoadUint64(&s.bytesWritten))

	atomic.AddUint64(&s.stats.TotNewRootDocsProcessed, uint64(s.docNum))

	return sb, uint64(len(s.br.Bytes())), nil
}
