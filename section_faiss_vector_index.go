//  Copyright (c) 2023 Couchbase, Inc.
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

//go:build vectors
// +build vectors

package zap

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"sync/atomic"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	index "github.com/blevesearch/bleve_index_api"
	faiss "github.com/blevesearch/go-faiss"
	seg "github.com/blevesearch/scorch_segment_api/v2"
)

func init() {
	registerSegmentSection(SectionFaissVectorIndex, &faissVectorIndexSection{})
	invertedTextIndexSectionExclusionChecks = append(invertedTextIndexSectionExclusionChecks, func(field index.Field) bool {
		_, ok := field.(index.VectorField)
		return ok
	})
	faiss.SetOMPThreads(defaultFaissOMPThreads)
}

const (
	// Set the default number of OMP threads to be used by FAISS
	// to 1 since openMP does not support goroutine based threading well.
	defaultFaissOMPThreads = 1
	// Divide the estimated nprobe with this value to optimize
	// for latency.
	nprobeLatencyOptimization = 2
	// The threshold for number of vectors at or beyond which we start building
	// the IVF class of indexes. It is also the point at which a fast-merge
	// segment becomes eligible for a native merge, since below it the index is
	// plain Flat and has no inverted lists to merge.
	ivfThreshold = 1000
	// The threshold for number of vectors at or beyond which we start building
	// the IVF class of indexes with SQ8 quantization for memory efficiency.
	// Only reached when fast merge is off; a fast-merge field is quantized from
	// ivfThreshold up, so that every IVF segment it writes shares one type.
	ivfSq8Threshold = 10000
	// Number of training vectors per centroid used while training an IVF index.
	// faiss warns below 39 points per centroid, so this is the smallest value
	// that keeps every cluster well fed while training on as little data as
	// possible.
	trainingPointsPerCentroid = 40
)

// Vector index types supported.
type faissIndexType uint64

const (
	// faissFP32Index represents the standard float32 index in Faiss,
	// which stores vectors in 32-bit floating point format.
	faissFP32Index faissIndexType = iota
	// faissBIVFIndex represents the binary IVF index in Faiss,
	// which stores vectors in a 8-bit binary format.
	faissBIVFIndex
)

// Errors for invariant violations related to fast merge and trained index retrieval.
var (
	ErrorTrainedIndexNotIVF   error = errors.New("trained index is not an IVF index, which is required for fast merge")
	ErrorFastMergeIndexNotIVF error = errors.New("fast merge is only supported for IVF indexes")
)

type faissVectorIndexSection struct {
}

func (v *faissVectorIndexSection) Process(opaque map[int]resetable, docNum uint32, field index.Field, fieldID uint16) {
	if fieldID == math.MaxUint16 {
		return
	}
	if vf, ok := field.(index.VectorField); ok {
		vo := v.getVectorIndexOpaque(opaque)
		vo.process(vf, fieldID, docNum)
	}
}

func (v *faissVectorIndexSection) Persist(opaque map[int]resetable, w *FileWriter) error {
	vo := v.getVectorIndexOpaque(opaque)
	return vo.writeVectorIndexes(w)
}

func (v *faissVectorIndexSection) AddrForField(opaque map[int]resetable, fieldID int) int {
	vo := v.getVectorIndexOpaque(opaque)
	return vo.fieldAddrs[uint16(fieldID)]
}

// vecIndexInfo contains information specific to a vector index,
// including metadata and the faiss index pointer itself.
type vecIndexInfo struct {
	startOffset       int
	indexSize         uint64
	vecIds            []int64
	nvecs             int
	indexOptimizedFor string
	indexType         faissIndexType
	index             faissIndex
}

// Merge merges vector indexes from multiple segments into a single index.
func (v *faissVectorIndexSection) Merge(opaque map[int]resetable, segments []*SegmentBase,
	drops []*roaring.Bitmap, fieldsInv []string, newDocNumsIn [][]uint64, w *FileWriter,
	closeCh chan struct{}) error {
	vo := v.getVectorIndexOpaque(opaque)

	var totalVecFields int
	// preallocating the space over here, if there are too many fields
	// in the segment this will help by avoiding multiple allocation
	// calls.
	// the segments with valid vector sections in them
	vecSegs := make([]*SegmentBase, 0, len(segments))
	// vector index information from those segments
	indexes := make([]*vecIndexInfo, 0, len(segments))
	// mapping from vector IDs to docIDs across segments
	vecToDocID := make([]uint64, 0, len(segments))

	// for every field, gather the vector indexes from the segments
	// that have them, merge them and write them out to the writer.
	for fieldID, fieldName := range fieldsInv {
		// continue if field is not required to be indexed
		if !vo.fieldsOptions[fieldName].IsIndexed() {
			continue
		}
		indexes = indexes[:0] // resizing the slices
		vecSegs = vecSegs[:0]
		vecToDocID = vecToDocID[:0]
		for segI, sb := range segments {
			if isClosed(closeCh) {
				return seg.ErrClosed
			}
			if _, ok := sb.fieldsMap[fieldName]; !ok {
				continue
			}
			// check if the section address is a valid one for "fieldName" in the
			// segment sb. the local fieldID (fetched by the fieldsMap of the sb)
			// is to be used while consulting the fieldsSectionsMap
			pos := int(sb.fieldsSectionsMap[sb.fieldsMap[fieldName]-1][SectionFaissVectorIndex])
			if pos == 0 {
				continue
			}
			// loading doc values - adhering to the sections format. never
			// valid values for vector section
			_, n := binary.Uvarint(sb.mem[pos : pos+binary.MaxVarintLen64])
			pos += n
			_, n = binary.Uvarint(sb.mem[pos : pos+binary.MaxVarintLen64])
			pos += n

			// read the vector index optimization type represented as an int
			indexOptimizationTypeInt, n := binary.Uvarint(sb.mem[pos : pos+binary.MaxVarintLen64])
			pos += n
			// read the number of vectors
			numVecs, n := binary.Uvarint(sb.mem[pos : pos+binary.MaxVarintLen64])
			pos += n

			// track the valid vectors to be reconstructed for this segment
			// during the merge operation.
			newIndexInfo := &vecIndexInfo{
				indexOptimizedFor: index.VectorIndexOptimizationsReverseLookup[int(indexOptimizationTypeInt)],
				vecIds:            make([]int64, 0, numVecs),
				nvecs:             int(numVecs),
			}

			// read the length of the docID list
			listLen, n := binary.Uvarint(sb.mem[pos : pos+binary.MaxVarintLen64])
			pos += n
			buf, err := sb.fileReader.process(sb.mem[pos : pos+int(listLen)])
			if err != nil {
				return err
			}
			pos += int(listLen)

			bufPos := 0
			bufLen := len(buf)
			for vecID := 0; vecID < int(numVecs); vecID++ {
				docID, n := binary.Uvarint(buf[bufPos:min(bufPos+binary.MaxVarintLen64, bufLen)])
				bufPos += n
				// check if this docID is dropped in the new segment
				newDocID := newDocNumsIn[segI][uint32(docID)]
				if newDocID != docDropped {
					// valid docID, track the mapping
					vecToDocID = append(vecToDocID, newDocID)
					// if the remapped doc ID is valid, track it
					// as part of vecs to be reconstructed (for larger indexes).
					// This accounts only for valid vector IDs, so deleted
					// ones won't be reconstructed in the final index.
					newIndexInfo.vecIds = append(newIndexInfo.vecIds, int64(vecID))
				}
			}

			atomic.AddUint64(&vo.stats.TotVecSectionVecsDeleted, uint64(newIndexInfo.nvecs-len(newIndexInfo.vecIds)))
			if len(newIndexInfo.vecIds) == 0 {
				// no valid vectors to be merged from this segment
				continue
			}

			// read the type of vector index
			indexType, n := binary.Uvarint(sb.mem[pos : pos+binary.MaxVarintLen64])
			pos += n
			// read the size of the vector index
			indexSize, n := binary.Uvarint(sb.mem[pos : pos+binary.MaxVarintLen64])
			pos += n
			// record the start offset and size of the vector index
			newIndexInfo.startOffset = pos
			newIndexInfo.indexSize = indexSize
			newIndexInfo.indexType = faissIndexType(indexType)
			vecSegs = append(vecSegs, sb)
			indexes = append(indexes, newIndexInfo)
			pos += int(indexSize)
		}
		// continue if there are absolutely no valid vectors present in the segment
		// for this field and crucially don't store the section start offset in it
		if len(indexes) == 0 || len(vecToDocID) == 0 {
			continue
		}

		totalVecFields++
		count := w.Count()
		err := vo.flushSectionMetadata(fieldID, w, vecToDocID, indexes)
		if err != nil {
			return err
		}
		atomic.AddUint64(&vo.stats.TotVecSectionMetadataBytesWritten, uint64(w.Count()-count))

		// we're going to use the trained index template regardless of whether there's
		// a update/delete in the segments being merged and we let the fast merge
		// path handle what exactly to do in such cases.
		trainedIndex, err := trainedIndexFromConfig(vo.config, fieldName)
		if err != nil {
			return err
		}

		useGPU := vo.fieldsOptions[fieldName].UseGPU()
		err = vo.mergeAndWriteVectorIndexes(trainedIndex, vecSegs, indexes, w, closeCh, useGPU)
		if err != nil {
			return err
		}
	}

	// the merge thread that saw the highest number of total vector fields across all segments being merged,
	// updates the stat value
	casSetIfGreaterUint64(&vo.stats.TotVecSectionFieldsIndexed, uint64(totalVecFields))
	return nil
}

func casSetIfGreaterUint64(addr *uint64, newVal uint64) bool {
	for {
		oldVal := atomic.LoadUint64(addr)
		if newVal <= oldVal {
			return false
		}
		if atomic.CompareAndSwapUint64(addr, oldVal, newVal) {
			return true
		}
	}
}

func trainedIndexFromConfig(config map[string]interface{}, fieldName string) (faissIndexIVF, error) {
	if config == nil {
		return nil, nil
	}
	var trainedIndexFor index.TrainedIndexCallbackFn
	var trainingParams *index.TrainingParams
	var rv faissIndex
	if cb, ok := config[index.TrainedIndexCallback]; ok {
		trainedIndexFor = cb.(index.TrainedIndexCallbackFn)
	}
	if tp, ok := config[index.TrainingKey]; ok {
		trainingParams = tp.(*index.TrainingParams)
	}
	// if we have a callback registered AND if the training params are not set:
	//  - fastmerge is supported for this index
	// 	- we're not in the training phase of index creation where you want to be
	//    able to reconstruct the vectors for training
	if trainedIndexFor != nil && trainingParams == nil {
		trainedIndex, err := trainedIndexFor(fieldName)
		if err != nil {
			return nil, err
		}
		if trainedIndex != nil {
			rv = trainedIndex.(faissIndex)
		}
	}
	if rv == nil {
		return nil, nil
	}

	trainedIndex := rv.castIVF()
	if trainedIndex == nil {
		return nil, ErrorTrainedIndexNotIVF
	}
	return trainedIndex, nil
}

func (v *vectorIndexOpaque) flushSectionMetadata(fieldID int, w *FileWriter,
	vecToDocID []uint64, indexes []*vecIndexInfo) error {
	tempBuf := v.grabBuf(binary.MaxVarintLen64)
	fieldStart := w.Count()

	// marking the fact that for vector index, doc values are not valid by
	// storing fieldNotUninverted values.
	n := binary.PutUvarint(tempBuf, fieldNotUninverted)
	_, err := w.Write(tempBuf[:n])
	if err != nil {
		return err
	}
	n = binary.PutUvarint(tempBuf, fieldNotUninverted)
	_, err = w.Write(tempBuf[:n])
	if err != nil {
		return err
	}

	// write the index optimization type
	n = binary.PutUvarint(tempBuf, uint64(index.SupportedVectorIndexOptimizations[indexes[0].indexOptimizedFor]))
	_, err = w.Write(tempBuf[:n])
	if err != nil {
		return err
	}
	// write the number of vectors
	n = binary.PutUvarint(tempBuf, uint64(len(vecToDocID)))
	_, err = w.Write(tempBuf[:n])
	if err != nil {
		return err
	}

	buf := make([]byte, binary.MaxVarintLen64*len(vecToDocID))
	bufPos := 0
	for _, docID := range vecToDocID {
		n = binary.PutUvarint(buf[bufPos:], docID)
		bufPos += n
	}
	buf = w.process(buf[:bufPos])

	// write the size of the vector to docID map
	n = binary.PutUvarint(tempBuf, uint64(len(buf)))
	_, err = w.Write(tempBuf[:n])
	if err != nil {
		return err
	}
	// write the vecID -> docID mapping
	_, err = w.Write(buf)
	if err != nil {
		return err
	}

	// record the fieldStart value for this section.
	v.fieldAddrs[uint16(fieldID)] = fieldStart
	return nil
}

// Calculates the nprobe count, given nlist(number of centroids) based on
// the metric the index is optimized for.
func calculateNprobe(nlist int, indexOptimizedFor string) int32 {
	nprobe := int32(math.Sqrt(float64(nlist)))
	if indexOptimizedFor == index.IndexOptimizedForLatency {
		nprobe /= nprobeLatencyOptimization
		if nprobe < 1 {
			nprobe = 1
		}
	}
	return nprobe
}

// todo: need to detect and handle data drift in a more intelligent way
func (v *vectorIndexOpaque) fastMergeIndexes(trainedIndex faissIndexIVF, cfg *faissIndexConfig,
	vecIndexes []*vecIndexInfo, w *FileWriter, closeCh chan struct{}) error {
	// create a faissIndex for the merged index using nlist and nprobe from the
	// trained index's config. cfg is always a CPU config here, since setQuantizers
	// and the native merge below are CPU-only operations.
	nprobe, nlist := trainedIndex.ivfParams()
	cfg.nlist = nlist
	mergedIdx, err := faissIndexFactory(cfg)
	if err != nil {
		return err
	}
	defer mergedIdx.close()

	// cast to IVF index to be able to set the quantizer for the fast merge
	ivfMergedIdx := mergedIdx.castIVF()
	if ivfMergedIdx == nil {
		return ErrorFastMergeIndexNotIVF
	}
	err = ivfMergedIdx.setDirectMap(1)
	if err != nil {
		return err
	}
	// setting the same nprobe value in the merged index as the centroid
	// index to ensure that we probe the same number of clusters
	ivfMergedIdx.setNProbe(int32(nprobe))
	// using the trained index to copy the quantizers and set them in the final
	// merged index
	if err = ivfMergedIdx.setQuantizers(trainedIndex); err != nil {
		return errFastMergeIncompatible
	}

	// Reconstruction buffer for the non-merge_from paths.
	var reconsVecs []float32
	reconsAndAddFrom := func(vecIDs []int64, srcIdx faissIndex) error {
		per := vectorsPerChunk(cfg.dimension)
		if reconsVecs == nil {
			reconsVecs = make([]float32, per*cfg.dimension)
		}
		for start := 0; start < len(vecIDs); start += per {
			if isClosed(closeCh) {
				return seg.ErrClosed
			}
			end := start + per
			if end > len(vecIDs) {
				end = len(vecIDs)
			}
			ids := vecIDs[start:end]

			chunk := reconsVecs[:len(ids)*cfg.dimension]
			chunk, rerr := srcIdx.reconstructBatch(ids, chunk)
			if rerr != nil {
				return rerr
			}
			vecSet, verr := newVectorSet(cfg.dimension, chunk)
			if verr != nil {
				return verr
			}
			if cfg.indexType == faissBIVFIndex {
				vecSet.binarize()
			}
			if aerr := ivfMergedIdx.add(vecSet); aerr != nil {
				return aerr
			}
		}
		atomic.AddUint64(&v.stats.TotVecSectionVecsReconstructed, uint64(len(vecIDs)))
		return nil
	}

	for _, vi := range vecIndexes {
		if isClosed(closeCh) {
			return seg.ErrClosed
		}
		childIdx := vi.index
		if len(vi.vecIds) == vi.nvecs {
			mergeErr := ivfMergedIdx.mergeFrom(childIdx, mergedIdx.ntotal())
			if mergeErr == nil {
				atomic.AddUint64(&v.stats.TotVecSectionFastMerges, 1)
				continue
			}
			if !errors.Is(mergeErr, errIndexNotMergeable) {
				return fmt.Errorf("fast merge failed after merge_from had begun, "+
					"source index is no longer intact: %w", mergeErr)
			}
			// Declined with both indexes intact, so fall through and
			// reconstruct this one from a source that is still whole.
		}

		// Reconstruct and add against the trained template.
		if err = reconsAndAddFrom(vi.vecIds, childIdx); err != nil {
			return err
		}
	}

	tempBuf := v.grabBuf(binary.MaxVarintLen64)
	// write the type of the vector index
	n := binary.PutUvarint(tempBuf, uint64(cfg.indexType))
	_, err = w.Write(tempBuf[:n])
	if err != nil {
		return err
	}

	return mergedIdx.write(tempBuf, w)
}

func (v *vectorIndexOpaque) mergeAndWriteVectorIndexes(trainedIndex faissIndexIVF, sbs []*SegmentBase,
	vecIndexes []*vecIndexInfo, w *FileWriter, closeCh chan struct{}, useGPU bool) error {
	// safe to assume that all the indexes are of the same config values, given
	// that they are extracted from the field mapping info.
	var dims, metric, indexDataCap, reconsCap, nvecs int
	var indexOptimizedFor string
	var indexType faissIndexType
	var validMerge bool
	var err error

	atomic.AddUint64(&v.stats.TotVecSectionMergesBegin, 1)
	start := time.Now()

	defer func() {
		if err == nil {
			atomic.AddUint64(&v.stats.TotVecSectionMergeTime, uint64(time.Since(start)))
		} else {
			atomic.AddUint64(&v.stats.TotVecSectionMergeErr, 1)
		}
		atomic.AddUint64(&v.stats.TotVecSectionMergesEnd, 1)
	}()

	for segI, segBase := range sbs {
		// Considering merge operations on vector indexes are expensive, it is
		// worth including an early exit if the merge is aborted, saving us
		// the resource spikes, even if temporary.
		if isClosed(closeCh) {
			freeReconstructedIndexes(vecIndexes)
			return seg.ErrClosed
		}
		// track which index we are currently processing
		currVecIndex := vecIndexes[segI]
		currNumVecs := len(currVecIndex.vecIds)
		// if no valid vectors for this index, don't bring it into memory
		if currNumVecs == 0 {
			continue
		}

		// read the serialized index bytes
		fIndexBytes, err := segBase.fileReader.process(segBase.mem[currVecIndex.startOffset : currVecIndex.startOffset+int(currVecIndex.indexSize)])
		if err != nil {
			freeReconstructedIndexes(vecIndexes)
			return err
		}

		ioFlags := faissIOFlags
		if trainedIndex == nil {
			ioFlags = faissIOFlagsReadOnly
		}
		reconsParams := newFaissIndexParams(currVecIndex.indexOptimizedFor, currVecIndex.nvecs, ioFlags, v.fastMergeEnabled())
		reconsParams.stats = v.stats
		// load binary index from disk if present
		if currVecIndex.indexType == faissBIVFIndex {
			// get to the bivf part of the vector index section
			pos := currVecIndex.startOffset + int(currVecIndex.indexSize)
			binSize, n := binary.Uvarint(segBase.mem[pos : pos+binary.MaxVarintLen64])
			pos += n
			bIndexBytes, err := segBase.fileReader.process(segBase.mem[pos : pos+int(binSize)])
			if err != nil {
				freeReconstructedIndexes(vecIndexes)
				return err
			}

			vecIndexes[segI].index, err = newFaissBinaryIndexFromBytes(bIndexBytes, fIndexBytes, reconsParams)
		} else {
			vecIndexes[segI].index, err = newFaissFloat32IndexFromBytes(fIndexBytes, reconsParams)
		}
		if err != nil {
			freeReconstructedIndexes(vecIndexes)
			return err
		}

		// set the dims and metric values from the constructed index.
		dims = vecIndexes[segI].index.dim()
		// at least one valid index to be merged, mark the merge as valid.
		validMerge = true
		metric = vecIndexes[segI].index.metricType()
		indexOptimizedFor = currVecIndex.indexOptimizedFor
		indexType = currVecIndex.indexType
		// update trackers for buffer capacities
		indexReconsLen := currNumVecs * dims
		if indexReconsLen > reconsCap {
			reconsCap = indexReconsLen
		}
		indexDataCap += indexReconsLen

		nvecs += currNumVecs
	}

	// not a valid merge operation as there are no valid indexes to merge.
	if !validMerge {
		return nil
	}
	// if no valid vectors after merge, nothing to do
	if nvecs == 0 {
		// no valid vectors for this index, so we don't even have to
		// record it in the section
		freeReconstructedIndexes(vecIndexes)
		return nil
	}

	// create the faiss index config to hold the merged data, either via fast merge or reconstruction
	nlist := v.numCentroids(nvecs)

	// can use fast merge
	if trainedIndex != nil && nvecs >= ivfThreshold {
		config := newFaissIndexConfig(indexType, indexOptimizedFor, dims, metric, nvecs, nlist, false, v.fastMergeEnabled(), v.stats)
		err := v.fastMergeIndexes(trainedIndex, config, vecIndexes, w, closeCh)
		switch {
		case err == nil:
			// free the indexes as we won't need them anymore after the fast merge
			freeReconstructedIndexes(vecIndexes)
			return nil
		case errors.Is(err, errFastMergeIncompatible):
			// Not an error: this merge cannot use the template, so fall
			// THROUGH to the reconstruct path.
		default:
			atomic.AddUint64(&v.stats.TotVecSectionFastMergeErrs, 1)
			return err
		}
	}

	// Reconstruct Merge Path:
	config := newFaissIndexConfig(indexType, indexOptimizedFor, dims, metric, nvecs, nlist, useGPU, v.fastMergeEnabled(), v.stats)
	// merging of indexes with reconstruction method.
	atomic.AddUint64(&v.stats.TotVecSectionNaiveMerges, 1)

	if !useGPU {
		err = v.sampledReconstructMerge(config, vecIndexes, nvecs, w, closeCh)
		freeReconstructedIndexes(vecIndexes)
		return err
	}

	// the vecIds in each index contain only the valid vectors,
	// so we reconstruct only those.
	indexData := make([]float32, 0, indexDataCap)
	// reusable buffer for reconstruction
	recons := make([]float32, 0, reconsCap)
	for idx, currVecIndex := range vecIndexes {
		if isClosed(closeCh) {
			freeReconstructedIndexes(vecIndexes)
			return seg.ErrClosed
		}
		currNumVecs := len(currVecIndex.vecIds)
		// reconstruct the vectors only if present, it could be that
		// some of the indexes had all of their vectors updated/deleted.
		if currNumVecs > 0 && vecIndexes[idx] != nil {
			neededReconsLen := currNumVecs * config.dimension
			recons = recons[:neededReconsLen]
			var err error
			fIndex := vecIndexes[idx].index
			recons, err = fIndex.reconstructBatch(currVecIndex.vecIds, recons)
			if err != nil {
				freeReconstructedIndexes(vecIndexes)
				return err
			}
			atomic.AddUint64(&v.stats.TotVecSectionVecsReconstructed, uint64(currNumVecs))
			indexData = append(indexData, recons...)
		}
	}

	// freeing the reconstructed indexes immediately - waiting till the end
	// to do the same is not needed because the following operations don't need
	// the reconstructed ones anymore and doing so will hold up memory which can
	// be detrimental while creating indexes during introduction.
	freeReconstructedIndexes(vecIndexes)

	vecSet, err := newVectorSet(config.dimension, indexData)
	if err != nil {
		return err
	}
	return v.writeFaissIndex(vecSet, config, nil, w)
}

// constructs a faiss on the vectors according to the provided config and writes it out
// the given writer
// if a trainer is provided, it will use the trainer's centroids to construct the index
func (v *vectorIndexOpaque) writeFaissIndex(vecs *vectorSet, config *faissIndexConfig,
	trainer faissIndexIVF, w *FileWriter) error {
	// create the faiss index based on the provided description string, and the metric type.
	index, err := faissIndexFactory(config)
	if err != nil {
		return err
	}
	// ensure the faiss index is closed after use
	defer index.close()

	// binarize the vectors for BIVF indexes
	if config.indexType == faissBIVFIndex {
		vecs.binarize()
	}
	// if we are using an IVF index, train and add first, then set the direct map
	// and nprobe. The order matters for GPU indexes: CloneToCPU (done inside
	// train and add) clears the direct map and nprobe, so they must be set after.
	if ivfIndex := index.castIVF(); ivfIndex != nil {
		atomic.AddUint64(&v.stats.TotVecSectionIVFIndexesCreated, 1)
		if trainer != nil {
			// Adopt the shared centroid space.
			if err = ivfIndex.setQuantizers(trainer); err != nil {
				return err
			}
		} else {
			// sample a training set of vectors from the input vector set
			// and train the index on it
			trainingSet := sampleTrainingVectors(vecs, trainingSetSize(config.nlist, vecs.nvecs))
			start := time.Now()
			err = ivfIndex.train(trainingSet)
			if err != nil {
				return err
			}

			v.recordTrainingTime(start)
		}

		// then add the vectors to the trained index
		err = index.add(vecs)
		if err != nil {
			return err
		}

		// the direct map maintained in the IVF index is essential for the
		// reconstruction of vectors based on the sequential vector IDs in the
		// future merges use direct map type 1 -> array based direct map, since
		// we have sequential vector IDs starting from 0 to N-1.
		err = ivfIndex.setDirectMap(1)
		if err != nil {
			return err
		}
		// calculate nprobe using a heuristic.
		nprobe := calculateNprobe(config.nlist, config.optimizationType)
		ivfIndex.setNProbe(nprobe)
	} else {
		atomic.AddUint64(&v.stats.TotVecSectionFlatIndexesCreated, 1)
		// add the vectors to the index using sequential vector IDs starting
		// from 0 to N-1
		err = index.add(vecs)
		if err != nil {
			return err
		}
	}

	return v.emitFaissIndex(index, config, w)
}

// records how long a training run took against whichever of the two counters
// this index build belongs to.
func (v *vectorIndexOpaque) recordTrainingTime(start time.Time) {
	if v.trainingPhase {
		atomic.AddUint64(&v.stats.TotVecSectionTrainingPhaseTrainingTime, uint64(time.Since(start)))
	} else {
		atomic.AddUint64(&v.stats.TotVecSectionTrainingTime, uint64(time.Since(start)))
	}
	atomic.AddUint64(&v.stats.TotVecSectionTrainOps, 1)
}

// writes out the index type marker followed by the serialized index.
func (v *vectorIndexOpaque) emitFaissIndex(index faissIndex,
	config *faissIndexConfig, w *FileWriter) error {
	// get a temporary buffer for writing out the index
	tempBuf := v.grabBuf(binary.MaxVarintLen64)
	// write the type of the vector index
	n := binary.PutUvarint(tempBuf, uint64(config.indexType))
	_, err := w.Write(tempBuf[:n])
	if err != nil {
		return err
	}

	// serialize the index into the writer
	return index.write(tempBuf, w)
}

// returns the index description string and index type constant for the binary
// index to be created based on the number of vectors and centroids.
func determineBinaryIndexToUse(nvecs, nlist int) string {
	switch {
	case nvecs >= ivfThreshold:
		return fmt.Sprintf("BIVF%d", nlist)
	default:
		return "BFlat"
	}
}

// returns the index type constant for the vector index to be created based on the
// index optimization type specified in the field mapping.
func determineIndexTypeFromOptimization(indexOptimizedFor string) faissIndexType {
	if index.OptimizationRequiresBinaryIndex(indexOptimizedFor) {
		return faissBIVFIndex
	}
	return faissFP32Index
}

// freeReconstructedIndexes closes all faiss indexes in the provided slice.
func freeReconstructedIndexes(vecIndexes []*vecIndexInfo) {
	for _, entry := range vecIndexes {
		if entry != nil && entry.index != nil {
			entry.index.close()
		}
	}
}

// grabBuf returns a reusable buffer of the given size, allocating a new one if needed.
func (v *vectorIndexOpaque) grabBuf(size int) []byte {
	buf := v.tmp0
	if cap(buf) < size {
		buf = make([]byte, size)
		v.tmp0 = buf
	}
	return buf[:size]
}

// determineCentroids determines the number of centroids to use for an IVF index.
func determineCentroids(nvecs int) int {
	var nlist int
	switch {
	case nvecs >= 200000:
		nlist = int(4 * math.Sqrt(float64(nvecs)))
	case nvecs >= ivfThreshold:
		// 100 points per cluster is a reasonable default, considering the default
		// minimum and maximum points per cluster is 39 and 256 respectively.
		// Since it's a recommendation to have a minimum of 10 clusters, 1000(100 * 10)
		// was chosen as the lower threshold.
		nlist = nvecs / 100
	}
	return nlist
}

func (vo *vectorIndexOpaque) numCentroids(nvecs int) int {
	nlist := determineCentroids(nvecs)
	if vo.config != nil {
		// training key is associated with some additional parameters such as num centroids
		// that might be specific to the fast merge path
		if tp, ok := vo.config[index.TrainingKey].(*index.TrainingParams); ok {
			nlist = tp.NumCentroids
		}
	}
	return nlist
}

// fastMergeEnabled reports whether this index is configured for fast merge.
func (vo *vectorIndexOpaque) fastMergeEnabled() bool {
	if vo.config == nil {
		return false
	}
	_, ok := vo.config[index.TrainedIndexCallback]
	return ok
}

// determineFloat32IndexToUse returns a description string for the float32
// index and quantizer type, and an index type constant.
func determineFloat32IndexToUse(nvecs, nlist int, optimizationType string, fastMerge bool) string {
	if nvecs < ivfThreshold {
		return "Flat"
	}
	switch optimizationType {
	case index.IndexBIVFWithBackingFlat:
		return "Flat"
	case index.IndexBIVFWithBackingSQ8:
		return "SQ8"
	case index.IndexOptimizedForMemoryEfficient:
		return fmt.Sprintf("IVF%d,SQ4", nlist)
	case index.IndexIVFRaBitQ:
		return fmt.Sprintf("IVF%d,RaBitQ", nlist)
	default:
		// A fast-merge field has no IVF,Flat tier
		if nvecs >= ivfSq8Threshold || fastMerge {
			return fmt.Sprintf("IVF%d,SQ8", nlist)
		}
		return fmt.Sprintf("IVF%d,Flat", nlist)
	}
}

func (vo *vectorIndexOpaque) writeVectorIndexes(w *FileWriter) error {
	// for every fieldID, contents to store over here are:
	//    1. the serialized representation of the dense vector index.
	//    2. its constituent metadata like:
	//        a. number of vectors
	//        b. dimension of vectors
	//        c. distance metric
	//        d. index optimization type
	//        e. vectorID -> docID mapping
	tempBuf := vo.grabBuf(binary.MaxVarintLen64)
	start := time.Now()
	for fieldID, content := range vo.fieldVectorIndex {
		// number of vectors to be indexed for this field
		nvecs := len(content.vecDocIDs)
		// Set the faiss metric type (default is Euclidean Distance or l2_norm)
		metric := faiss.MetricL2
		if content.metric == index.InnerProduct || content.metric == index.CosineSimilarity {
			// use the same FAISS metric for inner product and cosine similarity
			metric = faiss.MetricInnerProduct
		}

		// create a vector set wrapping the vector data
		vecSet, err := newVectorSet(content.dimension, content.vectors)
		if err != nil {
			return err
		}

		// record the fieldStart value for this section.
		fieldStart := w.Count()
		// writing out two offset values to indicate that the current field's
		// vector section doesn't have valid doc value content within it.
		n := binary.PutUvarint(tempBuf, fieldNotUninverted)
		_, err = w.Write(tempBuf[:n])
		if err != nil {
			return err
		}
		n = binary.PutUvarint(tempBuf, fieldNotUninverted)
		_, err = w.Write(tempBuf[:n])
		if err != nil {
			return err
		}

		// write the index optimization type
		n = binary.PutUvarint(tempBuf, uint64(index.SupportedVectorIndexOptimizations[content.optimizedFor]))
		_, err = w.Write(tempBuf[:n])
		if err != nil {
			return err
		}
		// write the number of vectors
		n = binary.PutUvarint(tempBuf, uint64(nvecs))
		_, err = w.Write(tempBuf[:n])
		if err != nil {
			return err
		}

		buf := make([]byte, binary.MaxVarintLen64*len(content.vecDocIDs))
		bufPos := 0
		for _, docID := range content.vecDocIDs {
			n = binary.PutUvarint(buf[bufPos:], uint64(docID))
			bufPos += n
		}
		buf = w.process(buf[:bufPos])

		// write the size of the vector to docID map
		n = binary.PutUvarint(tempBuf, uint64(len(buf)))
		_, err = w.Write(tempBuf[:n])
		if err != nil {
			return err
		}
		// write the vecID -> docID mapping
		_, err = w.Write(buf)
		if err != nil {
			return err
		}
		atomic.AddUint64(&vo.stats.TotVecSectionMetadataBytesWritten, uint64(w.Count()-fieldStart))

		nlist := vo.numCentroids(nvecs)
		// determine the type of vector index to be created based on the index optimization
		// and create the faiss index for the vectors associated with this field and
		// write out the index into the segment writer.
		indexType := determineIndexTypeFromOptimization(content.optimizedFor)

		// Adopt the trained template's centroid space when one exists
		var trainer faissIndexIVF
		if !vo.trainingPhase {
			if int(fieldID) < len(vo.fieldsInv) {
				trainer, err = trainedIndexFromConfig(vo.config, vo.fieldsInv[fieldID])
			}
			if err != nil {
				return err
			}
			if trainer != nil {
				if _, tnlist := trainer.ivfParams(); tnlist > 0 {
					nlist = tnlist
				}
			}
		}

		config := newFaissIndexConfig(indexType, content.optimizedFor, content.dimension, metric, nvecs, nlist, content.useGPU, vo.fastMergeEnabled(), vo.stats)
		err = vo.writeFaissIndex(vecSet, config, trainer, w)
		if err != nil {
			return err
		}

		// accounts for whatever data has been written out to the writer.
		vo.incrementBytesWritten(uint64(w.Count() - fieldStart))
		vo.fieldAddrs[fieldID] = fieldStart
	}
	atomic.AddUint64(&vo.stats.TotVecSectionIndexWriteTime, uint64(time.Since(start)))
	return nil
}

func (vo *vectorIndexOpaque) process(field index.VectorField, fieldID uint16, docNum uint32) {
	start := time.Now()
	defer func() {
		elapsed := uint64(time.Since(start))
		atomic.AddUint64(&vo.stats.TotVecSectionVecsProcessedTime, elapsed)
		if vo.trainingPhase {
			atomic.AddUint64(&vo.stats.TotVecSectionTrainingPhaseVecsProcessedTime, elapsed)
		}
	}()

	if fieldID == math.MaxUint16 {
		// doc processing checkpoint - no action needed
		return
	}
	name := field.Name()
	vec := field.Vector()
	dim := field.Dims()
	metric := field.Similarity()
	indexOptimizedFor := field.IndexOptimizedFor()
	useGPU := vo.fieldsOptions[name].UseGPU()

	// caller is supposed to make sure len(vec) is a multiple of dim.
	// Not double checking it here to avoid the overhead.
	// This accounts for multi-vector fields, where a field can have
	// multiple vectors associated with it. In this case we process all
	// vectors associated with the field as separate vectors.
	numVectors := len(vec) / dim
	for i := 0; i < numVectors; i++ {
		vector := vec[i*dim : (i+1)*dim]
		// check if we have content for this fieldID already
		content, ok := vo.fieldVectorIndex[fieldID]
		if !ok {
			// create an entry for this fieldID as this is the first time
			// we are seeing this field
			content = &vectorIndexContent{
				dimension:    dim,
				metric:       metric,
				optimizedFor: indexOptimizedFor,
				vectors:      make([]float32, 0, dim*numVectors*vo.numDocs),
				vecDocIDs:    make([]uint32, 0, numVectors*vo.numDocs),
				useGPU:       useGPU,
			}
			vo.fieldVectorIndex[fieldID] = content
		}
		// track the vector data and docIDs
		content.vectors = appendVectors(content.vectors, vector)
		content.vecDocIDs = appendVecDocIDs(content.vecDocIDs, docNum)
	}
	atomic.AddUint64(&vo.stats.TotNewVectorsProcessed, uint64(numVectors))
}

// vectorGrowthFloorDocs is the number of documents' worth of vectors the first
// growth step reserves when the document count is not known up front.
const vectorGrowthFloorDocs = 64

// appendVectors appends src to dst, doubling capacity whenever it must grow
func appendVectors(dst, src []float32) []float32 {
	if cap(dst)-len(dst) >= len(src) {
		return append(dst, src...)
	}
	newCap := cap(dst) * 2
	if newCap == 0 {
		newCap = len(src) * vectorGrowthFloorDocs
	}
	for newCap-len(dst) < len(src) {
		newCap *= 2
	}
	grown := make([]float32, len(dst), newCap)
	copy(grown, dst)
	return append(grown, src...)
}

// appendVecDocIDs is appendVectors for the parallel doc-number slice.
func appendVecDocIDs(dst []uint32, docNum uint32) []uint32 {
	if cap(dst) > len(dst) {
		return append(dst, docNum)
	}
	newCap := cap(dst) * 2
	if newCap == 0 {
		newCap = vectorGrowthFloorDocs
	}
	grown := make([]uint32, len(dst), newCap)
	copy(grown, dst)
	return append(grown, docNum)
}

func (v *faissVectorIndexSection) getVectorIndexOpaque(opaque map[int]resetable) *vectorIndexOpaque {
	if _, ok := opaque[SectionFaissVectorIndex]; !ok {
		opaque[SectionFaissVectorIndex] = v.InitOpaque(nil)
	}
	return opaque[SectionFaissVectorIndex].(*vectorIndexOpaque)
}

func (v *faissVectorIndexSection) InitOpaque(args map[string]interface{}) resetable {
	rv := &vectorIndexOpaque{
		fieldAddrs:       make(map[uint16]int),
		fieldVectorIndex: make(map[uint16]*vectorIndexContent),
	}
	for k, v := range args {
		rv.Set(k, v)
	}
	if rv.stats == nil {
		rv.stats = new(seg.Stats)
	}

	return rv
}

// vectorIndexContent contains the information required to create a vector index for a vector field.
type vectorIndexContent struct {
	// vectors stores flattened vectors in a row-major order
	vectors []float32
	// vecDocIDs corresponding to each vector
	vecDocIDs []uint32
	// dimension is the dimension of all vectors
	dimension int
	// metric is the distance metric to be used
	metric string
	// optimizedFor is the optimization type for the index
	optimizedFor string
	// useGPU indicates whether the index should be created on the GPU
	useGPU bool
}

// vectorIndexOpaque holds the internal state for vector index processing.
type vectorIndexOpaque struct {
	// external config values passed in, which controls the behavior of vector index creation and merging
	config map[string]interface{}
	// number of bytes written out for the vector index section, used for metrics and tracking
	bytesWritten uint64
	// stats holds the statistics for the vector index processing
	stats *seg.Stats
	// fieldAddrs maps fieldID to the address of its vector section
	fieldAddrs map[uint16]int
	// fieldVectorIndex maps fieldID to its vector index content
	fieldVectorIndex map[uint16]*vectorIndexContent
	// fieldsOptions contains field indexing options
	fieldsOptions map[string]index.FieldIndexingOptions
	// fieldsInv maps fieldID to field name.
	fieldsInv []string
	// tmp0 is a reusable buffer
	tmp0 []byte
	// numDocs tracks the total number of documents processed during introduction, helpful while
	// preallocating buffers for faster copy operations
	numDocs       int
	trainingPhase bool
}

func (vo *vectorIndexOpaque) incrementBytesWritten(val uint64) {
	atomic.AddUint64(&vo.bytesWritten, val)
}

func (vo *vectorIndexOpaque) BytesWritten() uint64 {
	return atomic.LoadUint64(&vo.bytesWritten)
}

func (vo *vectorIndexOpaque) BytesRead() uint64 {
	return 0
}

func (vo *vectorIndexOpaque) ResetBytesRead(uint64) {
}

// Reset clears all state in the vectorIndexOpaque for reuse.
func (vo *vectorIndexOpaque) Reset() error {
	clear(vo.fieldAddrs)
	clear(vo.fieldVectorIndex)
	vo.tmp0 = vo.tmp0[:0]
	vo.fieldsOptions = nil
	vo.config = nil
	vo.fieldsInv = nil
	vo.trainingPhase = false
	atomic.StoreUint64(&vo.bytesWritten, 0)
	return nil
}

func (v *vectorIndexOpaque) Set(key string, val interface{}) {
	switch key {
	case "fieldsInv":
		v.fieldsInv = val.([]string)
	case "fieldsOptions":
		v.fieldsOptions = val.(map[string]index.FieldIndexingOptions)
	case "config":
		v.config = val.(map[string]interface{})
		if v.config != nil {
			if tp, ok := v.config[index.TrainingKey].(*index.TrainingParams); ok && tp != nil {
				v.trainingPhase = true
			}
		}

	case "results":
		v.numDocs = len(val.([]index.Document))
	case "numDocs":
		// the streaming builder reports a count rather than the document slice,
		// and only at Done(). Too late to pre-size the vector slices, but it
		// keeps numDocs honest for anything else that reads it.
		if n, ok := val.(uint64); ok {
			v.numDocs = int(n)
		}
	case "stats":
		v.stats = val.(*seg.Stats)
	}
}

// ---------------------------------
// Faiss Index Factory
// ---------------------------------
type faissIndexConfig struct {
	indexType        faissIndexType
	dimension        int
	metricType       int
	numVecs          int
	optimizationType string
	nlist            int
	useGPU           bool
	fastMerge        bool
	stats            *seg.Stats
}

func newFaissIndexConfig(idxType faissIndexType, optimizationType string, dimension,
	metricType, numVecs, nlist int, useGPU, fastMerge bool, stats *seg.Stats) *faissIndexConfig {
	return &faissIndexConfig{
		indexType:        idxType,
		dimension:        dimension,
		metricType:       metricType,
		numVecs:          numVecs,
		nlist:            nlist,
		optimizationType: optimizationType,
		useGPU:           useGPU,
		fastMerge:        fastMerge,
		stats:            stats,
	}
}

// Factory function to create a faissIndex for the given index config.
func faissIndexFactory(cfg *faissIndexConfig) (faissIndex, error) {
	params := newFaissIndexParams(cfg.optimizationType, cfg.numVecs, faissIOFlags, cfg.fastMerge)
	params.stats = cfg.stats
	switch cfg.indexType {
	case faissFP32Index:
		description := determineFloat32IndexToUse(cfg.numVecs, cfg.nlist, cfg.optimizationType, cfg.fastMerge)
		idx, err := faiss.IndexFactory(cfg.dimension, description, cfg.metricType)
		if err != nil {
			return nil, err
		}
		if cfg.useGPU {
			return newFaissGPUFloat32Index(idx, params)
		}
		return newFaissFloat32Index(idx, params)
	case faissBIVFIndex:
		description := determineBinaryIndexToUse(cfg.numVecs, cfg.nlist)
		binaryIdx, err := faiss.BinaryIndexFactory(cfg.dimension, description)
		if err != nil {
			return nil, err
		}

		description = determineFloat32IndexToUse(cfg.numVecs, cfg.nlist, cfg.optimizationType, cfg.fastMerge)
		backingIdx, err := faiss.IndexFactory(cfg.dimension, description, cfg.metricType)
		if err != nil {
			return nil, err
		}
		return newFaissBinaryIndex(binaryIdx, backingIdx, params)
	default:
		return nil, errNotSupported
	}
}

// reconstructChunkBytes bounds the buffer the merge reconstructs into while
// adding vectors to the merged index.
const reconstructChunkBytes = 128 * 1024 * 1024 // 128 MB

// vectorsPerChunk turns the byte budget into a whole number of vectors, never
// fewer than one.
func vectorsPerChunk(dims int) int {
	if dims <= 0 {
		return 1
	}
	return reconstructChunkBytes / (dims * 4)
}

// trainingSetSize is how many vectors the trainer should look at. It is the
// only definition of that number: train() takes whatever it is handed, so every
// path that trains an index sizes its training set through here.
func trainingSetSize(nlist, nvecs int) int {
	if nlist <= 0 {
		return nvecs
	}
	return min(nlist*trainingPointsPerCentroid, nvecs)
}

// sampleCountsForTraining spreads `nTrainingVecs` training slots across the segments in
// proportion to how many vectors each one contributes to the merge.
func sampleCountsForTraining(vecIndexes []*vecIndexInfo, nTrainingVecs, nvecs int) []int {
	counts := make([]int, len(vecIndexes))
	if nTrainingVecs <= 0 || nvecs <= 0 {
		return counts
	}

	type remainder struct {
		idx  int
		frac float64
	}
	var rems []remainder

	assigned := 0
	for i, vi := range vecIndexes {
		if vi == nil || len(vi.vecIds) == 0 {
			continue
		}
		exact := float64(nTrainingVecs) * float64(len(vi.vecIds)) / float64(nvecs)
		n := min(int(exact), len(vi.vecIds))
		counts[i] = n
		assigned += n
		rems = append(rems, remainder{i, exact - float64(n)})
	}

	// hand out whatever the truncation left over, largest fraction first
	sort.Slice(rems, func(a, b int) bool { return rems[a].frac > rems[b].frac })
	for _, r := range rems {
		if assigned >= nTrainingVecs {
			break
		}
		if counts[r.idx] < len(vecIndexes[r.idx].vecIds) {
			counts[r.idx]++
			assigned++
		}
	}
	return counts
}

// sampleIDsForTraining draws each segment's allocated share at random.
func sampleIDsForTraining(vecIndexes []*vecIndexInfo, counts []int) [][]int64 {
	out := make([][]int64, len(vecIndexes))
	for i, vi := range vecIndexes {
		k := counts[i]
		if k <= 0 || vi == nil {
			continue
		}
		if k >= len(vi.vecIds) {
			out[i] = append([]int64(nil), vi.vecIds...)
		} else {
			pool := append([]int64(nil), vi.vecIds...)
			for j := 0; j < k; j++ {
				p := j + rand.IntN(len(pool)-j)
				pool[j], pool[p] = pool[p], pool[j]
			}
			out[i] = pool[:k:k]
		}
		ids := out[i]
		sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
	}
	return out
}

// sampleTrainingVectors draws n vectors at random from vecs, without
// replacement, for use as a training set.
func sampleTrainingVectors(vecs *vectorSet, n int) *vectorSet {
	if n <= 0 || n >= vecs.nvecs {
		return vecs
	}

	// partial Fisher-Yates: n swaps, and the caller's data is untouched
	perm := make([]int, vecs.nvecs)
	for i := range perm {
		perm[i] = i
	}
	for i := 0; i < n; i++ {
		j := i + rand.IntN(len(perm)-i)
		perm[i], perm[j] = perm[j], perm[i]
	}
	rows := perm[:n]
	// ascending rows walk the source buffer in order
	sort.Ints(rows)

	out := &vectorSet{
		dim:       vecs.dim,
		nvecs:     n,
		floatData: make([]float32, n*vecs.dim),
	}
	for i, row := range rows {
		copy(out.floatData[i*vecs.dim:], vecs.floatData[row*vecs.dim:(row+1)*vecs.dim])
	}

	// carry the binary rows across rather than recomputing them: BIVF training
	// needs them, and the caller has already binarized the full set.
	if vecs.binaryData != nil {
		stride := vecs.dim / 8
		out.binaryData = make([]uint8, n*stride)
		for i, row := range rows {
			copy(out.binaryData[i*stride:], vecs.binaryData[row*stride:(row+1)*stride])
		}
	}

	return out
}

// reconstructTrainingSample picks the training sample and materializes just
// those vectors.
func (v *vectorIndexOpaque) reconstructTrainingSample(config *faissIndexConfig,
	vecIndexes []*vecIndexInfo, nvecs int,
	closeCh chan struct{}) (*vectorSet, error) {
	trainSize := trainingSetSize(config.nlist, nvecs)
	counts := sampleCountsForTraining(vecIndexes, trainSize, nvecs)
	sample := sampleIDsForTraining(vecIndexes, counts)

	sampled := 0
	for _, ids := range sample {
		sampled += len(ids)
	}

	buf := make([]float32, sampled*config.dimension)
	offset := 0
	for i, ids := range sample {
		if len(ids) == 0 {
			continue
		}
		if isClosed(closeCh) {
			return nil, seg.ErrClosed
		}
		// reconstruct straight into this segment's slot in the sample buffer,
		// rather than into a scratch buffer that is then copied across.
		need := len(ids) * config.dimension
		_, err := vecIndexes[i].index.reconstructBatch(ids, buf[offset:offset+need])
		if err != nil {
			return nil, err
		}
		atomic.AddUint64(&v.stats.TotVecSectionVecsReconstructed, uint64(len(ids)))
		offset += need
	}

	vecs, err := newVectorSet(config.dimension, buf[:offset])
	if err != nil {
		return nil, err
	}
	if config.indexType == faissBIVFIndex {
		vecs.binarize()
	}
	return vecs, nil
}

// addInChunks adds every vector in the merge to the index, reconstructing a
// chunk at a time and reusing one buffer throughout. The index must already be
// trained.
func (v *vectorIndexOpaque) addInChunks(index faissIndex,
	config *faissIndexConfig, vecIndexes []*vecIndexInfo,
	closeCh chan struct{}) error {
	perChunk := vectorsPerChunk(config.dimension)
	recons := make([]float32, perChunk*config.dimension)

	for _, vi := range vecIndexes {
		if vi == nil || len(vi.vecIds) == 0 {
			continue
		}
		for start := 0; start < len(vi.vecIds); start += perChunk {
			if isClosed(closeCh) {
				return seg.ErrClosed
			}
			ids := vi.vecIds[start:min(start+perChunk, len(vi.vecIds))]

			chunk := recons[:len(ids)*config.dimension]
			if _, err := vi.index.reconstructBatch(ids, chunk); err != nil {
				return err
			}
			atomic.AddUint64(&v.stats.TotVecSectionVecsReconstructed, uint64(len(ids)))

			vecs, err := newVectorSet(config.dimension, chunk)
			if err != nil {
				return err
			}
			if config.indexType == faissBIVFIndex {
				vecs.binarize()
			}

			if err = index.add(vecs); err != nil {
				return err
			}
		}
	}
	return nil
}

// sampledReconstructMerge builds the merged index without ever holding the
// whole vector set: it trains on a proportional random sample and then adds
// every vector a chunk at a time.
func (v *vectorIndexOpaque) sampledReconstructMerge(config *faissIndexConfig,
	vecIndexes []*vecIndexInfo, nvecs int, w *FileWriter,
	closeCh chan struct{}) error {
	index, err := faissIndexFactory(config)
	if err != nil {
		return err
	}
	// ensure the faiss index is closed after use
	defer index.close()

	ivfIndex := index.castIVF()
	if ivfIndex == nil {
		// a flat index is never trained, so there is nothing to sample for,
		// but it still gains from adding in chunks.
		atomic.AddUint64(&v.stats.TotVecSectionFlatIndexesCreated, 1)
		if err = v.addInChunks(index, config, vecIndexes, closeCh); err != nil {
			return err
		}
		return v.emitFaissIndex(index, config, w)
	}

	atomic.AddUint64(&v.stats.TotVecSectionIVFIndexesCreated, 1)

	sample, err := v.reconstructTrainingSample(config, vecIndexes, nvecs, closeCh)
	if err != nil {
		return err
	}

	start := time.Now()
	if err = ivfIndex.train(sample); err != nil {
		return err
	}
	v.recordTrainingTime(start)

	if err = v.addInChunks(index, config, vecIndexes, closeCh); err != nil {
		return err
	}

	// the direct map and nprobe are set after training and adding, since on
	// GPU indexes CloneToCPU clears both. Direct map type 1 is the array-based
	// one, which is what sequential vector IDs from 0 to N-1 want.
	if err = ivfIndex.setDirectMap(1); err != nil {
		return err
	}
	ivfIndex.setNProbe(calculateNprobe(config.nlist, config.optimizationType))

	return v.emitFaissIndex(index, config, w)
}
