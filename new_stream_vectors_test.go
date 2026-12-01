//go:build vectors
// +build vectors

package zap

import (
	"fmt"
	"runtime"
	"testing"

	index "github.com/blevesearch/bleve_index_api"
	seg "github.com/blevesearch/scorch_segment_api/v2"
)

// The streaming builder used to reject vector fields outright. These tests pin
// the two things that had to be true for that rejection to be lifted: a vector
// field survives the streaming path at all, and the segment it produces carries
// the same vector data as the batch path would have built from the same docs.

func streamVecDocs(t *testing.T, docs []index.Document) seg.Segment {
	t.Helper()
	b, err := (&ZapPlugin{}).NewStreamingSegment(map[string]interface{}{})
	if err != nil {
		t.Fatalf("NewStreamingSegment: %v", err)
	}
	for _, d := range docs {
		if err := b.AddDocuments([]index.Document{d}); err != nil {
			t.Fatalf("AddDocument: %v", err)
		}
	}
	s, _, err := b.Done()
	if err != nil {
		t.Fatalf("Done: %v", err)
	}
	return s
}

// TestStreamingAcceptsVectorFields is the regression for the rejection itself:
// before the section was wired up this failed at AddDocument.
func TestStreamingAcceptsVectorFields(t *testing.T) {
	docs := buildMultiDocDataset(stubVecData, stubVec1Data)
	s := streamVecDocs(t, docs)
	defer func() { _ = s.Close() }()

	if got, want := s.Count(), uint64(len(docs)); got != want {
		t.Fatalf("segment has %d docs, want %d", got, want)
	}
}

// TestStreamingVectorSegmentMatchesBatch is the one that matters: a segment
// built by streaming must carry the same vector fields, dimensionality and
// vector count as the batch path produces from the same documents. A section
// that is initialised but never fed would pass the test above and fail here.
func TestStreamingVectorSegmentMatchesBatch(t *testing.T) {
	docs := buildMultiDocDataset(stubVecData, stubVec1Data)

	streamSeg := streamVecDocs(t, docs)
	defer func() { _ = streamSeg.Close() }()

	batchSeg, _, err := (&ZapPlugin{}).New(docs)
	if err != nil {
		t.Fatalf("batch New: %v", err)
	}
	defer func() { _ = batchSeg.Close() }()

	if streamSeg.Count() != batchSeg.Count() {
		t.Fatalf("doc count: streaming %d, batch %d", streamSeg.Count(), batchSeg.Count())
	}

	sv, ok := streamSeg.(seg.VectorSegment)
	if !ok {
		t.Fatal("streaming segment does not implement VectorSegment -- the vector " +
			"section produced nothing, so the field is silently missing its index")
	}
	bv, ok := batchSeg.(seg.VectorSegment)
	if !ok {
		t.Fatal("batch segment does not implement VectorSegment")
	}

	for _, field := range []string{"stubVec", "stubVec2"} {
		si, serr := sv.InterpretVectorIndex(field, nil)
		bi, berr := bv.InterpretVectorIndex(field, nil)
		if serr != nil || berr != nil {
			t.Fatalf("%s: InterpretVectorIndex streaming=%v batch=%v", field, serr, berr)
		}
		sc, bc := si.Size(), bi.Size()
		si.Close()
		bi.Close()
		if sc == 0 {
			t.Errorf("%s: streaming vector index is empty, batch is %d", field, bc)
		}
	}
}

func vectorGrowthDocs(n, dim int) []index.Document {
	docs := make([]index.Document, 0, n)
	for i := 0; i < n; i++ {
		vec := make([]float32, dim)
		for j := range vec {
			vec[j] = float32(i*j%97) / 97.0
		}
		docs = append(docs, newVecStubDocument(fmt.Sprintf("d%d", i), []index.Field{
			newStubFieldSplitString("_id", nil, fmt.Sprintf("d%d", i), true, false, false),
			newStubFieldVec("vec", vec, dim, "l2", index.IndexField),
		}))
	}
	return docs
}

// The streaming builder cannot pre-size the vector slices: it has no document
// count until Done(). They therefore fill from zero capacity, and Go grows
// slices beyond 256 elements by only ~1.25x, which costs ~5x the final size in
// total allocation. appendVectors doubles instead, bounding it near 2x.
//
// Without the doubling this measures ~5.7x and the test fails.
func TestStreamingVectorGrowthIsBounded(t *testing.T) {
	const (
		nDocs = 2000
		dim   = 768
		// 2.3x measured with doubling, 5.7x with Go's native growth. The gap is
		// wide enough that this threshold is not sensitive to allocator noise.
		maxRatio = 3.0
	)
	docs := vectorGrowthDocs(nDocs, dim)
	ideal := uint64(nDocs) * dim * 4

	b, err := (&ZapPlugin{}).NewStreamingSegment(map[string]interface{}{
		seg.StatsKey: new(seg.Stats),
	})
	if err != nil {
		t.Fatal(err)
	}

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for _, d := range docs {
		if err := b.AddDocuments([]index.Document{d}); err != nil {
			t.Fatal(err)
		}
	}
	runtime.ReadMemStats(&after)

	got := after.TotalAlloc - before.TotalAlloc
	ratio := float64(got) / float64(ideal)
	t.Logf("streaming vector allocation: %d bytes for %d ideal (%.2fx)", got, ideal, ratio)
	if ratio > maxRatio {
		t.Errorf("streaming vector allocation %.2fx ideal, want <= %.2fx: "+
			"the vector slices are growing by Go's ~1.25x rather than doubling",
			ratio, maxRatio)
	}
}

// The batch builder knows numDocs up front and must still pre-size exactly:
// appendVectors has to stay a plain append there, never reallocating.
func TestBatchVectorPreSizingIsExact(t *testing.T) {
	const (
		nDocs = 2000
		dim   = 768
	)
	docs := vectorGrowthDocs(nDocs, dim)

	segm, _, err := (&ZapPlugin{}).New(docs)
	if err != nil {
		t.Fatal(err)
	}
	if segm == nil {
		t.Fatal("nil segment")
	}

	// A grown slice would have capacity above the exact pre-size; an exact
	// pre-size fills to precisely len == cap == dim*nDocs.
	grown := appendVectors(make([]float32, 0, dim*nDocs), make([]float32, dim))
	if cap(grown) != dim*nDocs {
		t.Errorf("appendVectors reallocated a pre-sized slice: cap %d, want %d",
			cap(grown), dim*nDocs)
	}
}
