package zap

import (
	"fmt"
	"os"
	"reflect"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	index "github.com/blevesearch/bleve_index_api"
	segment "github.com/blevesearch/scorch_segment_api/v2"
)

func streamTestDocs(n int) []index.Document {
	docs := make([]index.Document, 0, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("k%03d", i)
		docs = append(docs, newStubDocument(id, []*stubField{
			newStubFieldSplitString("_id", nil, id, true, false, false),
			newStubFieldSplitString("name", nil, fmt.Sprintf("alpha beta doc%d", i), true, false, true),
			newStubFieldSplitString("desc", nil, "some thing", true, false, true),
		}, "_all"))
	}
	return docs
}

// The streaming segment must be observationally identical to the batch one.
func TestStreamingMatchesBatch(t *testing.T) {
	for _, n := range []int{1, 2, 17, 200} {
		t.Run(fmt.Sprintf("docs=%d", n), func(t *testing.T) {
			plugin := &ZapPlugin{}

			batchSeg, _, err := plugin.New(streamTestDocs(n))
			if err != nil {
				t.Fatalf("batch New: %v", err)
			}

			b, err := plugin.NewStreamingSegment(map[string]interface{}{})
			if err != nil {
				t.Fatalf("NewStreamingSegment: %v", err)
			}
			for _, d := range streamTestDocs(n) {
				if err := b.AddDocuments([]index.Document{d}); err != nil {
					t.Fatalf("AddDocument: %v", err)
				}
			}
			streamSeg, _, err := b.Done()
			if err != nil {
				t.Fatalf("Done: %v", err)
			}

			if batchSeg.Count() != streamSeg.Count() {
				t.Fatalf("count: batch %d stream %d", batchSeg.Count(), streamSeg.Count())
			}

			// every id resolves, and to the same doc number
			for i := 0; i < n; i++ {
				id := fmt.Sprintf("k%03d", i)
				bb, err := batchSeg.DocNumbers([]string{id})
				if err != nil {
					t.Fatal(err)
				}
				sb, err := streamSeg.DocNumbers([]string{id})
				if err != nil {
					t.Fatal(err)
				}
				if !bb.Equals(sb) {
					t.Fatalf("id %q: batch docnums %v stream %v", id, bb.ToArray(), sb.ToArray())
				}
				if bb.GetCardinality() != 1 {
					t.Fatalf("id %q resolved to %d docs", id, bb.GetCardinality())
				}
			}

			// an id that does not exist must miss in both
			for _, seg := range []segment.Segment{batchSeg, streamSeg} {
				miss, err := seg.DocNumbers([]string{"nope"})
				if err != nil {
					t.Fatal(err)
				}
				if !miss.IsEmpty() {
					t.Fatalf("absent id matched %v", miss.ToArray())
				}
			}

			// same field set
			bf, sf := batchSeg.Fields(), streamSeg.Fields()
			bm, sm := map[string]bool{}, map[string]bool{}
			for _, f := range bf {
				bm[f] = true
			}
			for _, f := range sf {
				sm[f] = true
			}
			if !reflect.DeepEqual(bm, sm) {
				t.Fatalf("fields: batch %v stream %v", bf, sf)
			}

			// stored fields round-trip identically
			for dn := uint64(0); dn < batchSeg.Count(); dn++ {
				collect := func(seg segment.Segment) map[string]string {
					out := map[string]string{}
					_ = seg.VisitStoredFields(dn, func(field string, typ byte, value []byte, pos []uint64) bool {
						out[field] = string(value)
						return true
					})
					return out
				}
				bv, sv := collect(batchSeg), collect(streamSeg)
				if !reflect.DeepEqual(bv, sv) {
					t.Fatalf("doc %d stored: batch %v stream %v", dn, bv, sv)
				}
			}

			// term dictionaries agree for the text field
			for _, field := range []string{"name", "desc", "_all"} {
				bd, err := batchSeg.Dictionary(field)
				if err != nil {
					t.Fatal(err)
				}
				sd, err := streamSeg.Dictionary(field)
				if err != nil {
					t.Fatal(err)
				}
				for _, term := range []string{"alpha", "beta", "doc0", "doc1", "some", "thing"} {
					bp, err := bd.PostingsList([]byte(term), nil, nil)
					if err != nil {
						t.Fatal(err)
					}
					sp, err := sd.PostingsList([]byte(term), nil, nil)
					if err != nil {
						t.Fatal(err)
					}
					if bp.Count() != sp.Count() {
						t.Fatalf("field %q term %q: batch %d stream %d",
							field, term, bp.Count(), sp.Count())
					}
				}
			}
		})
	}
}

// The builder must not retain documents -- that is the whole point.
func TestStreamingDoesNotRetainDocuments(t *testing.T) {
	plugin := &ZapPlugin{}
	b, err := plugin.NewStreamingSegment(map[string]interface{}{})
	if err != nil {
		t.Fatal(err)
	}
	docs := streamTestDocs(50)
	for _, d := range docs {
		if err := b.AddDocuments([]index.Document{d}); err != nil {
			t.Fatal(err)
		}
	}
	sb := b.(*streamBuilder)
	v := reflect.ValueOf(sb).Elem()
	for i := 0; i < v.NumField(); i++ {
		ft := v.Type().Field(i)
		if ft.Type.String() == "[]index.Document" || ft.Type.String() == "index.Document" {
			t.Fatalf("streamBuilder retains documents in field %q", ft.Name)
		}
	}
	if _, _, err := b.Done(); err != nil {
		t.Fatal(err)
	}
}

// The real corpus uses integer-string ids ("1".."5000000"), which sort
// lexicographically very differently from insertion order. DocNumbers prunes
// with `id <= maxKey`, so ordering bugs show up here and not with tidy keys.
func TestStreamingIntegerIDs(t *testing.T) {
	const n = 5000
	plugin := &ZapPlugin{}
	b, err := plugin.NewStreamingSegment(map[string]interface{}{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("%d", i+1)
		doc := newStubDocument(id, []*stubField{
			newStubFieldSplitString("_id", nil, id, true, false, false),
			newStubFieldSplitString("name", nil, "constant text", true, false, true),
		}, "_all")
		if err := b.AddDocuments([]index.Document{doc}); err != nil {
			t.Fatal(err)
		}
	}
	seg, _, err := b.Done()
	if err != nil {
		t.Fatal(err)
	}
	if seg.Count() != n {
		t.Fatalf("Count = %d want %d", seg.Count(), n)
	}

	seen := map[uint32]string{}
	bad := 0
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("%d", i+1)
		bm, err := seg.DocNumbers([]string{id})
		if err != nil {
			t.Fatal(err)
		}
		if bm.GetCardinality() != 1 {
			if bad < 5 {
				t.Errorf("id %q matched %d docs: %v", id, bm.GetCardinality(), bm.ToArray())
			}
			bad++
			continue
		}
		dn := bm.ToArray()[0]
		if prev, dup := seen[dn]; dup {
			if bad < 5 {
				t.Errorf("docNum %d claimed by both %q and %q", dn, prev, id)
			}
			bad++
		}
		seen[dn] = id
	}
	if bad > 0 {
		t.Fatalf("%d/%d ids resolved incorrectly", bad, n)
	}
	t.Logf("all %d integer-string ids resolved uniquely", n)
}

// prepareSegment calls DocNumbers with a whole batch of ids at once, nearly
// all of which are absent from any given segment. zapx reuses one PostingsList
// across the loop, so a miss must reset it; this is the shape the real build
// exercises and the single-id test does not.
func TestStreamingDocNumbersBatchedLookup(t *testing.T) {
	const inSeg = 199
	plugin := &ZapPlugin{}

	// segment holds ids 1..199; query with ids 1000..1198 (all absent)
	b, err := plugin.NewStreamingSegment(map[string]interface{}{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= inSeg; i++ {
		id := fmt.Sprintf("%d", i)
		if err := b.AddDocuments([]index.Document{newStubDocument(id, []*stubField{
			newStubFieldSplitString("_id", nil, id, true, false, false),
			newStubFieldSplitString("name", nil, "constant text", true, false, true),
		}, "_all")}); err != nil {
			t.Fatal(err)
		}
	}
	seg, _, err := b.Done()
	if err != nil {
		t.Fatal(err)
	}

	absent := make([]string, 0, inSeg)
	for i := 1000; i < 1000+inSeg; i++ {
		absent = append(absent, fmt.Sprintf("%d", i))
	}
	bm, err := seg.DocNumbers(absent)
	if err != nil {
		t.Fatal(err)
	}
	if !bm.IsEmpty() {
		t.Fatalf("batched lookup of %d ABSENT ids matched %d docs: %v",
			len(absent), bm.GetCardinality(), bm.ToArray())
	}
	t.Logf("batched absent lookup clean")
}

// The real build merges tens of thousands of these segments. Merge reads the
// persisted layout, so any divergence in how the streaming path writes fields
// or dictionaries shows up here rather than in single-segment lookups.
func TestStreamingSegmentsMerge(t *testing.T) {
	plugin := &ZapPlugin{}
	const perSeg = 199
	const numSegs = 5

	var bases []*SegmentBase
	var allIDs []string
	for s := 0; s < numSegs; s++ {
		b, err := plugin.NewStreamingSegment(map[string]interface{}{})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < perSeg; i++ {
			id := fmt.Sprintf("%d", s*perSeg+i+1)
			allIDs = append(allIDs, id)
			if err := b.AddDocuments([]index.Document{newStubDocument(id, []*stubField{
				newStubFieldSplitString("_id", nil, id, true, false, false),
				newStubFieldSplitString("name", nil, "constant text", true, false, true),
			}, "_all")}); err != nil {
				t.Fatal(err)
			}
		}
		seg, _, err := b.Done()
		if err != nil {
			t.Fatal(err)
		}
		bases = append(bases, seg.(*SegmentBase))
	}

	dir, _ := os.MkdirTemp("", "streammerge")
	defer os.RemoveAll(dir)
	path := dir + "/merged.zap"

	drops := make([]*roaring.Bitmap, numSegs)
	_, _, err := mergeSegmentBases(bases, drops, path, DefaultChunkMode, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("mergeSegmentBases: %v", err)
	}

	merged, err := plugin.Open(path)
	if err != nil {
		t.Fatalf("open merged: %v", err)
	}
	defer merged.Close()

	want := uint64(perSeg * numSegs)
	if merged.Count() != want {
		t.Fatalf("merged Count = %d, want %d", merged.Count(), want)
	}

	missing := 0
	for _, id := range allIDs {
		bm, err := merged.DocNumbers([]string{id})
		if err != nil {
			t.Fatal(err)
		}
		if bm.GetCardinality() != 1 {
			if missing < 5 {
				t.Errorf("after merge, id %q matched %d docs", id, bm.GetCardinality())
			}
			missing++
		}
	}
	if missing > 0 {
		t.Fatalf("%d/%d ids lost or duplicated across merge", missing, len(allIDs))
	}
	t.Logf("merged %d streaming segments, all %d ids intact", numSegs, len(allIDs))
}
