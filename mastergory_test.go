package mastergory

import (
	"bytes"
	"strings"
	"sync"
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

type sampleRecord struct {
	_msgpack struct{} `msgpack:",as_array"`
	ID       int64
	Name     string
	GroupID  int32
}

func buildTestDB(t *testing.T, tables map[string][]byte) []byte {
	t.Helper()
	var body bytes.Buffer
	header := make(map[string][2]int64, len(tables))
	for name, payload := range tables {
		offset := int64(body.Len())
		body.Write(payload)
		header[name] = [2]int64{offset, int64(len(payload))}
	}
	hdrBytes, err := msgpack.Marshal(header)
	if err != nil {
		t.Fatalf("marshal header: %v", err)
	}
	return append(hdrBytes, body.Bytes()...)
}

func TestOpenAndDecodeTypedTable(t *testing.T) {
	records := []sampleRecord{
		{ID: 1, Name: "Alpha Alpha Alpha Alpha", GroupID: 10},
		{ID: 2, Name: "Beta Beta Beta Beta", GroupID: 10},
		{ID: 3, Name: "Gamma Gamma Gamma Gamma", GroupID: 20},
	}
	raw, err := msgpack.Marshal(records)
	if err != nil {
		t.Fatalf("marshal records: %v", err)
	}
	compressedArray, err := CompressLz4BlockArray(raw)
	if err != nil {
		t.Fatalf("compress lz4 array: %v", err)
	}
	compressedBlock, err := CompressLz4Block(raw)
	if err != nil {
		t.Fatalf("compress lz4 block: %v", err)
	}

	blob := buildTestDB(t, map[string][]byte{
		"PlainTable":    raw,
		"Lz4ArrayTable": compressedArray,
		"Lz4BlockTable": compressedBlock,
	})

	db, err := Open(blob)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !db.HasTable("Lz4ArrayTable") || !db.HasTable("Lz4BlockTable") || !db.HasTable("PlainTable") {
		t.Fatalf("expected all 3 tables, got %v", db.TableNames())
	}

	for _, tableName := range []string{"PlainTable", "Lz4ArrayTable", "Lz4BlockTable"} {
		got, err := DecodeTable[sampleRecord](db, tableName)
		if err != nil {
			t.Fatalf("DecodeTable(%s): %v", tableName, err)
		}
		if len(got) != 3 || got[1].Name != "Beta Beta Beta Beta" {
			t.Fatalf("DecodeTable(%s) unexpected records: %+v", tableName, got)
		}

		rows, err := db.DecodeRows(tableName)
		if err != nil || len(rows) != 3 {
			t.Fatalf("DecodeRows(%s) = len %d, err %v", tableName, len(rows), err)
		}
	}

	got, _ := DecodeTable[sampleRecord](db, "Lz4ArrayTable")
	unique := NewUniqueTable(got, func(r sampleRecord) int64 { return r.ID })
	if unique.Len() != 3 || len(unique.All()) != 3 {
		t.Fatalf("unexpected UniqueTable size: %d", unique.Len())
	}
	r, ok := unique.Find(2)
	if !ok || r.GroupID != 10 {
		t.Fatalf("UniqueTable.Find(2) = %+v, %v", r, ok)
	}
	if _, ok := unique.Find(999); ok {
		t.Fatalf("expected missing key 999")
	}

	grouped := NewGroupTable(got, func(r sampleRecord) int32 { return r.GroupID })
	if len(grouped.Find(10)) != 2 || len(grouped.Find(20)) != 1 || len(grouped.Find(30)) != 0 {
		t.Fatalf("unexpected group counts: %d, %d, %d", len(grouped.Find(10)), len(grouped.Find(20)), len(grouped.Find(30)))
	}
}

func TestLz4BlockArrayMultiChunk(t *testing.T) {
	// Exceed DefaultLz4ChunkSize (64 KiB) to exercise multi-chunk Lz4BlockArray round-trip.
	raw := []byte(strings.Repeat("MasterMemory-Chunk-Test-Payload-", 4096))
	if len(raw) <= DefaultLz4ChunkSize {
		t.Fatalf("test payload too small: %d", len(raw))
	}
	compressed, err := CompressLz4BlockArray(raw)
	if err != nil {
		t.Fatalf("CompressLz4BlockArray: %v", err)
	}
	out, err := DecompressLz4Ext(compressed)
	if err != nil {
		t.Fatalf("DecompressLz4Ext: %v", err)
	}
	if !bytes.Equal(raw, out) {
		t.Fatalf("multi-chunk round-trip mismatch: got %d bytes, want %d", len(out), len(raw))
	}
}

func TestRangeTable(t *testing.T) {
	rows := []sampleRecord{
		{ID: 30, Name: "thirty"},
		{ID: 10, Name: "ten"},
		{ID: 50, Name: "fifty"},
		{ID: 20, Name: "twenty"},
		{ID: 20, Name: "twenty-dup"},
	}
	rt := NewRangeTable(rows, func(r sampleRecord) int64 { return r.ID })

	if rt.Len() != 5 {
		t.Fatalf("Len() = %d, want 5", rt.Len())
	}
	if minRec, ok := rt.Min(); !ok || minRec.ID != 10 {
		t.Fatalf("Min() = %+v, %v", minRec, ok)
	}
	if maxRec, ok := rt.Max(); !ok || maxRec.ID != 50 {
		t.Fatalf("Max() = %+v, %v", maxRec, ok)
	}
	if exact, ok := rt.Find(20); !ok || exact.Name != "twenty" {
		t.Fatalf("Find(20) = %+v, %v", exact, ok)
	}
	if _, ok := rt.Find(25); ok {
		t.Fatalf("expected Find(25) to miss")
	}

	// Closest lower (<= key)
	if rec, ok := rt.FindClosest(25, true); !ok || rec.ID != 20 {
		t.Fatalf("FindClosest(25, lower) = %+v, %v", rec, ok)
	}
	if _, ok := rt.FindClosest(5, true); ok {
		t.Fatalf("expected FindClosest(5, lower) to miss")
	}
	if rec, ok := rt.FindClosest(100, true); !ok || rec.ID != 50 {
		t.Fatalf("FindClosest(100, lower) = %+v, %v", rec, ok)
	}

	// Closest upper (>= key)
	if rec, ok := rt.FindClosest(25, false); !ok || rec.ID != 30 {
		t.Fatalf("FindClosest(25, upper) = %+v, %v", rec, ok)
	}
	if rec, ok := rt.FindClosest(5, false); !ok || rec.ID != 10 {
		t.Fatalf("FindClosest(5, upper) = %+v, %v", rec, ok)
	}
	if _, ok := rt.FindClosest(100, false); ok {
		t.Fatalf("expected FindClosest(100, upper) to miss")
	}

	// Inclusive range
	window := rt.FindRange(15, 35)
	if len(window) != 3 || window[0].ID != 20 || window[2].ID != 30 {
		t.Fatalf("FindRange(15, 35) = %+v", window)
	}
	if got := rt.FindRange(40, 20); got != nil {
		t.Fatalf("expected nil for inverted range, got %+v", got)
	}
	if got := rt.FindRange(60, 70); got != nil {
		t.Fatalf("expected nil for out-of-bounds range, got %+v", got)
	}

	// Empty table
	empty := NewRangeTable([]sampleRecord(nil), func(r sampleRecord) int64 { return r.ID })
	if _, ok := empty.Min(); ok {
		t.Fatal("empty.Min should be false")
	}
	if _, ok := empty.FindClosest(1, true); ok {
		t.Fatal("empty.FindClosest should be false")
	}
}

func TestOpenInvalidBounds(t *testing.T) {
	hdr, _ := msgpack.Marshal(map[string][2]int64{
		"Bad": {0, 999},
	})
	if _, err := Open(hdr); err == nil {
		t.Fatal("expected error for out-of-bounds table entry")
	}
}

func TestStoreConcurrentSwapAndLoad(t *testing.T) {
	var store Store[int]
	if store.Load() != nil {
		t.Fatal("expected initial nil snapshot")
	}
	v1, v2 := 1, 2
	store.Swap(&v1)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if id%2 == 0 {
					store.Swap(&v2)
				} else if snap := store.Load(); snap == nil {
					t.Error("unexpected nil snapshot")
				}
			}
		}(i)
	}
	wg.Wait()
}
