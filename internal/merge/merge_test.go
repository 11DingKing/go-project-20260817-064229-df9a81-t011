package merge

import (
	"context"
	"testing"
	"time"

	"batchctl/internal/models"
)

func rec(id string, typ models.RecordType, line, eq string, ts time.Time, m map[string]float64) models.Record {
	return models.Record{ID: id, Type: typ, Line: line, EquipmentID: eq, Timestamp: ts, Metrics: m}
}

func TestMergeGroupsByLineEquipmentBucket(t *testing.T) {
	m := New(time.Hour)
	ts := time.Date(2026, 8, 17, 8, 20, 0, 0, time.UTC)
	records := []models.Record{
		rec("a", models.TypeMaintenance, "LINE-A", "EQ-1", ts, map[string]float64{"temperature": 20}),
		rec("b", models.TypeMaintenance, "LINE-A", "EQ-1", ts.Add(30*time.Minute), map[string]float64{"temperature": 40}),
		rec("c", models.TypeMaintenance, "LINE-A", "EQ-2", ts, map[string]float64{"temperature": 10}),
	}
	batches, err := m.Merge(context.Background(), records)
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if len(batches) != 2 {
		t.Fatalf("batches = %d, want 2", len(batches))
	}
}

func TestMergeAggregates(t *testing.T) {
	m := New(time.Hour)
	ts := time.Date(2026, 8, 17, 8, 0, 0, 0, time.UTC)
	records := []models.Record{
		rec("a", models.TypeMaintenance, "LINE-A", "EQ-1", ts, map[string]float64{"temperature": 20}),
		rec("b", models.TypeMaintenance, "LINE-A", "EQ-1", ts.Add(30*time.Minute), map[string]float64{"temperature": 40}),
	}
	batches, err := m.Merge(context.Background(), records)
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if len(batches) != 1 {
		t.Fatalf("batches = %d, want 1", len(batches))
	}
	b := batches[0]
	agg := b.Aggregates["temperature"]
	if agg.Count != 2 {
		t.Fatalf("count = %d, want 2", agg.Count)
	}
	if agg.Sum != 60 {
		t.Fatalf("sum = %v, want 60", agg.Sum)
	}
	if agg.Min != 20 || agg.Max != 40 {
		t.Fatalf("min/max = %v/%v, want 20/40", agg.Min, agg.Max)
	}
	if agg.Avg != 30 {
		t.Fatalf("avg = %v, want 30", agg.Avg)
	}
	if !b.BucketStart.Equal(ts.Truncate(time.Hour)) {
		t.Fatalf("bucket start = %v", b.BucketStart)
	}
	if len(b.Records) != 2 || b.Records[0].ID != "a" {
		t.Fatalf("records not sorted: %+v", b.Records)
	}
}

func TestMergeIdempotentKeys(t *testing.T) {
	m := New(time.Hour)
	ts := time.Date(2026, 8, 17, 8, 20, 0, 0, time.UTC)
	records := []models.Record{
		rec("a", models.TypeMaintenance, "LINE-A", "EQ-1", ts, map[string]float64{"temperature": 20}),
	}
	b1, _ := m.Merge(context.Background(), records)
	b2, _ := m.Merge(context.Background(), records)
	if b1[0].ID != b2[0].ID {
		t.Fatalf("batch IDs differ across runs: %s vs %s", b1[0].ID, b2[0].ID)
	}
	if b1[0].Key != b2[0].Key {
		t.Fatalf("batch keys differ across runs: %s vs %s", b1[0].Key, b2[0].Key)
	}
}

func TestMergeCancelledContext(t *testing.T) {
	m := New(time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := m.Merge(ctx, []models.Record{
		rec("a", models.TypeMaintenance, "LINE-A", "EQ-1", time.Now().UTC(), nil),
	})
	if err == nil {
		t.Fatal("expected error from cancelled context")
	}
}

func TestMergeEmpty(t *testing.T) {
	m := New(time.Hour)
	batches, err := m.Merge(context.Background(), nil)
	if err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if len(batches) != 0 {
		t.Fatalf("batches = %d, want 0", len(batches))
	}
}
