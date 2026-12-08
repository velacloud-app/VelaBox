package applog

import (
	"testing"
)

func BenchmarkAppLogRecordAndQuery(b *testing.B) {
	st, err := NewStore(b.TempDir(), Options{
		MaxTotalBytes: 2 << 20,
		SegmentBytes:  512 << 10,
		MemCapacity:   2000,
	})
	if err != nil {
		b.Fatalf("new applog store: %v", err)
	}
	defer st.Close()

	b.Run("RecordInfo", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			st.Record(LevelInfo, "media", "media scan tick completed scanned=42 changed=0 duration_ms=12", false)
		}
	})

	b.Run("QueryAndStats", func(b *testing.B) {
		// Seed 2000 entries to fill circular ring buffer.
		for i := 0; i < 2000; i++ {
			st.Record(LevelInfo, "media", "benchmark entry payload", false)
		}
		latest := st.Stats().LatestID
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res := st.Query(QueryOptions{AfterID: latest - 10, Limit: 200})
			if res.LatestID != latest {
				b.Fatalf("unexpected latest=%d want=%d", res.LatestID, latest)
			}
		}
	})
}
