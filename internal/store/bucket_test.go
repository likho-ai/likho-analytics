package store

import (
	"testing"
	"time"
	_ "time/tzdata" // the zones, whatever the machine has installed
)

func TestHoursStartOnTheLocalHourInAHalfHourZone(t *testing.T) {
	kolkata, err := time.LoadLocation("Asia/Kolkata")
	if err != nil {
		t.Fatal(err)
	}
	// 10:45 in Kolkata is 05:15 UTC. Truncating absolute time gives 05:00 UTC = 10:30 local.
	since := time.Date(2026, 3, 14, 5, 15, 0, 0, time.UTC)
	got := bucketStart(since, kolkata, BucketHour)
	want := time.Date(2026, 3, 14, 10, 0, 0, 0, kolkata)
	if !got.Equal(want) {
		t.Fatalf("hour of %s starts at %s, want %s", since.In(kolkata), got, want)
	}
	if got.Location() != kolkata {
		t.Fatalf("bucket is in %s, want Asia/Kolkata", got.Location())
	}
}

func TestDaysStartAtLocalMidnight(t *testing.T) {
	kolkata, err := time.LoadLocation("Asia/Kolkata")
	if err != nil {
		t.Fatal(err)
	}
	// 20:00 UTC on the 14th is 01:30 on the 15th in Kolkata.
	since := time.Date(2026, 3, 14, 20, 0, 0, 0, time.UTC)
	got := bucketStart(since, kolkata, BucketDay)
	want := time.Date(2026, 3, 15, 0, 0, 0, 0, kolkata)
	if !got.Equal(want) {
		t.Fatalf("day of %s starts at %s, want %s", since.In(kolkata), got, want)
	}
}

func TestHoursInUTC(t *testing.T) {
	since := time.Date(2026, 3, 14, 5, 59, 59, 0, time.UTC)
	if got, want := bucketStart(since, time.UTC, BucketHour), time.Date(2026, 3, 14, 5, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Fatalf("got %s, want %s", got, want)
	}
}
