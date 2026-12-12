package events

import (
	"testing"
	"time"
)

func TestRetriesWaitLongerEachTimeUpToACap(t *testing.T) {
	cases := []struct {
		delivered uint64
		want      time.Duration
	}{
		{0, 10 * time.Second},
		{1, 10 * time.Second},
		{2, 20 * time.Second},
		{3, 40 * time.Second},
		{6, 320 * time.Second},
		{7, 10 * time.Minute},
		{1000, 10 * time.Minute},
	}
	for _, c := range cases {
		if got := retryDelay(c.delivered); got != c.want {
			t.Errorf("after %d deliveries: wait %s, want %s", c.delivered, got, c.want)
		}
	}
	// An outage of an hour is ridden out in a handful of attempts, none of them lost.
	var waited time.Duration
	attempts := uint64(0)
	for waited < time.Hour {
		attempts++
		waited += retryDelay(attempts)
	}
	if attempts > 15 {
		t.Errorf("%d attempts to wait an hour, want a handful", attempts)
	}
}

func TestAnEventIsGivenUpOnlyAfterHalfADay(t *testing.T) {
	var span time.Duration
	for delivered := uint64(1); delivered < maxDeliver; delivered++ {
		span += retryDelay(delivered)
	}
	if span < 12*time.Hour {
		t.Fatalf("an event is given up %s after it first failed, want an outage of half a day ridden out", span)
	}
}

func TestAnEventIsNotDeliveredAgainWhileItWaitsOrIsHandled(t *testing.T) {
	if ackWait <= prefetch*handleTimeout {
		t.Fatalf("ack wait %s does not cover %d events of %s each", ackWait, prefetch, handleTimeout)
	}
}
