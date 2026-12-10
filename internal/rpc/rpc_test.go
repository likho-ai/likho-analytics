package rpc

import (
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"
	analyticsv1 "github.com/likho-ai/likho-contracts/packages/go/gen/likho/analytics/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func window(since, until time.Time) *analyticsv1.Window {
	return &analyticsv1.Window{Since: timestamppb.New(since), Until: timestamppb.New(until)}
}

func TestAWindowBeforeTheRetentionIsRefused(t *testing.T) {
	now := time.Now()
	server := &Server{retention: 400 * 24 * time.Hour}

	_, _, err := server.check("ws_1", window(now.AddDate(0, 0, -401), now))
	var connectErr *connect.Error
	if !errors.As(err, &connectErr) || connectErr.Code() != connect.CodeInvalidArgument {
		t.Fatalf("a window starting 401 days ago with 400 days kept: got %v, want InvalidArgument", err)
	}

	if _, _, err := server.check("ws_1", window(now.AddDate(0, 0, -399), now)); err != nil {
		t.Fatalf("a window starting 399 days ago with 400 days kept: got %v, want it accepted", err)
	}
}

func TestTheOtherWindowChecksStillApply(t *testing.T) {
	now := time.Now()
	oldest := now.AddDate(0, 0, -400)
	for name, w := range map[string]*analyticsv1.Window{
		"no window":          nil,
		"until before since": window(now, now.Add(-time.Hour)),
		"too long":           window(now.Add(-time.Hour), now.Add(900*24*time.Hour)),
	} {
		if _, _, err := check("ws_1", w, oldest); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: got %v, want InvalidArgument", name, err)
		}
	}
	if _, _, err := check("", window(now.Add(-time.Hour), now), oldest); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("no workspace: got %v, want InvalidArgument", err)
	}
}
