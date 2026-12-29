package db

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/MahdiPezeshkian/onyx-data/entity"
	"github.com/MahdiPezeshkian/onyx-data/testkit"
)

type sampleAggregate struct {
	entity.BaseEntity[string]
	Name string
}

type sampleEvent struct {
	ID   string
	Name string
	At   time.Time
}

func (e sampleEvent) EventName() string     { return e.Name }
func (e sampleEvent) OccurredAt() time.Time { return e.At }
func (e sampleEvent) EventID() string       { return e.ID }

type recordingDispatcher struct {
	events   []entity.Event
	err      error
	onCalled func()
}

func (r *recordingDispatcher) Dispatch(_ context.Context, events []entity.Event) error {
	if r.onCalled != nil {
		r.onCalled()
	}
	if r.err != nil {
		return r.err
	}
	r.events = append(r.events, events...)
	return nil
}

func TestCommitDispatchesAndClears(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)

	agg := sampleAggregate{BaseEntity: entity.Initial("w-1"), Name: "one"}
	agg.AddEvent(sampleEvent{ID: "e-1", Name: "widget.created", At: time.Now().UTC()})

	dispatchedAfterCommit := false
	bus := &recordingDispatcher{
		onCalled: func() {
			dispatchedAfterCommit = rec.Commits == 1
		},
	}
	uow := NewUnitOfWork[struct{}, struct{}](gdb, nil, nil)
	uow.UseDispatcher(bus)
	tx := uow.Begin()
	if err := tx.Commit(context.Background(), &agg); err != nil {
		t.Fatal(err)
	}
	if len(bus.events) != 1 || bus.events[0].EventName() != "widget.created" {
		t.Fatalf("dispatched %#v", bus.events)
	}
	if len(agg.Events) != 0 {
		t.Fatalf("events not cleared: %#v", agg.Events)
	}
	if !dispatchedAfterCommit {
		t.Fatal("expected dispatcher to run strictly after database commit")
	}
	if rec.Begins != 1 || rec.Commits != 1 || rec.Rollbacks != 0 {
		t.Fatalf("unexpected tx counts: begins=%d commits=%d rollbacks=%d", rec.Begins, rec.Commits, rec.Rollbacks)
	}
	if len(rec.Execs) == 0 || !strings.Contains(rec.Execs[0].Query, `INSERT INTO "sample_aggregates"`) {
		t.Fatalf("expected INSERT into sample_aggregates, got %+v", rec.Execs)
	}
}

func TestCommitKeepsEventsWhenDispatchFails(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)

	agg := sampleAggregate{BaseEntity: entity.Initial("w-2"), Name: "two"}
	agg.AddEvent(sampleEvent{ID: "e-2", Name: "widget.created", At: time.Now().UTC()})

	bus := &recordingDispatcher{err: errors.New("bus down")}
	uow := NewUnitOfWork[struct{}, struct{}](gdb, nil, nil)
	uow.UseDispatcher(bus)
	tx := uow.Begin()
	err := tx.Commit(context.Background(), &agg)
	if err == nil || err.Error() != "bus down" {
		t.Fatalf("err = %v", err)
	}
	if len(agg.Events) != 1 {
		t.Fatalf("events cleared on failure: %#v", agg.Events)
	}
	if rec.Commits != 1 || rec.Rollbacks != 0 {
		t.Fatalf("database transaction must remain committed on dispatch failure: commits=%d rollbacks=%d", rec.Commits, rec.Rollbacks)
	}
}

func TestCommitWithoutDispatcherLeavesEvents(t *testing.T) {
	gdb, rec := testkit.NewTxRecorderDB(t)

	agg := sampleAggregate{BaseEntity: entity.Initial("w-3"), Name: "three"}
	agg.AddEvent(sampleEvent{ID: "e-3", Name: "widget.created", At: time.Now().UTC()})

	uow := NewUnitOfWork[struct{}, struct{}](gdb, nil, nil)
	tx := uow.Begin()
	if err := tx.Commit(context.Background(), &agg); err != nil {
		t.Fatal(err)
	}
	if len(agg.Events) != 1 {
		t.Fatal("nil dispatcher should leave events in place")
	}
	if rec.Commits != 1 {
		t.Fatalf("expected 1 commit, got %d", rec.Commits)
	}
}
