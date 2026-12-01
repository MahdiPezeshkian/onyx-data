package db

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/MahdiPezeshkian/onyx-data/entity"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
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
	events []entity.Event
	err    error
}

func (r *recordingDispatcher) Dispatch(_ context.Context, events []entity.Event) error {
	if r.err != nil {
		return r.err
	}
	r.events = append(r.events, events...)
	return nil
}

func TestCommitDispatchesAndClears(t *testing.T) {
	gdb := openTestDB(t)
	if err := gdb.AutoMigrate(&sampleAggregate{}); err != nil {
		t.Fatal(err)
	}

	agg := sampleAggregate{BaseEntity: entity.Initial("w-1"), Name: "one"}
	agg.AddEvent(sampleEvent{ID: "e-1", Name: "widget.created", At: time.Now().UTC()})

	bus := &recordingDispatcher{}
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

	var stored sampleAggregate
	if err := gdb.First(&stored, "id = ?", "w-1").Error; err != nil {
		t.Fatal(err)
	}
	if stored.Name != "one" {
		t.Fatalf("row = %+v", stored)
	}
}

func TestCommitKeepsEventsWhenDispatchFails(t *testing.T) {
	gdb := openTestDB(t)
	if err := gdb.AutoMigrate(&sampleAggregate{}); err != nil {
		t.Fatal(err)
	}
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
	var n int64
	if err := gdb.Model(&sampleAggregate{}).Where("id = ?", "w-2").Count(&n).Error; err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("row missing after dispatch failure, count=%d", n)
	}
}

func TestCommitWithoutDispatcherLeavesEvents(t *testing.T) {
	gdb := openTestDB(t)
	if err := gdb.AutoMigrate(&sampleAggregate{}); err != nil {
		t.Fatal(err)
	}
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
}

func openTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	name := strings.ReplaceAll(t.Name(), "/", "_")
	gdb, err := gorm.Open(sqlite.Open("file:"+name+"?mode=memory&cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := gdb.DB()
	if err != nil {
		t.Fatal(err)
	}
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	return gdb
}
