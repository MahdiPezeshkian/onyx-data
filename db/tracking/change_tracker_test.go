package tracking

import (
	"testing"
	"time"

	"github.com/MahdiPezeshkian/onyx-data/entity"
)

// tracked is a minimal entity shape the tracker can key by its Id field.
type tracked struct {
	Id          int
	Name        string
	UpdatedAt   string
	IsDeleted   bool
	HardDeleted bool
}

// container is a non-entity change-graph root holding a slice of tracked entities.
type container struct {
	Items []tracked
}

func statusesOf(changes []Change) map[int]int {
	out := make(map[int]int, len(changes))
	for _, c := range changes {
		out[c.Status]++
	}
	return out
}

func TestTrackDetectsAddedUpdatedAndRemoved(t *testing.T) {
	tracker := NewChangeTracker()

	kept := &tracked{Id: 1, Name: "kept"}
	other := &tracked{Id: 2, Name: "other"}
	if err := tracker.Before(&container{Items: []tracked{*kept, *other}}, "Items"); err != nil {
		t.Fatalf("Before: %v", err)
	}

	kept.Name = "changed"
	added := &tracked{Id: 3, Name: "added"}

	// "other" (Id 2) is dropped from the graph here.
	changes, err := tracker.Track(&container{Items: []tracked{*kept, *added}})
	if err != nil {
		t.Fatalf("Track: %v", err)
	}

	got := statusesOf(changes)
	if got[ChangeStatus.Updated] != 1 {
		t.Fatalf("expected 1 updated change, got %d (changes: %+v)", got[ChangeStatus.Updated], changes)
	}
	if got[ChangeStatus.Added] != 1 {
		t.Fatalf("expected 1 added change, got %d (changes: %+v)", got[ChangeStatus.Added], changes)
	}
	if got[ChangeStatus.Removed] != 1 {
		t.Fatalf("expected 1 removed change, got %d (changes: %+v)", got[ChangeStatus.Removed], changes)
	}
}

func TestTrackUnloadedSliceGuardDoesNotReportRemoved(t *testing.T) {
	type child struct {
		Id       int
		ParentID int
		Label    string
	}
	type parent struct {
		Id       int
		Name     string
		Children []child
	}

	tracker := NewChangeTracker() // RequirePreloadForOrphanDetection defaults to true.

	// Load parent WITHOUT preloading Children (nil slice in Before).
	p := &parent{Id: 1, Name: "alpha", Children: nil}
	if err := tracker.Before(p); err != nil {
		t.Fatalf("Before: %v", err)
	}
	// Independently snapshot a child in the same tracker.
	if err := tracker.Before(&child{Id: 10, ParentID: 1, Label: "existing"}); err != nil {
		t.Fatalf("Before child: %v", err)
	}

	p.Name = "beta"
	changes, err := tracker.Track(p)
	if err != nil {
		t.Fatalf("Track: %v", err)
	}
	for _, c := range changes {
		if c.Status == ChangeStatus.Removed {
			t.Fatalf("unloaded slice must never report Removed children: %+v", c)
		}
	}
	if len(changes) != 1 || changes[0].Status != ChangeStatus.Updated {
		t.Fatalf("expected only parent Updated, got %+v", changes)
	}
}

func TestTrackHasOnePointerAndValueRelations(t *testing.T) {
	type profile struct {
		Id  int
		Bio string
	}
	type user struct {
		Id      int
		Name    string
		Profile *profile
		Backup  profile
	}

	tracker := NewChangeTracker()
	u := &user{
		Id:      1,
		Name:    "alice",
		Profile: &profile{Id: 10, Bio: "old"},
		Backup:  profile{Id: 20, Bio: "b1"},
	}
	if err := tracker.Before(u, "Profile", "Backup"); err != nil {
		t.Fatalf("Before: %v", err)
	}

	// Remove pointer has-one and modify struct-value has-one.
	u.Profile = nil
	u.Backup.Bio = "b2"

	changes, err := tracker.Track(u)
	if err != nil {
		t.Fatalf("Track: %v", err)
	}
	got := statusesOf(changes)
	if got[ChangeStatus.Removed] != 1 || got[ChangeStatus.Updated] != 1 {
		t.Fatalf("want 1 Removed and 1 Updated, got %+v", changes)
	}
	for _, ch := range changes {
		if ch.Status == ChangeStatus.Removed && ch.Relation != "Profile" {
			t.Fatalf("expected Removed relation=Profile, got %q", ch.Relation)
		}
	}
}

func TestTrackTopologicalOrderMultiLevel(t *testing.T) {
	type task struct {
		Id        int
		ProjectID int
		Title     string
	}
	type project struct {
		Id    int
		OrgID int
		Name  string
		Tasks []task
	}
	type org struct {
		Id       int
		Name     string
		Projects []project
	}

	t.Run("Added ordered parent to child", func(t *testing.T) {
		tracker := NewChangeTracker()
		o := &org{
			Id:   1,
			Name: "Acme",
			Projects: []project{
				{
					Id:    10,
					OrgID: 1,
					Name:  "P1",
					Tasks: []task{{Id: 100, ProjectID: 10, Title: "T1"}},
				},
			},
		}
		changes, err := tracker.Track(o)
		if err != nil {
			t.Fatal(err)
		}
		if len(changes) != 3 {
			t.Fatalf("want 3 Added changes, got %d: %+v", len(changes), changes)
		}
		if changes[0].Depth != 0 || changes[1].Depth != 1 || changes[2].Depth != 2 {
			t.Fatalf("Added changes must be ordered parent->child (0,1,2), got depths (%d,%d,%d)",
				changes[0].Depth, changes[1].Depth, changes[2].Depth)
		}
	})

	t.Run("Removed ordered child to parent", func(t *testing.T) {
		tracker := NewChangeTracker()
		o := &org{
			Id:   1,
			Name: "Acme",
			Projects: []project{
				{
					Id:    10,
					OrgID: 1,
					Name:  "P1",
					Tasks: []task{{Id: 100, ProjectID: 10, Title: "T1"}},
				},
			},
		}
		if err := tracker.Before(o, "Projects.Tasks"); err != nil {
			t.Fatal(err)
		}

		// Remove the project (which also orphans its task).
		o.Projects = nil
		changes, err := tracker.Track(o)
		if err != nil {
			t.Fatal(err)
		}
		if len(changes) != 2 {
			t.Fatalf("want 2 Removed changes, got %d: %+v", len(changes), changes)
		}
		if changes[0].Status != ChangeStatus.Removed || changes[1].Status != ChangeStatus.Removed {
			t.Fatalf("expected both Removed, got %+v", changes)
		}
		if changes[0].Depth <= changes[1].Depth {
			t.Fatalf("Removed changes must be ordered child->parent (depth descending), got (%d, %d)",
				changes[0].Depth, changes[1].Depth)
		}
	})
}

func TestTrackTimeEqualRecursiveBaseEntityAndJSONIgnoredFields(t *testing.T) {
	type secretRecord struct {
		entity.BaseEntity[int]
		ScheduledAt time.Time
		SecretHash  string `json:"-"`
	}

	nowWithMonotonic := time.Now()
	sameInstantOtherTZ := nowWithMonotonic.In(time.FixedZone("UTC+330", 3*3600+1800))

	rec := &secretRecord{
		BaseEntity:  entity.Initial(1),
		ScheduledAt: nowWithMonotonic,
		SecretHash:  "hash-v1",
	}

	tracker := NewChangeTracker()
	if err := tracker.Before(rec); err != nil {
		t.Fatal(err)
	}

	// Changing only BaseEntity.CreatedAt/UpdatedAt and switching time.Time timezone/monotonic
	// must NOT trigger a false UPDATE.
	rec.CreatedAt = rec.CreatedAt.Add(time.Hour)
	rec.UpdatedAt = rec.UpdatedAt.Add(time.Hour)
	rec.ScheduledAt = sameInstantOtherTZ

	changes, err := tracker.Track(rec)
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 0 {
		t.Fatalf("expected zero false updates for time.Equal / BaseEntity timestamps / json:\"-\" unchanged, got %+v", changes)
	}

	// Mutating a json:"-" field MUST be detected accurately.
	rec.SecretHash = "hash-v2"
	changes, err = tracker.Track(rec)
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 1 || changes[0].Status != ChangeStatus.Updated {
		t.Fatalf("expected change on json:\"-\" field to be detected, got %+v", changes)
	}
}

func TestTrackDeepCopiesAnyInterfaceFields(t *testing.T) {
	type flexEntity struct {
		Id      int
		Payload any
		Tags    any
	}

	m := map[string]any{"role": "viewer"}
	s := []string{"alpha", "beta"}
	ent := &flexEntity{Id: 1, Payload: m, Tags: s}

	tracker := NewChangeTracker()
	if err := tracker.Before(ent); err != nil {
		t.Fatal(err)
	}

	// Mutate map inside any in-place: snapshot must stay isolated so Update is detected.
	m["role"] = "admin"
	changes, err := tracker.Track(ent)
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 1 || changes[0].Status != ChangeStatus.Updated {
		t.Fatalf("in-place map mutation inside any must trigger Updated, got %+v", changes)
	}

	// Re-snapshot and mutate slice inside any in-place.
	if err := tracker.Before(ent); err != nil {
		t.Fatal(err)
	}
	s[0] = "changed"
	changes, err = tracker.Track(ent)
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 1 || changes[0].Status != ChangeStatus.Updated {
		t.Fatalf("in-place slice mutation inside any must trigger Updated, got %+v", changes)
	}
}

func TestTrackValuesEqualUnwrapsInterfaceTime(t *testing.T) {
	type anyTimeEntity struct {
		Id   int
		When any
		Meta map[string]any
	}

	t1 := time.Now()
	t2 := t1.In(time.FixedZone("UTC+2", 2*3600))

	ent := &anyTimeEntity{
		Id:   1,
		When: t1,
		Meta: map[string]any{"at": t1},
	}

	tracker := NewChangeTracker()
	if err := tracker.Before(ent); err != nil {
		t.Fatal(err)
	}

	ent.When = t2
	ent.Meta["at"] = t2
	changes, err := tracker.Track(ent)
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 0 {
		t.Fatalf("equal time.Time inside any/map must not trigger false Update, got %+v", changes)
	}
}

func TestTrackBeforePreservesPreviouslyLoadedRelation(t *testing.T) {
	type child struct {
		Id       int
		ParentID int
		Name     string
	}
	type parent struct {
		Id    int
		Name  string
		Items []child
	}

	tracker := NewChangeTracker()
	loaded := &parent{
		Id:    1,
		Name:  "p1",
		Items: []child{{Id: 10, ParentID: 1, Name: "a"}, {Id: 11, ParentID: 1, Name: "b"}},
	}
	if err := tracker.Before(loaded, "Items"); err != nil {
		t.Fatal(err)
	}

	// Subsequent Before on same parent without preloading Items must NOT wipe the loaded relation.
	unloadedReload := &parent{Id: 1, Name: "p1", Items: nil}
	if err := tracker.Before(unloadedReload); err != nil {
		t.Fatal(err)
	}

	// Dropping child 11 from the previously preloaded aggregate must still report Removed.
	loaded.Items = loaded.Items[:1]
	changes, err := tracker.Track(loaded)
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 1 || changes[0].Status != ChangeStatus.Removed {
		t.Fatalf("expected 1 Removed change preserved across non-preloaded Before, got %+v", changes)
	}
}

func TestTrackIgnoresTimestampOnlyChanges(t *testing.T) {
	tracker := NewChangeTracker()

	item := &tracked{Id: 1, Name: "same", UpdatedAt: "t0"}
	if err := tracker.Before(item); err != nil {
		t.Fatalf("Before: %v", err)
	}

	item.UpdatedAt = "t1"
	changes, err := tracker.Track(item)
	if err != nil {
		t.Fatalf("Track: %v", err)
	}
	if len(changes) != 0 {
		t.Fatalf("expected no changes for an UpdatedAt-only diff, got %+v", changes)
	}
}

func TestTrackWithoutSnapshotReportsAdded(t *testing.T) {
	tracker := NewChangeTracker()

	changes, err := tracker.Track(&tracked{Id: 7, Name: "fresh"})
	if err != nil {
		t.Fatalf("Track: %v", err)
	}
	if len(changes) != 1 || changes[0].Status != ChangeStatus.Added {
		t.Fatalf("expected a single Added change, got %+v", changes)
	}
}

func TestIsSoftDeletedAndHardDeleted(t *testing.T) {
	if !IsSoftDeleted(&tracked{IsDeleted: true}) {
		t.Fatal("IsSoftDeleted should be true")
	}
	if IsSoftDeleted(&tracked{}) {
		t.Fatal("IsSoftDeleted should be false")
	}
	if IsSoftDeleted(42) {
		t.Fatal("IsSoftDeleted should be false for non-structs")
	}

	if !IsHardDeleted(&tracked{HardDeleted: true}) {
		t.Fatal("IsHardDeleted should be true")
	}
	if IsHardDeleted(&tracked{}) {
		t.Fatal("IsHardDeleted should be false")
	}
	if IsHardDeleted(nil) {
		t.Fatal("IsHardDeleted should be false for nil")
	}
}
