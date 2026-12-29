// Package tracking records snapshots of entity graphs and reports how they changed
// between loading and saving.
package tracking

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"
)

var timeType = reflect.TypeOf(time.Time{})

// ChangeStatus enumerates the change kinds reported by Track.
var ChangeStatus = struct {
	Added   int
	Removed int
	Updated int
}{
	Added:   1,
	Removed: 2,
	Updated: 3,
}

// Change pairs a detected change kind with the entity it applies to, together
// with relation and topological ordering metadata.
type Change struct {
	Status        int
	Data          any
	Key           string
	Parent        any    // owning parent entity when discovered via a relation
	Relation      string // struct field name of the relation on Parent
	Depth         int    // 0 = root, 1 = direct child, 2 = grandchild, ...
	Order         int    // deterministic traversal index
	HasNonZeroID  bool   // true when the entity carries a non-zero Id field
	ExplicitlyNew bool   // true when registered via TrackNew
}

// TrackerOptions configures ChangeTracker behavior.
type TrackerOptions struct {
	// RequirePreloadForOrphanDetection prevents reporting Removed children for a
	// relation that was neither listed in loadedPreloads nor populated during Before.
	// Defaults to true.
	RequirePreloadForOrphanDetection bool
	// TopologicalCommitOrder orders Added parent->child, Updated stably, and
	// Removed child->parent. Defaults to true.
	TopologicalCommitOrder bool
}

// DefaultTrackerOptions returns safe defaults for ChangeTracker.
func DefaultTrackerOptions() TrackerOptions {
	return TrackerOptions{
		RequirePreloadForOrphanDetection: true,
		TopologicalCommitOrder:           true,
	}
}

type relationSnapshot struct {
	loaded    bool
	childKeys []string
}

type entitySnapshot struct {
	key          string
	data         any // deep-copied snapshot (no json.Marshal loss)
	depth        int
	order        int
	parentKey    string
	relationName string
}

// ChangeTracker snapshots an object graph and later reports how it changed.
// Call Before on entities as they are loaded (passing any preloaded relation
// paths), optionally call TrackNew on newly created entities with pre-assigned
// IDs, then call Track on the same roots after they are modified.
type ChangeTracker struct {
	mu        sync.RWMutex
	opts      TrackerOptions
	snapshots map[string]*entitySnapshot
	relations map[string]map[string]*relationSnapshot // parentKey -> relationField -> snapshot
	newKeys   map[string]bool                         // keys explicitly registered via TrackNew
}

// NewChangeTracker returns an empty tracker with default safe options.
func NewChangeTracker() *ChangeTracker {
	return NewChangeTrackerWithOptions(DefaultTrackerOptions())
}

// NewChangeTrackerWithOptions returns an empty tracker with explicit options.
func NewChangeTrackerWithOptions(opts TrackerOptions) *ChangeTracker {
	return &ChangeTracker{
		opts:      opts,
		snapshots: make(map[string]*entitySnapshot),
		relations: make(map[string]map[string]*relationSnapshot),
		newKeys:   make(map[string]bool),
	}
}

// TrackNew explicitly registers newly constructed entity graphs (including
// entities with pre-assigned non-zero IDs such as UUIDs) as intentional inserts
// so SafetyConfig.RejectUntrackedUpdates allows them on Commit.
func (c *ChangeTracker) TrackNew(roots ...any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, root := range roots {
		if root == nil {
			continue
		}
		walked := walkGraph(root, nil)
		for _, node := range walked.nodes {
			if node.isEntity {
				c.newKeys[node.key] = true
			}
		}
	}
}

// IsExplicitlyNew reports whether key was registered via TrackNew.
func (c *ChangeTracker) IsExplicitlyNew(key string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.newKeys[key]
}

// Before records a deep snapshot of all entities reachable from oldObject (root,
// has-many slices, and has-one struct/pointer relations) along with which
// relations were loaded via loadedPreloads or were non-empty in oldObject.
func (c *ChangeTracker) Before(oldObject any, loadedPreloads ...string) error {
	if oldObject == nil {
		return fmt.Errorf("nil object")
	}
	v := reflect.ValueOf(oldObject)
	if !v.IsValid() || (v.Kind() == reflect.Ptr && v.IsNil()) {
		return fmt.Errorf("nil object")
	}

	preloadSet := buildPreloadSet(loadedPreloads)
	walked := walkGraph(oldObject, preloadSet)

	c.mu.Lock()
	defer c.mu.Unlock()

	for _, node := range walked.nodes {
		if node.isEntity {
			c.snapshots[node.key] = &entitySnapshot{
				key:          node.key,
				data:         deepCopyEntity(node.obj),
				depth:        node.depth,
				order:        node.order,
				parentKey:    node.parentKey,
				relationName: node.relation,
			}
		}
		if len(node.relations) > 0 {
			relMap, ok := c.relations[node.key]
			if !ok {
				relMap = make(map[string]*relationSnapshot, len(node.relations))
				c.relations[node.key] = relMap
			}
			for relName, info := range node.relations {
				loaded := info.preloaded || len(info.childKeys) > 0
				if existing, exists := relMap[relName]; exists && existing.loaded && !loaded {
					// Preserve a previously loaded relation snapshot when a later
					// Before call did not preload that relation.
					continue
				}
				relMap[relName] = &relationSnapshot{
					loaded:    loaded,
					childKeys: append([]string(nil), info.childKeys...),
				}
			}
		}
	}
	return nil
}

// Track compares the current object graph reachable from newObject against the
// snapshots stored by Before and returns detected Added, Updated, and Removed
// changes. When TopologicalCommitOrder is enabled, Added changes are ordered
// parent->child, Updated changes stably, and Removed changes child->parent.
func (c *ChangeTracker) Track(newObject any) ([]Change, error) {
	if newObject == nil {
		return nil, fmt.Errorf("nil object")
	}
	v := reflect.ValueOf(newObject)
	if !v.IsValid() || (v.Kind() == reflect.Ptr && v.IsNil()) {
		return nil, fmt.Errorf("nil object")
	}

	walked := walkGraph(newObject, nil)

	c.mu.RLock()
	defer c.mu.RUnlock()

	var added []Change
	var updated []Change
	var removed []Change

	presentKeys := make(map[string]bool, len(walked.nodes))
	for _, node := range walked.nodes {
		if node.isEntity {
			presentKeys[node.key] = true
		}
	}

	// 1. Detect Added and Updated entities in deterministic traversal order.
	for _, node := range walked.nodes {
		if !node.isEntity {
			continue
		}
		snap, existed := c.snapshots[node.key]
		if !existed {
			added = append(added, Change{
				Status:        ChangeStatus.Added,
				Data:          node.obj,
				Key:           node.key,
				Parent:        node.parentObj,
				Relation:      node.relation,
				Depth:         node.depth,
				Order:         node.order,
				HasNonZeroID:  node.hasNonZeroID,
				ExplicitlyNew: c.newKeys[node.key],
			})
			continue
		}
		if hasAnyDiff(snap.data, node.obj) {
			updated = append(updated, Change{
				Status:       ChangeStatus.Updated,
				Data:         node.obj,
				Key:          node.key,
				Parent:       node.parentObj,
				Relation:     node.relation,
				Depth:        node.depth,
				Order:        node.order,
				HasNonZeroID: node.hasNonZeroID,
			})
		}
	}

	// 2. Detect Removed (orphaned) children on tracked parent relations.
	removedSeen := make(map[string]bool)
	var collectRemoved func(parentKey string, parentObj any, relName string, beforeRel *relationSnapshot, afterKeys map[string]bool)
	var collectDescendants func(removedKey string, removedObj any, baseDepth int)

	collectDescendants = func(removedKey string, removedObj any, baseDepth int) {
		relMap, ok := c.relations[removedKey]
		if !ok {
			return
		}
		relNames := sortedRelationNames(relMap)
		for _, rName := range relNames {
			relSnap := relMap[rName]
			if c.opts.RequirePreloadForOrphanDetection && !relSnap.loaded {
				continue
			}
			for _, childKey := range relSnap.childKeys {
				if presentKeys[childKey] || removedSeen[childKey] {
					continue
				}
				childSnap, ok := c.snapshots[childKey]
				if !ok {
					continue
				}
				removedSeen[childKey] = true
				childDepth := childSnap.depth
				if childDepth <= baseDepth {
					childDepth = baseDepth + 1
				}
				// Recurse first or let topological sort handle depth descending.
				collectDescendants(childKey, childSnap.data, childDepth)
				removed = append(removed, Change{
					Status:       ChangeStatus.Removed,
					Data:         deepCopyEntity(childSnap.data),
					Key:          childKey,
					Parent:       removedObj,
					Relation:     rName,
					Depth:        childDepth,
					Order:        childSnap.order,
					HasNonZeroID: true,
				})
			}
		}
	}

	collectRemoved = func(parentKey string, parentObj any, relName string, beforeRel *relationSnapshot, afterKeys map[string]bool) {
		if c.opts.RequirePreloadForOrphanDetection && !beforeRel.loaded {
			return
		}
		for _, childKey := range beforeRel.childKeys {
			if afterKeys[childKey] || presentKeys[childKey] || removedSeen[childKey] {
				continue
			}
			childSnap, ok := c.snapshots[childKey]
			if !ok {
				continue
			}
			removedSeen[childKey] = true
			collectDescendants(childKey, childSnap.data, childSnap.depth)
			removed = append(removed, Change{
				Status:       ChangeStatus.Removed,
				Data:         deepCopyEntity(childSnap.data),
				Key:          childKey,
				Parent:       parentObj,
				Relation:     relName,
				Depth:        childSnap.depth,
				Order:        childSnap.order,
				HasNonZeroID: true,
			})
		}
	}

	for _, node := range walked.nodes {
		beforeRels, ok := c.relations[node.key]
		if !ok {
			continue
		}
		relNames := sortedRelationNames(beforeRels)
		for _, relName := range relNames {
			beforeRel := beforeRels[relName]
			afterKeys := make(map[string]bool)
			if afterRel, exists := node.relations[relName]; exists {
				for _, ck := range afterRel.childKeys {
					afterKeys[ck] = true
				}
			}
			collectRemoved(node.key, node.obj, relName, beforeRel, afterKeys)
		}
	}

	// 3. Deterministic ordering (topological when enabled).
	if c.opts.TopologicalCommitOrder {
		sort.SliceStable(added, func(i, j int) bool {
			if added[i].Depth != added[j].Depth {
				return added[i].Depth < added[j].Depth // parent -> child
			}
			return added[i].Order < added[j].Order
		})
		sort.SliceStable(updated, func(i, j int) bool {
			if updated[i].Depth != updated[j].Depth {
				return updated[i].Depth < updated[j].Depth
			}
			return updated[i].Order < updated[j].Order
		})
		sort.SliceStable(removed, func(i, j int) bool {
			if removed[i].Depth != removed[j].Depth {
				return removed[i].Depth > removed[j].Depth // child -> parent
			}
			return removed[i].Order > removed[j].Order
		})
	}

	changes := make([]Change, 0, len(added)+len(updated)+len(removed))
	changes = append(changes, added...)
	changes = append(changes, updated...)
	changes = append(changes, removed...)
	return changes, nil
}

// -------------------- Graph Walker --------------------

type walkedRel struct {
	preloaded bool
	childKeys []string
}

type walkedNode struct {
	key          string
	obj          any
	isEntity     bool
	hasNonZeroID bool
	parentKey    string
	parentObj    any
	relation     string
	depth        int
	order        int
	relations    map[string]*walkedRel
}

type walkedGraph struct {
	nodes []*walkedNode
}

type visitKey struct {
	typ reflect.Type
	ptr uintptr
}

func walkGraph(root any, preloadSet map[string]bool) *walkedGraph {
	g := &walkedGraph{}
	visitedPtrs := make(map[visitKey]bool)
	seenKeys := make(map[string]bool)
	orderCounter := 0

	var rec func(obj any, rv reflect.Value, path string, preloadPrefix string, parentKey string, parentObj any, relation string, depth int) string
	rec = func(obj any, rv reflect.Value, path string, preloadPrefix string, parentKey string, parentObj any, relation string, depth int) string {
		if !rv.IsValid() {
			return ""
		}

		// Cycle guard for pointer graphs.
		if rv.Kind() == reflect.Ptr {
			if rv.IsNil() {
				return ""
			}
			vk := visitKey{typ: rv.Type(), ptr: rv.Pointer()}
			if visitedPtrs[vk] {
				if k, _, ok := makeKey(rv.Elem(), path); ok {
					return k
				}
				return ""
			}
			visitedPtrs[vk] = true
			rv = rv.Elem()
		}
		if rv.Kind() != reflect.Struct {
			return ""
		}

		// Ensure we hand pointers to struct elements whenever addressable so GORM
		// Create/Save/Delete can mutate PKs or call pointer-receiver methods.
		entityObj := obj
		if reflect.TypeOf(entityObj).Kind() != reflect.Ptr && rv.CanAddr() {
			entityObj = rv.Addr().Interface()
		}

		key, hasNonZeroID, isEntity := makeKey(rv, path)
		nodeKey := key
		if !isEntity {
			// Support non-entity root containers (e.g. struct{ Items []Entity }).
			if depth > 0 {
				return ""
			}
			nodeKey = fmt.Sprintf("__root__:%s", rv.Type().String())
		}

		if isEntity && seenKeys[nodeKey] {
			return nodeKey
		}
		if isEntity {
			seenKeys[nodeKey] = true
		}

		node := &walkedNode{
			key:          nodeKey,
			obj:          entityObj,
			isEntity:     isEntity,
			hasNonZeroID: hasNonZeroID,
			parentKey:    parentKey,
			parentObj:    parentObj,
			relation:     relation,
			depth:        depth,
			order:        orderCounter,
			relations:    make(map[string]*walkedRel),
		}
		orderCounter++
		g.nodes = append(g.nodes, node)

		t := rv.Type()
		childDepth := depth + 1
		if !isEntity {
			childDepth = depth
		}

		for i := 0; i < rv.NumField(); i++ {
			sf := t.Field(i)
			if !sf.IsExported() || sf.Anonymous {
				continue
			}
			if isGormIgnored(sf) {
				continue
			}
			fv := rv.Field(i)
			ft := sf.Type

			relPreloadPath := sf.Name
			if preloadPrefix != "" {
				relPreloadPath = preloadPrefix + "." + sf.Name
			}

			// Case 1: has-many slice or array of entities ([]Child or []*Child).
			if ft.Kind() == reflect.Slice || ft.Kind() == reflect.Array {
				if !isEntityType(ft.Elem()) {
					continue
				}
				rel := &walkedRel{
					preloaded: isPreloadedPath(relPreloadPath, preloadSet),
				}
				for j := 0; j < fv.Len(); j++ {
					itemV := fv.Index(j)
					var itemObj any
					if itemV.Kind() != reflect.Ptr && itemV.CanAddr() {
						itemObj = itemV.Addr().Interface()
					} else {
						itemObj = itemV.Interface()
					}
					itemPath := fmt.Sprintf("%s.%s[%d]", path, sf.Name, j)
					childKey := rec(itemObj, itemV, itemPath, relPreloadPath, nodeKey, entityObj, sf.Name, childDepth)
					if childKey != "" {
						rel.childKeys = append(rel.childKeys, childKey)
					}
				}
				node.relations[sf.Name] = rel
				continue
			}

			// Case 2: has-one struct or pointer to entity (*Child or Child).
			if isEntityType(ft) {
				rel := &walkedRel{
					preloaded: isPreloadedPath(relPreloadPath, preloadSet),
				}
				if ft.Kind() == reflect.Ptr {
					if !fv.IsNil() {
						childPath := fmt.Sprintf("%s.%s", path, sf.Name)
						childKey := rec(fv.Interface(), fv, childPath, relPreloadPath, nodeKey, entityObj, sf.Name, childDepth)
						if childKey != "" {
							rel.childKeys = append(rel.childKeys, childKey)
						}
					}
				} else {
					// Value-struct has-one: only treat as populated if non-zero.
					if !isStructZero(fv) {
						var childObj any
						if fv.CanAddr() {
							childObj = fv.Addr().Interface()
						} else {
							childObj = fv.Interface()
						}
						childPath := fmt.Sprintf("%s.%s", path, sf.Name)
						childKey := rec(childObj, fv, childPath, relPreloadPath, nodeKey, entityObj, sf.Name, childDepth)
						if childKey != "" {
							rel.childKeys = append(rel.childKeys, childKey)
						}
					}
				}
				node.relations[sf.Name] = rel
			}
		}

		return nodeKey
	}

	rec(root, reflect.ValueOf(root), "root", "", "", nil, "", 0)
	return g
}

func buildPreloadSet(preloads []string) map[string]bool {
	if len(preloads) == 0 {
		return nil
	}
	set := make(map[string]bool, len(preloads))
	for _, p := range preloads {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		// Mark both the full path ("Orders.Items") and each parent prefix ("Orders").
		parts := strings.Split(p, ".")
		cur := ""
		for _, part := range parts {
			if cur == "" {
				cur = part
			} else {
				cur = cur + "." + part
			}
			set[cur] = true
		}
	}
	return set
}

func isPreloadedPath(path string, preloadSet map[string]bool) bool {
	if len(preloadSet) == 0 {
		return false
	}
	return preloadSet[path]
}

func sortedRelationNames(m map[string]*relationSnapshot) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// isEntityType reports whether t (or *t) is a struct with an exported Id field
// (directly or via an embedded struct such as entity.BaseEntity).
func isEntityType(t reflect.Type) bool {
	if t == nil {
		return false
	}
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct || t == timeType {
		return false
	}
	sf, ok := t.FieldByName("Id")
	return ok && sf.IsExported()
}

func isGormIgnored(sf reflect.StructField) bool {
	tag := sf.Tag.Get("gorm")
	if tag == "" {
		return false
	}
	for _, part := range strings.Split(tag, ";") {
		p := strings.TrimSpace(part)
		if p == "-" || p == "-:all" || p == "-:migration" {
			// Treat "-" and "-:all" as ignored; keep "-:migration" persisted.
			if p == "-" || p == "-:all" {
				return true
			}
		}
	}
	return false
}

func isStructZero(v reflect.Value) bool {
	return v.IsZero()
}

// makeKey derives the cache key for a struct value: its type plus the string form of
// its Id field. Values whose Id is the zero value are keyed under a "__new__" marker.
func makeKey(v reflect.Value, path string) (key string, hasNonZeroID bool, ok bool) {
	idField := v.FieldByName("Id")
	if !idField.IsValid() || !idField.CanInterface() {
		return "", false, false
	}

	t := v.Type()
	if isZero(idField) {
		return fmt.Sprintf("%s:__new__:%s", t.String(), path), false, true
	}
	return fmt.Sprintf("%s:%v", t.String(), idField.Interface()), true, true
}

func isZero(v reflect.Value) bool {
	zero := reflect.Zero(v.Type())
	return reflect.DeepEqual(v.Interface(), zero.Interface())
}

// -------------------- Deep Copy & Semantic Diff --------------------

// deepCopyEntity produces a shallow-relation-free deep copy of an entity's own
// fields without using encoding/json (preserving json:"-" fields and exact
// time.Time values).
func deepCopyEntity(obj any) any {
	if obj == nil {
		return nil
	}
	rv := reflect.ValueOf(obj)
	if !rv.IsValid() {
		return nil
	}
	if rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			return nil
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return obj
	}
	cp := reflect.New(rv.Type())
	copyStructFields(cp.Elem(), rv)
	return cp.Interface()
}

func copyStructFields(dst, src reflect.Value) {
	t := src.Type()
	for i := 0; i < src.NumField(); i++ {
		sf := t.Field(i)
		if !sf.IsExported() {
			continue
		}
		// Skip child entity associations on the snapshot copy; each child entity
		// is tracked independently.
		if !sf.Anonymous {
			if sf.Type.Kind() == reflect.Slice || sf.Type.Kind() == reflect.Array {
				if isEntityType(sf.Type.Elem()) {
					continue
				}
			} else if isEntityType(sf.Type) {
				continue
			}
		}
		if sf.Name == "Events" {
			continue
		}
		dst.Field(i).Set(deepCopyValue(src.Field(i)))
	}
}

func deepCopyValue(v reflect.Value) reflect.Value {
	if !v.IsValid() {
		return v
	}
	if v.Type() == timeType {
		return v
	}
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		inner := deepCopyValue(v.Elem())
		cp := reflect.New(v.Type()).Elem()
		cp.Set(inner)
		return cp
	case reflect.Ptr:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		cp := reflect.New(v.Type().Elem())
		cp.Elem().Set(deepCopyValue(v.Elem()))
		return cp
	case reflect.Slice:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		cp := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := 0; i < v.Len(); i++ {
			cp.Index(i).Set(deepCopyValue(v.Index(i)))
		}
		return cp
	case reflect.Map:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		cp := reflect.MakeMapWithSize(v.Type(), v.Len())
		iter := v.MapRange()
		for iter.Next() {
			cp.SetMapIndex(deepCopyValue(iter.Key()), deepCopyValue(iter.Value()))
		}
		return cp
	case reflect.Struct:
		cp := reflect.New(v.Type()).Elem()
		copyStructFields(cp, v)
		return cp
	default:
		return v
	}
}

// hasAnyDiff compares two entity values semantically:
//   - ignores CreatedAt, UpdatedAt, and Events recursively (including inside BaseEntity)
//   - ignores child entity relations (tracked independently in the graph)
//   - compares time.Time values with time.Time.Equal (immune to monotonic clock & timezone differences)
//   - compares json:"-" fields accurately (no JSON round-trip)
func hasAnyDiff(oldObject, newObject any) bool {
	return !valuesEqual(reflect.ValueOf(oldObject), reflect.ValueOf(newObject))
}

func valuesEqual(a, b reflect.Value) bool {
	if !a.IsValid() && !b.IsValid() {
		return true
	}
	if !a.IsValid() || !b.IsValid() {
		return false
	}

	for a.Kind() == reflect.Ptr || a.Kind() == reflect.Interface {
		if a.IsNil() {
			return (b.Kind() == reflect.Ptr || b.Kind() == reflect.Interface) && b.IsNil()
		}
		a = a.Elem()
	}
	for b.Kind() == reflect.Ptr || b.Kind() == reflect.Interface {
		if b.IsNil() {
			return false
		}
		b = b.Elem()
	}

	if a.Type() != b.Type() {
		return false
	}

	if a.Type() == timeType {
		ta := a.Interface().(time.Time)
		tb := b.Interface().(time.Time)
		return ta.Equal(tb)
	}

	switch a.Kind() {
	case reflect.Struct:
		t := a.Type()
		for i := 0; i < a.NumField(); i++ {
			sf := t.Field(i)
			if !sf.IsExported() {
				continue
			}
			if sf.Name == "UpdatedAt" || sf.Name == "CreatedAt" || sf.Name == "Events" {
				continue
			}
			// Skip child entity relations; they are tracked as separate graph nodes.
			if !sf.Anonymous {
				if sf.Type.Kind() == reflect.Slice || sf.Type.Kind() == reflect.Array {
					if isEntityType(sf.Type.Elem()) {
						continue
					}
				} else if isEntityType(sf.Type) {
					continue
				}
			}
			// Skip gorm:"-" fields except HardDeleted (which drives physical DELETE on Commit).
			if sf.Name != "HardDeleted" && isGormIgnored(sf) {
				continue
			}
			if !valuesEqual(a.Field(i), b.Field(i)) {
				return false
			}
		}
		return true

	case reflect.Slice:
		if a.Len() != b.Len() {
			return false
		}
		for i := 0; i < a.Len(); i++ {
			if !valuesEqual(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true

	case reflect.Array:
		for i := 0; i < a.Len(); i++ {
			if !valuesEqual(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true

	case reflect.Map:
		if a.Len() != b.Len() {
			return false
		}
		iter := a.MapRange()
		for iter.Next() {
			bv := b.MapIndex(iter.Key())
			if !bv.IsValid() || !valuesEqual(iter.Value(), bv) {
				return false
			}
		}
		return true

	default:
		if a.CanInterface() && b.CanInterface() {
			return reflect.DeepEqual(a.Interface(), b.Interface())
		}
		return true
	}
}

// IsSoftDeleted reports whether obj has a true IsDeleted bool field. Non-struct and
// non-pointer values, and types without the field, return false.
func IsSoftDeleted(obj any) bool {
	v := reflect.ValueOf(obj)
	if v.Kind() == reflect.Ptr && !v.IsNil() {
		v = v.Elem()
	}
	if !v.IsValid() || v.Kind() != reflect.Struct {
		return false
	}
	f := v.FieldByName("IsDeleted")
	return f.IsValid() && f.Kind() == reflect.Bool && f.Bool()
}

// IsHardDeleted reports whether obj has a true HardDeleted bool field. Non-struct and
// non-pointer values, and types without the field, return false.
func IsHardDeleted(obj any) bool {
	v := reflect.ValueOf(obj)
	if v.Kind() == reflect.Ptr && !v.IsNil() {
		v = v.Elem()
	}
	if !v.IsValid() || v.Kind() != reflect.Struct {
		return false
	}
	f := v.FieldByName("HardDeleted")
	return f.IsValid() && f.Kind() == reflect.Bool && f.Bool()
}
