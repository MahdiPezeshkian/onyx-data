package db

import (
	"reflect"

	"github.com/MahdiPezeshkian/onyx-data/entity"
)

// domainEvents copies Events from an aggregate. Roots passed to Commit should be
// pointers so ClearEvents can run after a successful dispatch.
func domainEvents(root any) []entity.Event {
	v := reflect.ValueOf(root)
	if !v.IsValid() {
		return nil
	}
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return nil
	}
	field := v.FieldByName("Events")
	if !field.IsValid() || !field.CanInterface() {
		return nil
	}
	events, ok := field.Interface().([]entity.Event)
	if !ok || len(events) == 0 {
		return nil
	}
	out := make([]entity.Event, len(events))
	copy(out, events)
	return out
}

func clearDomainEvents(root any) {
	v := reflect.ValueOf(root)
	if v.Kind() != reflect.Pointer || v.IsNil() {
		return
	}
	method := v.MethodByName("ClearEvents")
	if method.IsValid() {
		method.Call(nil)
	}
}
