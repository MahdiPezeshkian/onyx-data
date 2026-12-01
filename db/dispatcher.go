package db

import (
	"context"

	"github.com/MahdiPezeshkian/onyx-data/entity"
)

// EventDispatcher publishes domain events after the database transaction has
// committed. Dispatch runs outside the transaction: a dispatcher error means the
// rows are already saved and the events stay on the aggregates so the caller can
// see them. A nil dispatcher does not publish and does not clear events.
type EventDispatcher interface {
	Dispatch(ctx context.Context, events []entity.Event) error
}
