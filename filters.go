package pgxotel

import (
	"context"
	"slices"
	"strings"
)

// Event represents a pgx tracing event passed to [Filter] functions.
// Message is one of "Connect", "Prepare", "Query", "CopyFrom", "BatchStart",
// or "BatchQuery". SQL is populated for events that carry a SQL statement
// ("Prepare", "Query", "BatchQuery").
type Event struct {
	Message string
	SQL     string
}

// Filter determines whether an event should be traced.
// Returning false suppresses span creation for the event.
type Filter func(ctx context.Context, event Event) bool

// WithFilter registers a [Filter] predicate. Every registered filter must
// return true for a span to be created. Passing nil is ignored.
func WithFilter(fn Filter) Option {
	return func(c *config) {
		if fn != nil {
			c.filters = append(c.filters, fn)
		}
	}
}

// Accept registers a [Filter] that traces only events matching fn.
func Accept(fn Filter) Option {
	return WithFilter(fn)
}

// Ignore registers a [Filter] that suppresses events matching fn.
func Ignore(fn Filter) Option {
	if fn == nil {
		return nil
	}
	return WithFilter(func(ctx context.Context, event Event) bool {
		return !fn(ctx, event)
	})
}

// AcceptEvent traces only events whose message matches one of messages.
func AcceptEvent(messages ...string) Option {
	allowed := slices.Clone(messages)
	return WithFilter(func(_ context.Context, event Event) bool {
		return slices.Contains(allowed, event.Message)
	})
}

// IgnoreEvent suppresses events whose message matches one of messages.
func IgnoreEvent(messages ...string) Option {
	ignored := slices.Clone(messages)
	return WithFilter(func(_ context.Context, event Event) bool {
		return !slices.Contains(ignored, event.Message)
	})
}

// IgnoreSQLContains suppresses events whose SQL contains any of substrs.
// Empty patterns are ignored. Events without a SQL statement are not suppressed.
func IgnoreSQLContains(substrs ...string) Option {
	patterns := make([]string, 0, len(substrs))
	for _, s := range substrs {
		if s != "" {
			patterns = append(patterns, s)
		}
	}
	return WithFilter(func(_ context.Context, event Event) bool {
		if event.SQL == "" {
			return true
		}
		for _, substr := range patterns {
			if strings.Contains(event.SQL, substr) {
				return false
			}
		}
		return true
	})
}
