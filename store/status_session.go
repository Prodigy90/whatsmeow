package store

import "context"

type statusSessionKey struct{}

// WithStatusSession makes the Signal session calls made with the returned context use the
// contact's separate status session instead of the chat session. WhatsApp keeps the two apart
// for statuses sent with <meta session_scope="status">. Identities, prekeys and sender keys are
// shared. The suffix goes after the device number, so the queries that move or delete every
// session of a user (their_id between "user:" and "user;") cover status sessions too.
func WithStatusSession(ctx context.Context) context.Context {
	return context.WithValue(ctx, statusSessionKey{}, true)
}

// SessionAddress returns the key a session is stored under in this context's scope.
func SessionAddress(ctx context.Context, address string) string {
	if scoped, _ := ctx.Value(statusSessionKey{}).(bool); scoped {
		return address + "_status"
	}
	return address
}
