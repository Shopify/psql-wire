package wire

import (
	"context"

	"github.com/jeroenrinzema/psql-wire/pkg/types"
)

// ClientMessageObserver is called with each client message of a session, after
// psql-wire reads it and before it handles it, in the order that the client
// sent the messages. t is the message type and msg is its body, without the
// type and the length. msg is reused after the call returns, so an observer
// that keeps it must copy it.
//
// err is the error of the read, if any. msg is then nil. An error is
// buffer.ErrMessageSizeExceeded when the message is longer than the
// server's message buffer (psql-wire then discards the body and answers with
// an error), io.EOF when the client closed its socket, or another read error.
// After a Terminate message, psql-wire closes the connection, and the next
// read reports that error.
//
// The observer only observes: it cannot change or stop the handling of a
// message, so a session is served the same with or without one. It runs on
// the goroutine that reads the session's messages, so a slow observer slows
// the session down. The observer must not retain ctx.
type ClientMessageObserver func(ctx context.Context, t types.ClientMessage, msg []byte, err error)

// ObserveClientMessages returns a context that carries fn as the observer of
// the session's client messages. Call it from a [SessionMiddleware]: psql-wire
// reads the observer once, when the session starts to read commands, so it
// sees no message of the login and a later call has no effect. A later
// middleware's call replaces the observer of an earlier one. A nil fn leaves
// the context unchanged.
func ObserveClientMessages(ctx context.Context, fn ClientMessageObserver) context.Context {
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxClientMessageObserver, fn)
}

// clientMessageObserver returns the observer that [ObserveClientMessages]
// put in ctx, or nil.
func clientMessageObserver(ctx context.Context) ClientMessageObserver {
	fn, _ := ctx.Value(ctxClientMessageObserver).(ClientMessageObserver)
	return fn
}

// observeClientMessage calls the session's observer, if it has one, with the
// result of a read of a client message.
func (srv *Session) observeClientMessage(ctx context.Context, t types.ClientMessage, msg []byte, err error) {
	if srv == nil || srv.clientMessageObserver == nil {
		return
	}
	if err != nil {
		msg = nil
	}
	srv.clientMessageObserver(ctx, t, msg, err)
}
