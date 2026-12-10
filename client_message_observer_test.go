package wire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jeroenrinzema/psql-wire/pkg/buffer"
	"github.com/jeroenrinzema/psql-wire/pkg/types"
	"github.com/neilotoole/slogt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// observedClientMessage is one call of a ClientMessageObserver.
type observedClientMessage struct {
	t   types.ClientMessage
	msg []byte
	err error
}

// clientMessageRecorder keeps each call of its observe method.
type clientMessageRecorder struct {
	mu       sync.Mutex
	messages []observedClientMessage
}

func (r *clientMessageRecorder) observe(_ context.Context, t types.ClientMessage, msg []byte, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = append(r.messages, observedClientMessage{t: t, msg: bytes.Clone(msg), err: err})
}

func (r *clientMessageRecorder) observed() []observedClientMessage {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]observedClientMessage(nil), r.messages...)
}

// read returns the types and bodies of the observed messages that psql-wire
// read whole, and the errors of the other reads, in order.
func (r *clientMessageRecorder) read() (types []types.ClientMessage, bodies [][]byte, errs []error) {
	for _, message := range r.observed() {
		if message.err != nil {
			errs = append(errs, message.err)
			continue
		}
		types = append(types, message.t)
		bodies = append(bodies, message.msg)
	}
	return types, bodies, errs
}

// observedServer starts a server whose session middleware gives each
// session's client messages to observe. Each session that ends sends to the
// returned channel.
func observedServer(t *testing.T, observe ClientMessageObserver, handler ParseFn, options ...OptionFn) (*net.TCPAddr, <-chan struct{}) {
	t.Helper()
	closed := make(chan struct{}, 8)
	options = append(options,
		SessionMiddleware(func(ctx context.Context) (context.Context, error) {
			return ObserveClientMessages(ctx, observe), nil
		}),
		CloseConn(func(context.Context) error {
			closed <- struct{}{}
			return nil
		}),
		Logger(slogt.New(t)),
	)
	server, err := NewServer(handler, options...)
	require.NoError(t, err)
	return TListenAndServe(t, server), closed
}

// selectHandler answers each statement with one row that holds its query.
func selectHandler(_ context.Context, query Query) (PreparedStatements, error) {
	value := query.Query
	return Prepared(NewStatement(func(_ context.Context, writer DataWriter, _ []Parameter) error {
		if err := writer.Row([]any{value}); err != nil {
			return err
		}
		return writer.Complete("SELECT 1")
	}, WithColumns(Columns{{Name: "query", Oid: pgtype.TextOID}}))), nil
}

func connectObserved(t *testing.T, addr *net.TCPAddr, userinfo string) *pgconn.PgConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgconn.Connect(ctx, fmt.Sprintf("postgres://%s%s/test?sslmode=disable", userinfo, addr))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	require.NoError(t, conn.Conn().SetDeadline(time.Now().Add(5*time.Second)))
	return conn
}

func waitSessionEnd(t *testing.T, closed <-chan struct{}) {
	t.Helper()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the session did not end")
	}
}

// The observer sees each client message of the session in order, with its
// body, for the simple and the extended query protocol and Terminate. It sees
// nothing of the login, so no password message.
func TestClientMessageObserverSeesEachMessage(t *testing.T) {
	recorder := &clientMessageRecorder{}
	addr, closed := observedServer(t, recorder.observe, selectHandler,
		SessionAuthStrategy(ClearTextPassword(func(ctx context.Context, _, _, _ string) (context.Context, bool, error) {
			return ctx, true, nil
		})),
	)
	conn := connectObserved(t, addr, "user:secret@")
	ctx := context.Background()

	_, err := conn.Exec(ctx, "SELECT 'simple'").ReadAll()
	require.NoError(t, err)
	result := conn.ExecParams(ctx, "SELECT 'extended'", nil, nil, nil, nil).Read()
	require.NoError(t, result.Err)
	require.NoError(t, conn.Close(ctx))
	waitSessionEnd(t, closed)

	got, bodies, errs := recorder.read()
	assert.Equal(t, []types.ClientMessage{
		types.ClientSimpleQuery,
		types.ClientParse, types.ClientBind, types.ClientDescribe, types.ClientExecute, types.ClientSync,
		types.ClientTerminate,
	}, got)
	require.Len(t, bodies, 7)
	assert.Equal(t, []byte("SELECT 'simple'\x00"), bodies[0])
	assert.Contains(t, string(bodies[1]), "SELECT 'extended'\x00")
	assert.Empty(t, bodies[6], "Terminate has no body")
	// psql-wire closes the connection after Terminate, and its next read
	// fails.
	for _, err := range errs {
		assert.ErrorIs(t, err, net.ErrClosed)
	}
	for _, message := range recorder.observed() {
		assert.NotEqual(t, types.ClientPassword, message.t, "the observer saw the login")
		assert.NotContains(t, string(message.msg), "secret")
	}
}

// A message that is longer than the message buffer reaches the observer with
// ErrMessageSizeExceeded and no body, and the session goes on.
func TestClientMessageObserverSeesTooLongMessage(t *testing.T) {
	recorder := &clientMessageRecorder{}
	addr, closed := observedServer(t, recorder.observe, selectHandler, MessageBufferSize(1024))
	conn := connectObserved(t, addr, "")
	ctx := context.Background()

	_, err := conn.Exec(ctx, "SELECT '"+strings.Repeat("x", 2048)+"'").ReadAll()
	require.Error(t, err)
	_, err = conn.Exec(ctx, "SELECT 'after'").ReadAll()
	require.NoError(t, err)
	require.NoError(t, conn.Close(ctx))
	waitSessionEnd(t, closed)

	observed := recorder.observed()
	require.NotEmpty(t, observed)
	first := observed[0]
	assert.Equal(t, types.ClientSimpleQuery, first.t)
	assert.Nil(t, first.msg)
	assert.ErrorIs(t, first.err, buffer.ErrMessageSizeExceeded)
	got, bodies, _ := recorder.read()
	assert.Equal(t, []types.ClientMessage{types.ClientSimpleQuery, types.ClientTerminate}, got)
	assert.Equal(t, []byte("SELECT 'after'\x00"), bodies[0])
}

// When the client closes its socket without Terminate, the observer sees
// io.EOF.
func TestClientMessageObserverSeesClientClose(t *testing.T) {
	recorder := &clientMessageRecorder{}
	addr, closed := observedServer(t, recorder.observe, selectHandler)
	conn := connectObserved(t, addr, "")

	_, err := conn.Exec(context.Background(), "SELECT 1").ReadAll()
	require.NoError(t, err)
	require.NoError(t, conn.Conn().Close())
	waitSessionEnd(t, closed)

	got, _, errs := recorder.read()
	assert.Equal(t, []types.ClientMessage{types.ClientSimpleQuery}, got)
	require.Len(t, errs, 1)
	assert.ErrorIs(t, errs[0], io.EOF)
}

// The observer sees the messages of a COPY FROM, which the copy reader reads.
func TestClientMessageObserverSeesCopyFrom(t *testing.T) {
	recorder := &clientMessageRecorder{}
	handler := func(_ context.Context, _ Query) (PreparedStatements, error) {
		return Prepared(NewStatement(func(ctx context.Context, writer DataWriter, _ []Parameter) error {
			reader, err := writer.CopyIn(TextFormat)
			if err != nil {
				return err
			}
			for {
				err := reader.Read(ctx)
				if errors.Is(err, io.EOF) {
					return writer.Complete("COPY 2")
				}
				if err != nil {
					return err
				}
			}
		}, WithColumns(Columns{{Name: "line", Oid: pgtype.TextOID}}))), nil
	}
	addr, closed := observedServer(t, recorder.observe, handler)
	conn := connectObserved(t, addr, "")
	ctx := context.Background()

	data := "first\nsecond\n"
	tag, err := conn.CopyFrom(ctx, strings.NewReader(data), "COPY lines FROM STDIN")
	require.NoError(t, err)
	assert.Equal(t, "COPY 2", tag.String())
	require.NoError(t, conn.Close(ctx))
	waitSessionEnd(t, closed)

	got, bodies, _ := recorder.read()
	require.NotEmpty(t, got)
	assert.Equal(t, types.ClientSimpleQuery, got[0])
	var copied []byte
	var copyTypes []types.ClientMessage
	for i, message := range got[1:] {
		if message == types.ClientCopyData {
			copied = append(copied, bodies[i+1]...)
			continue
		}
		copyTypes = append(copyTypes, message)
	}
	assert.Equal(t, data, string(copied))
	assert.Equal(t, []types.ClientMessage{types.ClientCopyDone, types.ClientTerminate}, copyTypes)
}

// A session middleware that sets no observer leaves the session as it was.
func TestObserveClientMessagesWithoutObserver(t *testing.T) {
	ctx := context.Background()
	assert.Equal(t, ctx, ObserveClientMessages(ctx, nil))
	assert.Nil(t, clientMessageObserver(ctx))

	addr, closed := observedServer(t, nil, selectHandler)
	conn := connectObserved(t, addr, "")
	results, err := conn.Exec(ctx, "SELECT 'unobserved'").ReadAll()
	require.NoError(t, err)
	require.Len(t, results, 1)
	assert.Equal(t, [][][]byte{{[]byte("SELECT 'unobserved'")}}, results[0].Rows)
	require.NoError(t, conn.Close(ctx))
	waitSessionEnd(t, closed)
}
