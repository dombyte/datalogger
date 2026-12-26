package http

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dombyte/datalogger/internal/clock/clocktest"
	"github.com/dombyte/datalogger/internal/datasource/payload"
)

// countingBody records how much of the body was read and whether it was closed.
type countingBody struct {
	io.Reader
	read   int
	closed bool
}

func (b *countingBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	b.read += n
	return n, err
}

func (b *countingBody) Close() error {
	b.closed = true
	return nil
}

func bodyReader(t *testing.T, resp *http.Response) *Reader {
	t.Helper()
	r, err := New(Deps{
		Report: func(error) {},
		Settings: Settings{
			Name: "meter", PollInterval: time.Second, Address: "http://device", Method: "GET",
			ResponseType: "json", Points: []Point{{Name: "v", JSONPath: "v", Scale: 1}},
		},
		Client: stubClient{resp: resp},
		Clock:  clocktest.NewFake(time.Time{}),
		Log:    zerolog.Nop(),
	})
	require.NoError(t, err)
	return r
}

// Regression: the body was read without a limit, so a broken or hostile endpoint could
// make the process use any amount of memory.
func TestBodyAboveLimitIsAnError(t *testing.T) {
	t.Parallel()
	body := &countingBody{Reader: strings.NewReader(strings.Repeat("x", maxBodySize+100))}
	r := bodyReader(t, &http.Response{StatusCode: http.StatusOK, Body: body})

	_, err := r.poll(context.Background())
	require.ErrorContains(t, err, "response larger than")
	assert.LessOrEqual(t, body.read, maxBodySize+1, "reading stops after the limit")
	assert.True(t, body.closed)
}

func TestBodyAtLimitIsRead(t *testing.T) {
	t.Parallel()
	doc := `{"v": 1}`
	body := &countingBody{Reader: strings.NewReader(doc + strings.Repeat(" ", maxBodySize-len(doc)))}
	r := bodyReader(t, &http.Response{StatusCode: http.StatusOK, Body: body})

	points, err := r.poll(context.Background())
	require.NoError(t, err)
	assert.Equal(t, maxBodySize, body.read)
	assert.InDelta(t, 1.0, points[0].Value, 0)
}

// Regression: the body of a non-200 response was closed unread, so the connection
// could not be reused for the next poll.
func TestStatusErrorDrainsBody(t *testing.T) {
	t.Parallel()
	body := &countingBody{Reader: strings.NewReader(`{"error": "busy"}`)}
	r := bodyReader(t, &http.Response{StatusCode: http.StatusServiceUnavailable, Body: body})

	_, err := r.poll(context.Background())
	require.ErrorContains(t, err, "HTTP error: 503")
	assert.Equal(t, len(`{"error": "busy"}`), body.read)
	assert.True(t, body.closed)
}

// Regression: gjson reads a cut-off document, so `{"v": 2` (of 23) was recorded as 2.
func TestInvalidJSONFailsPoll(t *testing.T) {
	t.Parallel()
	for body, wantErr := range map[string]bool{
		`{"v": 2`:                true,
		`{"v": 2} trailing`:      true,
		"\xef\xbb\xbf{\"v\": 2}": false, // a byte order mark is no damage
	} {
		r := bodyReader(t, &http.Response{
			StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)),
		})
		_, err := r.poll(context.Background())
		assert.Equal(t, wantErr, err != nil, "%q: %v", body, err)
	}
}

// Regression: an address without a scheme passed the check and failed every poll.
func TestNewRejectsAddressWithoutSchemeOrHost(t *testing.T) {
	t.Parallel()
	for _, address := range []string{"192.168.1.5/api", "device:80", "ftp://device", "http://"} {
		_, err := New(Deps{
			Report: func(error) {},
			Settings: Settings{
				Name: "meter", PollInterval: time.Second, Address: address, Method: "GET",
				ResponseType: "json", Points: []Point{{Name: "v", JSONPath: "v", Scale: 1}},
			},
			Client: stubClient{}, Clock: clocktest.NewFake(time.Time{}), Log: zerolog.Nop(),
		})
		assert.ErrorIs(t, err, ErrInvalidSettings, address)
	}
}

// A ".." path reads JSON Lines: each line is checked on its own.
func TestJSONLines(t *testing.T) {
	t.Parallel()
	for body, wantErr := range map[string]bool{
		"{\"v\": 1}\r\n{\"v\": 2}\r\n": false,
		"{\"v\": 1}\n{\"v\": 2":        true,
	} {
		r := bodyReader(t, &http.Response{
			StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)),
		})
		points := []Point{{Name: "v", JSONPath: "..1.v", Scale: 1}}
		r.parser = payload.NewParser("meter", "json", points, zerolog.Nop())
		_, err := r.poll(context.Background())
		assert.Equal(t, wantErr, err != nil, "%q: %v", body, err)
	}
}
