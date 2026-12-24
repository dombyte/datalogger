package httpreq

import (
	"errors"
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRedactError(t *testing.T) {
	t.Parallel()
	other := errors.New("other")
	assert.Same(t, other, RedactError(other), "not a *url.Error")

	err := RedactError(&url.Error{
		Op: "Get", URL: "https://user:secret@host/path?token=secret#secret", Err: other,
	})
	assert.EqualError(t, err, `Get "https://host/path": other`)

	err = RedactError(&url.Error{Op: "parse", URL: "http://[::1", Err: other})
	assert.EqualError(t, err, `parse "<invalid url>": other`)
}

func TestSetHeaders(t *testing.T) {
	t.Parallel()
	req, err := http.NewRequest(http.MethodGet, "http://10.0.0.1", nil)
	require.NoError(t, err)
	SetHeaders(req, map[string]string{"host": "meter.local", "x-key": "1"})
	assert.Equal(t, "meter.local", req.Host)
	assert.Equal(t, "1", req.Header.Get("X-Key"))
}

func TestKeepMethod(t *testing.T) {
	t.Parallel()
	post := &http.Request{Method: http.MethodPost}
	get := &http.Request{Method: http.MethodGet}
	assert.NoError(t, KeepMethod(post, []*http.Request{post}))
	assert.ErrorIs(t, KeepMethod(get, []*http.Request{post}), http.ErrUseLastResponse)
	loop := make([]*http.Request, maxRedirects)
	loop[0] = post
	assert.ErrorIs(t, KeepMethod(post, loop), http.ErrUseLastResponse)
}
