package webhook_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dombyte/datalogger/internal/output/webhook"
)

// Regression: Go follows a 301, 302 or 303 of a POST with a GET without the body, so
// the answer of the new address counted as delivered.
func TestClientDoesNotTurnARedirectedPostIntoAGet(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		status    int
		want      int
		wantCalls int
	}{
		{name: "moved permanently", status: 301, want: 301, wantCalls: 1},
		{name: "found", status: 302, want: 302, wantCalls: 1},
		{name: "see other", status: 303, want: 303, wantCalls: 1},
		{name: "temporary keeps the body", status: 307, want: 200, wantCalls: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			methods := make(chan string, 2)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				methods <- r.Method
				if r.URL.Path == "/old" {
					http.Redirect(w, r, "/new", tt.status)
				}
			}))
			t.Cleanup(srv.Close)

			req, err := http.NewRequest(http.MethodPost, srv.URL+"/old", strings.NewReader("[]"))
			require.NoError(t, err)
			resp, err := webhook.NewClient(0, false).Do(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			assert.Equal(t, tt.want, resp.StatusCode)
			assert.Len(t, methods, tt.wantCalls)
		})
	}
}

// A redirect loop that keeps the method still ends.
func TestClientStopsARedirectLoop(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/again", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(srv.Close)

	req, err := http.NewRequest(http.MethodPost, srv.URL, strings.NewReader("[]"))
	require.NoError(t, err)
	resp, err := webhook.NewClient(0, false).Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusTemporaryRedirect, resp.StatusCode)
}
