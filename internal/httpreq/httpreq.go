// Package httpreq holds what the packages that send HTTP requests share: setting the
// configured headers, keeping secrets of URLs out of errors, and refusing redirects
// that would drop the body.
package httpreq

import (
	"errors"
	"net/http"
	"net/url"
)

// maxRedirects is net/http's own limit, which a CheckRedirect replaces.
const maxRedirects = 10

// RedactError returns err with the URL of a *url.Error reduced to scheme, host and
// path. net/http only hides the password; API keys and tokens in the query
// (?token=…) or user info would otherwise be logged with every failed request.
func RedactError(err error) error {
	var urlErr *url.Error
	if !errors.As(err, &urlErr) {
		return err
	}
	redacted := *urlErr
	redacted.URL = Redact(urlErr.URL)
	return &redacted
}

// Redact returns scheme, host and path of raw; a URL that cannot be parsed is not
// shown at all.
func Redact(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "<invalid url>"
	}
	return (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}).String()
}

// SetHeaders sets the configured headers on req. Go sends req.Host, not a Host header,
// so a configured Host (a virtual host behind an IP address) is set there.
func SetHeaders(req *http.Request, headers map[string]string) {
	for k, v := range headers {
		if http.CanonicalHeaderKey(k) == "Host" {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
}

// KeepMethod is a CheckRedirect that follows a redirect only while the method stays
// (307, 308): after a 301, 302 or 303 Go sends a GET without the body, whose 200 would
// count as delivered. The redirect is returned as the answer instead.
func KeepMethod(req *http.Request, via []*http.Request) error {
	if req.Method != via[0].Method || len(via) >= maxRedirects {
		return http.ErrUseLastResponse
	}
	return nil
}
