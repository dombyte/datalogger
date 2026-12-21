package influxdb

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"time"

	"github.com/InfluxCommunity/influxdb3-go/v2/influxdb3"
)

const (
	// gzipThreshold enables gzip for write bodies above this size (library default).
	gzipThreshold = 1000

	// DefaultTimeout bounds one write request when ConnSettings.Timeout is 0.
	DefaultTimeout = 10 * time.Second

	// idleConnTimeout closes a kept-alive connection that was idle this long, before
	// most servers close it themselves: a request that reuses a connection the server
	// is closing fails, and Go does not resend a POST.
	idleConnTimeout = 30 * time.Second

	// maxRedirects is net/http's own limit, which a CheckRedirect replaces.
	maxRedirects = 10
)

// Client writes line protocol to InfluxDB; *influxdb3.Client implements it.
type Client interface {
	Write(ctx context.Context, lines []byte, opts ...influxdb3.WriteOption) error
	Close() error
}

// ConnSettings configures the connection to the database.
type ConnSettings struct {
	Address  string
	Token    string
	Database string
	Insecure bool          // skip TLS certificate verification
	Timeout  time.Duration // per request; 0 = DefaultTimeout
	// NoSync makes the server answer before the write is persisted in its WAL.
	NoSync bool
}

// NewClient creates an InfluxDB 3 client using the v3 write API. It does not connect;
// an error means the settings are unusable.
func NewClient(s ConnSettings) (*influxdb3.Client, error) {
	timeout := orDefault(s.Timeout, DefaultTimeout)
	// From the library defaults, so an option set here is the only one changed: an empty
	// WriteOptions turned AcceptPartial off, and the server then rejected a whole batch
	// for one bad line.
	options := influxdb3.DefaultWriteOptions
	options.UseV2Api = false // v3 endpoint /api/v3/write_lp
	options.GzipThreshold = gzipThreshold
	options.NoSync = s.NoSync
	cfg := influxdb3.ClientConfig{
		Host:         s.Address,
		Token:        s.Token,
		Database:     s.Database,
		WriteTimeout: timeout,
		WriteOptions: &options,
		HTTPClient:   newHTTPClient(timeout, s.Insecure),
	}

	client, err := influxdb3.New(cfg)
	if err != nil {
		return nil, fmt.Errorf("influxdb: %w", err)
	}
	return client, nil
}

// newHTTPClient replaces the library's client, which follows every redirect.
func newHTTPClient(timeout time.Duration, insecure bool) *http.Client {
	//nolint:errcheck // the standard library sets it to a *http.Transport
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: insecure}
	transport.IdleConnTimeout = idleConnTimeout
	return &http.Client{Timeout: timeout, Transport: transport, CheckRedirect: keepMethod}
}

// keepMethod follows a redirect only while the method stays (307, 308): after a 301,
// 302 or 303 Go sends a GET without the lines, whose 200 would count as written.
func keepMethod(req *http.Request, via []*http.Request) error {
	if req.Method != via[0].Method || len(via) >= maxRedirects {
		return http.ErrUseLastResponse
	}
	return nil
}
