package influxdb_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/dombyte/datalogger/internal/datasource"
	"github.com/dombyte/datalogger/internal/output/influxdb"
)

// Regression: only batch_size bounded a batch, so wide lines could exceed the server's
// request limit (10 MB) and the whole batch was dropped.
func TestWritesABatchThatReachesTheSizeLimit(t *testing.T) {
	t.Parallel()
	h := newHarness(t, influxdb.Settings{BatchSize: 1_000_000})
	h.expectWrites(nil)

	text := strings.Repeat("x", 1<<20)
	for range 8 {
		h.input <- []datasource.DataPoint{point("state", text, "")}
	}
	select { // longer than h.write: encoding 8 MB is slow with -race
	case lines := <-h.writes:
		assert.Len(t, lines, 8, "written without the batch timeout or a full batch")
	case <-time.After(30 * time.Second):
		t.Fatal("no write")
	}
	h.stop()
}
