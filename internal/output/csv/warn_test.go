package csv

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dombyte/datalogger/internal/clock/clocktest"
)

// max_backups defaults to 0, which deletes every rotated file; that is warned about.
func TestWarnsWhenRotationKeepsNothing(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		s    Settings
		want []string
	}{
		{name: "nothing kept", s: Settings{MaxAge: time.Hour}, want: []string{"warn"}},
		{name: "backups kept", s: Settings{MaxAge: time.Hour, MaxBackups: 7}},
		{name: "no rotation", s: Settings{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var logs bytes.Buffer
			tt.s.FilePath = filepath.Join(t.TempDir(), "data.csv")
			w, err := New(Deps{
				Settings: tt.s, Clock: clocktest.NewFake(start), Log: zerolog.New(&logs),
			})
			require.NoError(t, err)
			w.close()
			assert.Equal(t, tt.want, levels(&logs))
		})
	}
}
