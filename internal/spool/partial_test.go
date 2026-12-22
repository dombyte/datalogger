package spool

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dombyte/datalogger/internal/clock/clocktest"
)

// fullDisk writes half of the next line and fails, like a disk that fills up.
type fullDisk struct {
	*os.File
	full bool
}

func (f *fullDisk) Write(p []byte) (int, error) {
	if !f.full {
		return f.File.Write(p)
	}
	f.full = false
	n, _ := f.File.Write(p[:len(p)/2])
	return n, errors.New("no space left on device")
}

// Regression: the half line stayed in the file, and the next poll was appended to it
// and skipped as damaged.
func TestPartialWriteKeepsTheNextPoll(t *testing.T) {
	t.Parallel()
	s, err := New(Deps{
		Settings: Settings{Path: filepath.Join(t.TempDir(), "db.spool"), MaxBytes: 1 << 20},
		Clock:    clocktest.NewFake(start), Log: zerolog.Nop(),
	})
	require.NoError(t, err)
	disk := &fullDisk{File: s.file.(*os.File)}
	s.file = disk

	s.append(poll(1))
	disk.full = true
	s.append(poll(2))
	s.append(poll(3))

	var got []any
	for s.loadHead(); s.head != nil; s.loadHead() {
		got = append(got, s.head[0].Value)
		s.handedOver()
	}
	assert.Equal(t, []any{1.0, 3.0}, got)
	s.close()
}
