package main

import (
	"context"
	"fmt"
	"io"
	"os/signal"
	"strconv"
	"syscall"
	"text/tabwriter"

	"github.com/rs/zerolog"

	"github.com/dombyte/datalogger/internal/app"
	"github.com/dombyte/datalogger/internal/clock"
	"github.com/dombyte/datalogger/internal/config"
)

// columnGap is the number of spaces between the columns of -once.
const columnGap = 2

// once polls every device of cfg one time and prints the values to stdout. The exit
// code is 0 if every point was read, 2 for a config that cannot run, else 1.
func once(cfg *config.Config, logger zerolog.Logger, stdout io.Writer) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	readings, err := app.ReadOnce(ctx, cfg, logger, clock.Real{})
	if err != nil {
		logger.Error().Err(err).Msg("Invalid configuration")
		return exitConfig
	}
	complete, err := printReadings(stdout, readings)
	if err != nil {
		logger.Error().Err(err).Msg("Failed to print the readings")
		return 1
	}
	if !complete {
		return 1
	}
	return 0
}

// printReadings prints a line per point, missing point and failed device to w. It
// reports whether every device delivered every point.
func printReadings(w io.Writer, readings []app.Reading) (bool, error) {
	table := tabwriter.NewWriter(w, 0, 0, columnGap, ' ', 0)
	complete := true
	// A failed write is kept by the tabwriter and returned by Flush.
	for _, r := range readings {
		for _, p := range r.Points {
			_, _ = fmt.Fprintf(table, "%s\t%s\t%s\t%s\n",
				r.Device, p.PointName, formatValue(p.Value), p.Unit)
		}
		for _, name := range r.Missing {
			_, _ = fmt.Fprintf(table, "%s\t%s\tno value\t\n", r.Device, name)
		}
		if r.Err != nil {
			_, _ = fmt.Fprintf(table, "%s\terror: %v\n", r.Device, r.Err)
		}
		complete = complete && r.Err == nil && len(r.Missing) == 0
	}
	return complete, table.Flush()
}

// formatValue prints numbers without an exponent and quotes text, so it stays on one
// line and is not taken for a number.
func formatValue(value any) string {
	switch v := value.(type) {
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case string:
		return strconv.Quote(v)
	default:
		return fmt.Sprint(v)
	}
}
