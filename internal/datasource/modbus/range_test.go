package modbus

import (
	"testing"
)

// TestParseRanges tests the parseRanges function
func TestParseRanges(t *testing.T) {
	tests := []struct {
		name       string
		rangeSpecs []string
		want       []Range
		wantErr    bool
	}{
		{
			name:       "valid single range",
			rangeSpecs: []string{"100-200"},
			want:       []Range{{Start: 100, End: 200}},
			wantErr:    false,
		},
		{
			name:       "valid multiple ranges",
			rangeSpecs: []string{"100-200", "300-400"},
			want:       []Range{{Start: 100, End: 200}, {Start: 300, End: 400}},
			wantErr:    false,
		},
		{
			name:       "empty range specs",
			rangeSpecs: []string{},
			want:       []Range{},
			wantErr:    false,
		},
		{
			name:       "same start and end",
			rangeSpecs: []string{"100-100"},
			want:       []Range{{Start: 100, End: 100}},
			wantErr:    false,
		},
		{
			name:       "zero range",
			rangeSpecs: []string{"0-100"},
			want:       []Range{{Start: 0, End: 100}},
			wantErr:    false,
		},
		{
			name:       "large numbers",
			rangeSpecs: []string{"65535-65535"},
			want:       []Range{{Start: 65535, End: 65535}},
			wantErr:    false,
		},
		{
			name:       "overlapping and adjacent ranges",
			rangeSpecs: []string{"100-200", "150-250", "251-260"},
			want:       []Range{{Start: 100, End: 200}, {Start: 150, End: 250}, {Start: 251, End: 260}},
			wantErr:    false,
		},
		// Error cases
		{
			name:       "invalid format - no dash",
			rangeSpecs: []string{"100200"},
			want:       nil,
			wantErr:    true,
		},
		{
			name:       "invalid start - non numeric",
			rangeSpecs: []string{"abc-200"},
			want:       nil,
			wantErr:    true,
		},
		{
			name:       "invalid end - non numeric",
			rangeSpecs: []string{"100-xyz"},
			want:       nil,
			wantErr:    true,
		},
		{
			name:       "start greater than end",
			rangeSpecs: []string{"200-100"},
			want:       nil,
			wantErr:    true,
		},
		{
			name:       "negative start",
			rangeSpecs: []string{"-100-200"},
			want:       nil,
			wantErr:    true,
		},
		{
			name:       "leading zeros",
			rangeSpecs: []string{"00100-00200"},
			want:       []Range{{Start: 100, End: 200}},
			wantErr:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseRanges(tt.rangeSpecs)
			if (err != nil) != tt.wantErr {
				t.Errorf("parseRanges() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if len(got) != len(tt.want) {
				t.Errorf("parseRanges() got %d ranges, want %d", len(got), len(tt.want))
				return
			}

			for i, rng := range got {
				if rng.Start != tt.want[i].Start {
					t.Errorf("Range %d Start = %v, want %v", i, rng.Start, tt.want[i].Start)
				}
				if rng.End != tt.want[i].End {
					t.Errorf("Range %d End = %v, want %v", i, rng.End, tt.want[i].End)
				}
			}
		})
	}
}

// TestParseRangesEdgeCases tests edge cases for parseRanges
func TestParseRangesEdgeCases(t *testing.T) {
	tests := []struct {
		name       string
		rangeSpecs []string
		wantLen    int
		wantErr    bool
	}{
		{
			name:       "nil input",
			rangeSpecs: nil,
			wantLen:    0,
			wantErr:    false,
		},
		{
			name:       "empty string range",
			rangeSpecs: []string{"", "100-200"},
			wantLen:    0,
			wantErr:    true,
		},
		{
			name:       "dash only",
			rangeSpecs: []string{"-"},
			wantLen:    0,
			wantErr:    true,
		},
		{
			name:       "very large range",
			rangeSpecs: []string{"0-65535"},
			wantLen:    1,
			wantErr:    false,
		},
		{
			name:       "whitespace in range",
			rangeSpecs: []string{" 100 - 200 "},
			wantLen:    0,
			wantErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseRanges(tt.rangeSpecs)

			if (err != nil) != tt.wantErr {
				t.Errorf("parseRanges() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if !tt.wantErr && len(got) != tt.wantLen {
				t.Errorf("parseRanges() returned %d ranges, want %d", len(got), tt.wantLen)
			}
		})
	}
}
