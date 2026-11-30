package expression

import (
	"strings"
	"testing"
	"time"
)

func TestDetectDateFormat(t *testing.T) {
	testCases := []struct {
		template string
		format   string
		mode     string
	}{
		// Unchanged
		{"index-YYYY.MM.DD", "2006.01.02", "daily"},
		{"index-YYYY-MM-DD", "2006-01-02", "daily"},
		{"index-YYYY/MM/DD", "2006/01/02", "daily"},
		{"index-YYYYMMDD", "20060102", "daily"},
		{"index-YYYY.MM", "2006.01", "monthly"},
		{"index-YYYY-MM", "2006-01", "monthly"},
		{"index-YYYY/MM", "2006/01", "monthly"},
		{"index-YYYYMM", "200601", "monthly"},
		{"index-YYYY", "2006", "yearly"},
		// Hourly templates were taken for daily ones
		{"index-YYYYMMDDHH", "2006010215", "hourly"},
		{"index-YYYY-MM-DD-HH", "2006-01-02-15", "hourly"},
	}
	for _, tc := range testCases {
		format, mode, err := detectDateFormat(tc.template)
		if err != nil || format != tc.format || mode != tc.mode {
			t.Errorf("%s: got %q %q (%v), want %q %q", tc.template, format, mode, err, tc.format, tc.mode)
		}
	}
	if _, _, err := detectDateFormat("index-MM"); err == nil {
		t.Error("a template without year must fail")
	}
}

// expectedIndexes lists the index names from now+from to now+to steps, computed the way the function documents
func expectedIndexes(prefix string, layout string, steps []time.Time) string {
	names := make([]string, 0, len(steps))
	for _, step := range steps {
		names = append(names, prefix+"-"+step.Format(layout))
	}
	return strings.Join(names, ",")
}

func TestGenerateTimeRangeIndexes(t *testing.T) {
	// Retried once when the clock crosses an hour while the test runs
	for attempt := 0; attempt < 2; attempt++ {
		now := time.Now()
		testCases := []struct {
			template string
			offset   interface{}
			expected string
		}{
			{"index-YYYY.MM.DD", -1.0, expectedIndexes("index", "2006.01.02", []time.Time{now.AddDate(0, 0, -1), now})},
			{"index-YYYY.MM.DD", 1.0, expectedIndexes("index", "2006.01.02", []time.Time{now, now.AddDate(0, 0, 1)})},
			{"index-YYYY.MM", -2.0, expectedIndexes("index", "2006.01", []time.Time{now.AddDate(0, -2, 0), now.AddDate(0, -1, 0), now})},
			{"index-YYYYMM", nil, expectedIndexes("index", "200601", []time.Time{now})},
			{"index-YYYY", -1.0, expectedIndexes("index", "2006", []time.Time{now.AddDate(-1, 0, 0), now})},
			{"index-YYYYMMDDHH", -2.0, expectedIndexes("index", "2006010215", []time.Time{now.Add(-2 * time.Hour), now.Add(-time.Hour), now})},
			{"index-YYYY-MM-DD-HH", 1.0, expectedIndexes("index", "2006-01-02-15", []time.Time{now, now.Add(time.Hour)})},
		}

		failed := false
		for _, tc := range testCases {
			args := []interface{}{tc.template}
			if tc.offset != nil {
				args = append(args, tc.offset)
			}
			got, err := generateTimeRangeIndexes(args...)
			if err != nil || got != tc.expected {
				failed = true
				if attempt == 1 {
					t.Errorf("%s %v: got %q (%v), want %q", tc.template, tc.offset, got, err, tc.expected)
				}
			}
		}
		if !failed || time.Now().Hour() == now.Hour() {
			if failed && attempt == 0 {
				continue
			}
			return
		}
	}
}
