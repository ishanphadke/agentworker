package scheduler

import (
	"strings"
	"testing"
	"time"
)

// at builds a UTC time on 2026-09-15, a Tuesday, the fixed day every
// cron assertion counts from.
func at(hour, minute int) time.Time {
	return time.Date(2026, time.September, 15, hour, minute, 0, 0, time.UTC)
}

func TestCronNext(t *testing.T) {
	tests := []struct {
		name  string
		expr  string
		after time.Time
		want  time.Time
	}{
		{"later today", "0 7 * * *", at(6, 59), at(7, 0)},
		{"tomorrow once past", "0 7 * * *", at(9, 0), at(7, 0).AddDate(0, 0, 1)},
		{"strictly after: on the minute", "0 7 * * *", at(7, 0), at(7, 0).AddDate(0, 0, 1)},
		{"strictly after: seconds into the minute", "0 7 * * *", at(7, 0).Add(30 * time.Second), at(7, 0).AddDate(0, 0, 1)},
		{"every fifteen minutes", "*/15 * * * *", at(9, 7), at(9, 15)},
		{"a list", "0 9,17 * * *", at(9, 0), at(17, 0)},
		{"a range", "30 9-11 * * *", at(10, 31), at(11, 30)},
		{"a stepped range", "0 8-18/5 * * *", at(13, 1), at(18, 0)},
		{"first of the month", "0 0 1 * *", at(12, 0), time.Date(2026, time.October, 1, 0, 0, 0, 0, time.UTC)},
		{"next monday", "0 9 * * 1", at(12, 0), time.Date(2026, time.September, 21, 9, 0, 0, 0, time.UTC)},
		{"sunday as seven", "0 9 * * 7", at(12, 0), time.Date(2026, time.September, 20, 9, 0, 0, 0, time.UTC)},
		{"sunday as zero", "0 9 * * 0", at(12, 0), time.Date(2026, time.September, 20, 9, 0, 0, 0, time.UTC)},
		{"month restricted", "0 0 1 1 *", at(12, 0), time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC)},
		// Both day fields restricted fire on a day either names: the next
		// Monday comes before the fifteenth of October.
		{"day of month or day of week", "0 0 15 * 1", at(0, 0), time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC)},
		{"day of month alone", "0 0 15 * *", at(0, 0), time.Date(2026, time.October, 15, 0, 0, 0, 0, time.UTC)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := ParseCron(tt.expr)
			if err != nil {
				t.Fatalf("ParseCron(%q): %v", tt.expr, err)
			}
			got := c.Next(tt.after)
			if !got.Equal(tt.want) {
				t.Errorf("Next(%v) = %v, want %v", tt.after, got, tt.want)
			}
		})
	}
}

// A job that has never fired takes the next moment its expression names,
// not now.
func TestCronFirstIsTheNextMoment(t *testing.T) {
	c, err := ParseCron("0 7 * * *")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := c.First(at(9, 0)), at(7, 0).AddDate(0, 0, 1); !got.Equal(want) {
		t.Errorf("First = %v, want %v", got, want)
	}
}

// The answer is in the location of the time asked about, since seven in
// the morning means seven where the machine is.
func TestCronNextKeepsTheLocation(t *testing.T) {
	loc := time.FixedZone("plus-five-thirty", 5*3600+1800)
	c, err := ParseCron("0 7 * * *")
	if err != nil {
		t.Fatal(err)
	}
	after := time.Date(2026, time.September, 15, 9, 0, 0, 0, loc)
	got := c.Next(after)
	want := time.Date(2026, time.September, 16, 7, 0, 0, 0, loc)
	if !got.Equal(want) || got.Location() != loc {
		t.Errorf("Next = %v (%v), want %v in the same zone", got, got.Location(), want)
	}
}

// A date that never comes answers the zero time rather than looping.
func TestCronNextGivesUpOnADateThatNeverComes(t *testing.T) {
	c, err := ParseCron("0 0 31 2 *")
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Next(at(0, 0)); !got.IsZero() {
		t.Errorf("Next = %v for the thirty-first of February, want the zero time", got)
	}
}

func TestParseCronRefusesWhatItDoesNotRead(t *testing.T) {
	tests := []struct {
		expr string
		want string
	}{
		{"0 7 * *", "has 4 fields"},
		{"0 7 * * * *", "has 6 fields"},
		{"60 * * * *", "outside 0-59"},
		{"0 24 * * *", "outside 0-23"},
		{"0 0 0 * *", "outside 1-31"},
		{"0 0 * 13 *", "outside 1-12"},
		{"0 0 * * 8", "outside 0-7"},
		{"0 0 * * mon", "is not a number"},
		{"@daily", "has 1 fields"},
		{"10-5 * * * *", "runs backwards"},
		{"*/0 * * * *", "not a positive number"},
		{"*/x * * * *", "not a positive number"},
		{"*,5 * * * *", "matches everything"},
		{"", "has 0 fields"},
	}
	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			_, err := ParseCron(tt.expr)
			if err == nil {
				t.Fatalf("ParseCron(%q) accepted it", tt.expr)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %q, want it to say %q", err, tt.want)
			}
		})
	}
}

// String is the expression as written, for the log, with the trigger's
// kind in front.
func TestCronString(t *testing.T) {
	c, err := ParseCron("0   7 * * *")
	if err != nil {
		t.Fatal(err)
	}
	if got := c.String(); got != "cron 0 7 * * *" {
		t.Errorf("String = %q", got)
	}
	if got := (Interval{Every: 90 * time.Minute}).String(); got != "every 1h30m0s" {
		t.Errorf("Interval String = %q", got)
	}
}
