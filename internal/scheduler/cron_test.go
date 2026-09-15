package scheduler

import (
	"strings"
	"testing"
	"time"
	_ "time/tzdata"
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

// Daylight saving. The tests import time/tzdata so the named zones exist
// on any machine. New York sets its clock forward on 2026-03-08, 02:00
// EST becoming 03:00 EDT, and back on 2026-11-01, 02:00 EDT becoming
// 01:00 EST. Berlin is the same shape east of UTC, where time.Date lands
// a skipped reading on the other side of the skip. Havana skips midnight.

func zone(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Fatal(err)
	}
	return loc
}

// nextWithin is Next with a deadline: stepping that loops forever inside
// a skipped hour must fail a test rather than hang it.
func nextWithin(t *testing.T, c Cron, after time.Time) time.Time {
	t.Helper()
	got := make(chan time.Time, 1)
	go func() { got <- c.Next(after) }()
	select {
	case next := <-got:
		return next
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: Next(%v) did not return within 5s", c, after)
		return time.Time{}
	}
}

func checkNext(t *testing.T, expr string, after, want time.Time) {
	t.Helper()
	c, err := ParseCron(expr)
	if err != nil {
		t.Fatalf("ParseCron(%q): %v", expr, err)
	}
	got := nextWithin(t, c, after)
	if !got.Equal(want) || got.Location() != after.Location() {
		t.Errorf("%s: Next(%v) = %v, want %v", c, after, got, want)
	}
	if !got.After(after) {
		t.Errorf("%s: Next(%v) = %v is not strictly after its input", c, after, got)
	}
}

func TestCronNextThroughAClockSetForward(t *testing.T) {
	ny := zone(t, "America/New_York")
	berlin := zone(t, "Europe/Berlin")
	havana := zone(t, "America/Havana")
	march := func(loc *time.Location, day, hour, minute int) time.Time {
		return time.Date(2026, time.March, day, hour, minute, 0, 0, loc)
	}
	tests := []struct {
		name        string
		expr        string
		after, want time.Time
	}{
		// A time of day the clock skipped fires once, at the first instant
		// after the skip, and then at its own time the next day.
		{"skipped hour", "0 2 * * *", march(ny, 7, 2, 0), march(ny, 8, 3, 0)},
		{"skipped hour fires once", "0 2 * * *", march(ny, 8, 3, 0), march(ny, 9, 2, 0)},
		{"skipped half hour", "30 2 * * *", march(ny, 7, 2, 30), march(ny, 8, 3, 0)},
		{"skipped half hour fires once", "30 2 * * *", march(ny, 8, 3, 0), march(ny, 9, 2, 30)},
		{"the hour after the skip is its own", "0 3 * * *", march(ny, 7, 3, 0), march(ny, 8, 3, 0)},
		{"from inside the hour before the skip", "0 2 * * *", march(ny, 8, 1, 30), march(ny, 8, 3, 0)},
		// The daemon's case: a daily job fired the morning before walks
		// through the skip to the next morning.
		{"daily job fired the day before", "0 7 * * *", march(ny, 7, 7, 0), march(ny, 8, 7, 0)},
		// A wildcard hour is read off the running clock: one real hour
		// after 01:00 EST the clock reads 03:00 EDT, and the minutes it
		// skipped are not owed.
		{"hourly across the skip", "0 * * * *", march(ny, 8, 1, 0), march(ny, 8, 3, 0)},
		{"half past hourly across the skip", "30 * * * *", march(ny, 8, 1, 30), march(ny, 8, 3, 30)},
		// East of UTC.
		{"berlin skipped half hour", "30 2 * * *", march(berlin, 28, 2, 30), march(berlin, 29, 3, 0)},
		// A skipped midnight is where the day and month steps land.
		{"skipped midnight", "0 0 * * *", march(havana, 7, 0, 0), march(havana, 8, 1, 0)},
		{"hourly across a skipped midnight", "0 * * * *", march(havana, 7, 23, 0), march(havana, 8, 1, 0)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { checkNext(t, tt.expr, tt.after, tt.want) })
	}
}

func TestCronNextThroughAClockSetBack(t *testing.T) {
	ny := zone(t, "America/New_York")
	berlin := zone(t, "Europe/Berlin")
	// New York's 01:00 to 01:59 on 2026-11-01 happens twice, so readings
	// are built from UTC to say which showing is meant: 01:30 EDT is
	// 05:30Z and 01:30 EST is 06:30Z.
	nov1 := func(hourUTC, minute int) time.Time {
		return time.Date(2026, time.November, 1, hourUTC, minute, 0, 0, time.UTC).In(ny)
	}
	nov2 := time.Date(2026, time.November, 2, 1, 30, 0, 0, ny)
	oct25 := func(hourUTC, minute int) time.Time {
		return time.Date(2026, time.October, 25, hourUTC, minute, 0, 0, time.UTC).In(berlin)
	}
	tests := []struct {
		name        string
		expr        string
		after, want time.Time
	}{
		// A time of day fires at its first showing and not its second.
		{"first showing", "30 1 * * *", nov1(4, 0), nov1(5, 30)},
		{"not the second showing", "30 1 * * *", nov1(5, 30), nov2},
		{"nor from inside the repeated hour", "30 1 * * *", nov1(6, 20), nov2},
		// A wildcard hour is read off the running clock: once an hour,
		// which in the repeated hour is twice.
		{"hourly, first showing", "0 * * * *", nov1(5, 0), nov1(6, 0)},
		{"hourly, second showing", "0 * * * *", nov1(6, 0), nov1(7, 0)},
		// East of UTC time.Date picks the second showing; the first is
		// still the answer.
		{"berlin first showing", "30 2 * * *", oct25(0, 0), oct25(0, 30)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { checkNext(t, tt.expr, tt.after, tt.want) })
	}
}

// Next is strictly after its input, always. A trigger that answers its
// own input is fired by the scheduler on every tick for as long as the
// answer stands, which the old stepping did for a wildcard hour through
// the whole hour before a skip. Every expression is asked from on the
// minute, from seconds into it, from either side of both of New York's
// transitions and from inside its repeated hour, and then twice more
// from its own answer.
func TestCronNextIsStrictlyAfterItsInput(t *testing.T) {
	ny := zone(t, "America/New_York")
	inputs := []time.Time{
		at(7, 0),
		at(7, 0).Add(30 * time.Second),
		at(23, 59),
		time.Date(2026, time.March, 8, 1, 0, 0, 0, ny),
		time.Date(2026, time.March, 8, 1, 59, 0, 0, ny),
		time.Date(2026, time.March, 8, 3, 0, 0, 0, ny),
		time.Date(2026, time.November, 1, 5, 0, 0, 0, time.UTC).In(ny),
		time.Date(2026, time.November, 1, 6, 0, 0, 0, time.UTC).In(ny),
		time.Date(2026, time.November, 1, 6, 59, 0, 0, time.UTC).In(ny),
	}
	for _, expr := range []string{"0 * * * *", "30 * * * *", "* * * * *", "*/15 * * * *", "0 2 * * *", "30 1 * * *", "0 7 * * *", "0 0 1 * *"} {
		c := mustCron(t, expr)
		for _, in := range inputs {
			from := in
			for i := 0; i < 3; i++ {
				got := nextWithin(t, c, from)
				if !got.After(from) {
					t.Errorf("%s: Next(%v) = %v, want strictly after", c, from, got)
					break
				}
				from = got
			}
		}
	}
}

// A day field that begins with * is Vixie's star whatever follows it:
// "*/2" in the day of month leaves that field the unrestricted one, so a
// day has to satisfy both fields rather than either. From Tuesday
// 2026-09-15, "0 0 */2 * 1" is the next Monday with an odd date, the
// twenty-first, not Thursday the seventeenth, and from there the fifth of
// October, since the twenty-eighth is even. The same for a stepped day
// of week against a fixed day of month.
func TestCronAStepOverADayFieldIsStillAStar(t *testing.T) {
	tests := []struct {
		name  string
		expr  string
		after time.Time
		want  time.Time
	}{
		{"stepped day of month", "0 0 */2 * 1", at(0, 0), time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC)},
		{"stepped day of month, even monday skipped", "0 0 */2 * 1", time.Date(2026, time.September, 21, 0, 0, 0, 0, time.UTC), time.Date(2026, time.October, 5, 0, 0, 0, 0, time.UTC)},
		{"stepped day of week", "0 0 15 * */2", at(0, 0), time.Date(2026, time.October, 15, 0, 0, 0, 0, time.UTC)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := mustCron(t, tt.expr)
			if got := c.Next(tt.after); !got.Equal(tt.want) {
				t.Errorf("%s: Next(%v) = %v, want %v", c, tt.after, got, tt.want)
			}
		})
	}
}
