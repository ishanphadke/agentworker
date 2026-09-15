package scheduler

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Cron is a five-field cron expression: minute, hour, day of month, month
// and day of week. A field is *, a number, a range a-b, either of those
// with a /step, or a comma-separated list of those. Numbers only: names
// for months and days are not read, and neither are the @daily
// shorthands, so an expression that means something reads the same way
// here as in a crontab and one that would not is refused. Day of month
// and day of week combine the way Vixie cron combines them: a field that
// begins with *, so * or */n, is the unrestricted one, and when both are
// restricted a day matching either fires, where otherwise a day has to
// satisfy both. Times are read in the location of the time Next is asked
// about, which for the daemon is the machine's.
//
// A clock set forward or back is handled the way Vixie cron handles it.
// An expression whose minute or hour field begins with * names moments on
// the running clock and is read off it: it fires at every minute the
// clock shows that matches, so an hourly job fires once a real hour
// through either change, twice in an hour the clock repeats and not at
// all for the minutes it skips. An expression with both fields fixed
// names a time of day and fires once a day: at the first showing of that
// time when the clock repeats it, and at the first instant after the skip
// when the clock skips it, so a nightly job is not silently dropped for a
// night.
type Cron struct {
	expr                          string
	minute, hour, dom, month, dow fieldSet
	anyDom, anyDow                bool

	// wild says the expression is read off the running clock rather
	// than naming a time of day: its minute or hour field begins with *.
	wild bool
}

// fieldSet holds which values of one field match, one bit per value. The
// widest field, minute, needs 60.
type fieldSet uint64

func (f fieldSet) has(v int) bool { return f&(1<<uint(v)) != 0 }

// cronField is one position in the expression and the values it may take.
type cronField struct {
	name     string
	min, max int
}

var cronFields = [5]cronField{
	{"minute", 0, 59},
	{"hour", 0, 23},
	{"day of month", 1, 31},
	{"month", 1, 12},
	{"day of week", 0, 7},
}

// ParseCron reads a five-field expression. It refuses anything it does
// not read exactly, since a schedule that fires at the wrong time is
// worse than one that is refused up front.
func ParseCron(expr string) (Cron, error) {
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return Cron{}, fmt.Errorf("cron %q has %d fields, want 5: minute hour day-of-month month day-of-week", expr, len(fields))
	}
	c := Cron{expr: strings.Join(fields, " ")}
	var sets [5]fieldSet
	var stars [5]bool
	for i, f := range fields {
		set, star, err := parseCronField(f, cronFields[i])
		if err != nil {
			return Cron{}, fmt.Errorf("cron %q: %w", expr, err)
		}
		sets[i], stars[i] = set, star
	}
	c.minute, c.hour, c.dom, c.month, c.dow = sets[0], sets[1], sets[2], sets[3], sets[4]
	c.anyDom, c.anyDow = stars[2], stars[4]
	c.wild = stars[0] || stars[1]
	// Both 0 and 7 mean Sunday, so a match on either is a match on
	// Sunday.
	if c.dow.has(7) {
		c.dow |= 1
	}
	return c, nil
}

// parseCronField reads one field into the values it matches, and says
// whether it begins with *, which is Vixie's star: */2 restricts the
// values as much as 1-31/2 does, and is still the field the day rule
// treats as unrestricted.
func parseCronField(spec string, f cronField) (fieldSet, bool, error) {
	if spec == "*" {
		return rangeSet(f.min, f.max, 1), true, nil
	}
	star := strings.HasPrefix(spec, "*")
	var set fieldSet
	for _, term := range strings.Split(spec, ",") {
		lo, hi, step := f.min, f.max, 1
		body, stepText, hasStep := strings.Cut(term, "/")
		if hasStep {
			n, err := strconv.Atoi(stepText)
			if err != nil || n <= 0 {
				return 0, false, fmt.Errorf("%s %q: step %q is not a positive number", f.name, term, stepText)
			}
			step = n
		}
		if body != "*" {
			loText, hiText, isRange := strings.Cut(body, "-")
			var err error
			if lo, err = cronNumber(loText, f); err != nil {
				return 0, false, fmt.Errorf("%s %q: %w", f.name, term, err)
			}
			hi = lo
			if isRange {
				if hi, err = cronNumber(hiText, f); err != nil {
					return 0, false, fmt.Errorf("%s %q: %w", f.name, term, err)
				}
				if hi < lo {
					return 0, false, fmt.Errorf("%s %q: range runs backwards", f.name, term)
				}
			} else if hasStep {
				// "5/10" is Vixie's shorthand for 5 to the field's end.
				hi = f.max
			}
		} else if !hasStep {
			return 0, false, fmt.Errorf("%s %q: * in a list matches everything, so the rest of the list says nothing", f.name, spec)
		}
		set |= rangeSet(lo, hi, step)
	}
	return set, star, nil
}

func cronNumber(text string, f cronField) (int, error) {
	n, err := strconv.Atoi(text)
	if err != nil {
		return 0, fmt.Errorf("%q is not a number", text)
	}
	if n < f.min || n > f.max {
		return 0, fmt.Errorf("%d is outside %d-%d", n, f.min, f.max)
	}
	return n, nil
}

func rangeSet(lo, hi, step int) fieldSet {
	var set fieldSet
	for v := lo; v <= hi; v += step {
		set |= 1 << uint(v)
	}
	return set
}

// Next returns the first minute strictly after t that the expression
// matches, in t's location. It walks the calendar rather than the clock:
// the reading, the date and time of day a clock in t's location shows,
// is stepped by the largest unit that does not match, so a job for the
// first of the month is found in a handful of steps rather than by
// walking every minute, and each reading that matches is then placed on
// the clock by instants, which is where a clock set forward or back is
// dealt with. The reading is kept as a UTC time so that stepping it is
// plain calendar arithmetic: UTC has no transitions, so time.Date in it
// lands where it was asked to, where in a location with transitions it
// lands on one side or the other of a skipped hour, and stepping from
// there looped forever.
//
// The answer is the earliest instant after t among the readings, which
// is not the first matching reading's next instant: in an hour the clock
// repeats, the first showing of 01:15 comes before the second showing of
// 01:00. So a candidate is kept and bettered until a reading is first
// shown no earlier than it, since every reading after that one is first
// shown later still and nothing can beat it. The walk starts at walkFrom
// rather than at t's own reading, since from inside the first pass of a
// repeated hour the readings already shown are shown again after t.
//
// An expression that matches no date in the nine years after t returns
// the zero time. Nine because the twenty-ninth of February comes round
// after eight when the century year between is not a leap year; the
// thirty-first of February never comes, which ParseSchedule refuses
// before such a job is scheduled, and a job whose next firing is out of
// reach all the same, such as a leap day on a Sunday, the Scheduler
// leaves idle.
func (c Cron) Next(t time.Time) time.Time {
	loc := t.Location()
	wall := walkFrom(t)
	limit := wall.AddDate(9, 0, 0)
	var best time.Time
	for wall.Before(limit) {
		switch {
		case !c.month.has(int(wall.Month())):
			wall = time.Date(wall.Year(), wall.Month()+1, 1, 0, 0, 0, 0, time.UTC)
		case !c.dayMatches(wall):
			wall = time.Date(wall.Year(), wall.Month(), wall.Day()+1, 0, 0, 0, 0, time.UTC)
		case !c.hour.has(wall.Hour()):
			wall = time.Date(wall.Year(), wall.Month(), wall.Day(), wall.Hour()+1, 0, 0, 0, time.UTC)
		case !c.minute.has(wall.Minute()):
			wall = wall.Add(time.Minute)
		default:
			at := c.instants(wall, loc)
			for _, a := range at {
				if a.After(t) && (best.IsZero() || a.Before(best)) {
					best = a
				}
			}
			if len(at) > 0 && !best.IsZero() && !at[0].Before(best) {
				return best
			}
			wall = wall.Add(time.Minute)
		}
	}
	return best
}

// reading is the date and time of day t's clock shows, to the minute, as
// a UTC time: the wall clock detached from the instant.
func reading(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), 0, 0, time.UTC)
}

// walkFrom is the reading Next starts walking from. Ordinarily t's own,
// since every reading after it is first shown after t. Inside the first
// pass of a stretch the clock is about to repeat, the readings shown
// since the stretch began are shown again after t, so the walk starts at
// the first of them: the reading the clock shows the moment it is set
// back, which comes before t's own reading only then.
func walkFrom(t time.Time) time.Time {
	wall := reading(t)
	if _, end := t.ZoneBounds(); !end.IsZero() {
		if repeated := reading(end); repeated.Before(wall) {
			return repeated
		}
	}
	return wall
}

// instants places a matching reading on loc's clock: the instants at
// which the expression fires for it, earliest first. Ordinarily one. A
// reading in an hour the clock repeats has two showings, and an
// expression read off the running clock fires at both while a time of
// day fires at the first. A reading in an hour the clock skipped has
// none: an expression read off the running clock was never shown those
// minutes, and a time of day fires once at the first instant after the
// skip, the way Vixie cron runs the jobs a clock set forward jumped over.
func (c Cron) instants(wall time.Time, loc *time.Location) []time.Time {
	at := showings(wall, loc)
	switch {
	case c.wild:
		return at
	case len(at) == 0:
		return []time.Time{afterSkip(wall, loc)}
	default:
		return at[:1]
	}
}

// showings returns every instant at which loc's clock reads wall,
// earliest first: one ordinarily, two in an hour the clock was set back
// over, none in an hour it was set forward over. time.Date gives one
// instant with that reading when there is one, without saying which; the
// same reading under a neighbouring zone's offset is the other showing
// when that instant falls inside the neighbouring zone.
func showings(wall time.Time, loc *time.Location) []time.Time {
	inst := time.Date(wall.Year(), wall.Month(), wall.Day(), wall.Hour(), wall.Minute(), 0, 0, loc)
	if !reading(inst).Equal(wall) {
		return nil
	}
	_, offset := inst.Zone()
	start, end := inst.ZoneBounds()
	var at []time.Time
	if !start.IsZero() {
		_, before := start.Add(-time.Nanosecond).Zone()
		if earlier := inst.Add(time.Duration(offset-before) * time.Second); earlier.Before(start) && reading(earlier).Equal(wall) {
			at = append(at, earlier)
		}
	}
	at = append(at, inst)
	if !end.IsZero() {
		_, after := end.Zone()
		if later := inst.Add(time.Duration(offset-after) * time.Second); !later.Before(end) && reading(later).Equal(wall) {
			at = append(at, later)
		}
	}
	return at
}

// afterSkip is the first instant after the skip that swallowed wall, a
// reading loc's clock never shows. time.Date lands such a reading on one
// side of the skip or the other, and the skip is the bound of the zone
// it landed in: the end of that zone when it landed before, the start
// when it landed after.
func afterSkip(wall time.Time, loc *time.Location) time.Time {
	inst := time.Date(wall.Year(), wall.Month(), wall.Day(), wall.Hour(), wall.Minute(), 0, 0, loc)
	start, end := inst.ZoneBounds()
	if reading(inst).Before(wall) {
		return end
	}
	return start
}

// dayMatches applies the Vixie rule, in Vixie's own form: two restricted
// fields fire on a day either one names, and otherwise a day has to be
// in both, which for a bare * it always is and for a */n it is not.
func (c Cron) dayMatches(t time.Time) bool {
	dom := c.dom.has(t.Day())
	dow := c.dow.has(int(t.Weekday()))
	if c.anyDom || c.anyDow {
		return dom && dow
	}
	return dom || dow
}

// First is Next: a cron expression names moments, and a job that has
// never fired fires at the next one rather than now.
func (c Cron) First(now time.Time) time.Time { return c.Next(now) }

func (c Cron) String() string { return "cron " + c.expr }
