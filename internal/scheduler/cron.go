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
// is exactly * is unrestricted, and when both are restricted a day
// matching either fires. Times are read in the location of the time Next
// is asked about, which for the daemon is the machine's.
type Cron struct {
	expr                          string
	minute, hour, dom, month, dow fieldSet
	anyDom, anyDow                bool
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
	// Both 0 and 7 mean Sunday, so a match on either is a match on
	// Sunday.
	if c.dow.has(7) {
		c.dow |= 1
	}
	return c, nil
}

// parseCronField reads one field into the values it matches, and says
// whether it was the bare * that leaves the field unrestricted.
func parseCronField(spec string, f cronField) (fieldSet, bool, error) {
	if spec == "*" {
		return rangeSet(f.min, f.max, 1), true, nil
	}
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
	return set, false, nil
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
// matches, in t's location. It steps by the largest unit that does not
// match, so a job for the first of the month is found in a handful of
// steps rather than by walking every minute. An expression that matches
// no date in the five years after t, such as the thirty-first of
// February, returns the zero time, which ParseSchedule refuses before
// such a job is ever scheduled.
func (c Cron) Next(t time.Time) time.Time {
	loc := t.Location()
	limit := t.AddDate(5, 0, 0)
	next := t.Truncate(time.Minute).Add(time.Minute)
	for next.Before(limit) {
		switch {
		case !c.month.has(int(next.Month())):
			next = time.Date(next.Year(), next.Month()+1, 1, 0, 0, 0, 0, loc)
		case !c.dayMatches(next):
			next = time.Date(next.Year(), next.Month(), next.Day()+1, 0, 0, 0, 0, loc)
		case !c.hour.has(next.Hour()):
			next = time.Date(next.Year(), next.Month(), next.Day(), next.Hour()+1, 0, 0, 0, loc)
		case !c.minute.has(next.Minute()):
			next = time.Date(next.Year(), next.Month(), next.Day(), next.Hour(), next.Minute()+1, 0, 0, loc)
		default:
			return next
		}
	}
	return time.Time{}
}

// dayMatches applies the Vixie rule: an unrestricted field defers to the
// other, and two restricted fields fire on a day either one names.
func (c Cron) dayMatches(t time.Time) bool {
	dom := c.dom.has(t.Day())
	dow := c.dow.has(int(t.Weekday()))
	switch {
	case c.anyDom && c.anyDow:
		return true
	case c.anyDom:
		return dow
	case c.anyDow:
		return dom
	default:
		return dom || dow
	}
}

// First is Next: a cron expression names moments, and a job that has
// never fired fires at the next one rather than now.
func (c Cron) First(now time.Time) time.Time { return c.Next(now) }

func (c Cron) String() string { return "cron " + c.expr }
