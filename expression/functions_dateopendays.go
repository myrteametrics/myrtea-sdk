package expression

import (
	"fmt"
	"time"

	"github.com/myrteametrics/myrtea-sdk/v5/calendar"
)

// delayInOpenDays returns the duration between two date in open days/time
// Usage: <date1> <date2> [calendar_name]
func delayInOpenDays(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 2 && len(arguments) != 3 {
		return nil, fmt.Errorf("delayInOpenDays() expects exactly 2 or 3 string argument")
	}

	c, err := openDaysCalendar("delayInOpenDays", arguments)
	if err != nil {
		return nil, err
	}

	s1, ok1 := arguments[0].(string)
	s2, ok2 := arguments[1].(string)
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("delayInOpenDays() expects exactly 2 string argument")
	}

	t1, _, err := parseDateAllFormat(s1)
	if err != nil {
		return nil, fmt.Errorf("delayInOpenDays() %s", err.Error())
	}
	t2, _, err := parseDateAllFormat(s2)
	if err != nil {
		return nil, fmt.Errorf("delayInOpenDays() %s", err.Error())
	}
	if t1.IsZero() || t2.IsZero() {
		return nil, fmt.Errorf("delayInOpenDays() at least one date is empty")
	}
	return c.Sub(t1, t2).Nanoseconds() / 1e6, nil
}

// addDurationOpenDays adds a duration in "open days/time" to a specific date
// Usage: <date> <duration> [calendar_name]
func addDurationOpenDays(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 2 && len(arguments) != 3 {
		return nil, fmt.Errorf("addDurationOpenDays() expects exactly 2 or 3 string argument")
	}

	c, err := openDaysCalendar("addDurationOpenDays", arguments)
	if err != nil {
		return nil, err
	}

	s1, ok1 := arguments[0].(string)
	s2, ok2 := arguments[1].(string)
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("addDurationOpenDays() expects exactly 2 string argument")
	}

	d, err := time.ParseDuration(s2)
	if err != nil {
		return nil, fmt.Errorf("addDurationOpenDays() %s", err.Error())
	}
	t, _, err := parseDateAllFormat(s1)
	if err != nil {
		return nil, fmt.Errorf("addDurationOpenDays() %s", err.Error())
	}
	return formatDateWithZone(c.Add(t, d)), nil
}

// openDaysCalendar returns the calendar named by the optional third argument, or the default calendar
func openDaysCalendar(function string, arguments []interface{}) (calendar.Calendar, error) {
	if len(arguments) < 3 {
		return calendar.GetDefaultCalendar(), nil
	}
	name, ok := arguments[2].(string)
	if !ok {
		return nil, fmt.Errorf("%s() expects a calendar name as third argument, got %T", function, arguments[2])
	}
	c, found := calendar.GetCalendar(name)
	if !found {
		return nil, fmt.Errorf("Calend %s not found", name)
	}
	return c, nil
}
