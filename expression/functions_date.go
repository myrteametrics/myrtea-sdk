package expression

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/myrteametrics/myrtea-sdk/v5/utils"
)

// dayOfWeek returns the input date day of week (1 to 7)
// Usage: <date>
func dayOfWeek(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 1 {
		return nil, fmt.Errorf("dayOfWeek() expects exactly one string argument")
	}
	s, ok := arguments[0].(string)
	if !ok {
		return nil, fmt.Errorf("dayOfWeek() expects exactly one string argument")
	}
	t, _, err := parseDateAllFormat(s)
	if err != nil {
		return nil, fmt.Errorf("dayOfWeek() %s", err.Error())
	}
	// One-line math for Monday = 1, Sunday = 7 (instead of 0)
	return ((int(t.Weekday()) + 6) % 7) + 1, nil
}

// day returns the input date in day (day of month)
// Usage: <date>
func day(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 1 {
		return nil, fmt.Errorf("day() expects exactly one string argument")
	}
	s, ok := arguments[0].(string)
	if !ok {
		return nil, fmt.Errorf("day() expects exactly one string argument")
	}
	t, _, err := parseDateAllFormat(s)
	if err != nil {
		return nil, fmt.Errorf("day() %s", err.Error())
	}
	return t.Day(), nil
}

// month returns the input date month
// Usage: <date>
func month(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 1 {
		return nil, fmt.Errorf("month() expects exactly one string argument")
	}
	s, ok := arguments[0].(string)
	if !ok {
		return nil, fmt.Errorf("month() expects exactly one string argument")
	}
	t, _, err := parseDateAllFormat(s)
	if err != nil {
		return nil, fmt.Errorf("month() %s", err.Error())
	}
	return int(t.Month()), nil
}

// year returns the input date year
// Usage: <date>
func year(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 1 {
		return nil, fmt.Errorf("year() expects exactly one string argument")
	}
	s, ok := arguments[0].(string)
	if !ok {
		return nil, fmt.Errorf("year() expects exactly one string argument")
	}
	t, _, err := parseDateAllFormat(s)
	if err != nil {
		return nil, fmt.Errorf("year() %s", err.Error())
	}
	return t.Year(), nil
}

func startOf(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 2 {
		return nil, fmt.Errorf("startOf() expects exactly two string argument")
	}
	s, ok := arguments[0].(string)
	if !ok {
		return nil, fmt.Errorf("startOf() expects exactly two string argument")
	}
	t, _, err := parseDateAllFormat(s)
	if err != nil {
		return nil, fmt.Errorf("startOf() %s", err.Error())
	}

	startOf, ok := arguments[1].(string)
	if !ok {
		return nil, fmt.Errorf("expects exactly two string argument")
	}
	switch startOf {
	case "day":
		return utils.GetBeginningOfDay(t), nil
	case "month":
		return utils.GetBeginningOfMonth(t), nil
	case "year":
		return utils.GetBeginningOfYear(t), nil
	}
	return nil, fmt.Errorf("startOf() expect 'day', 'month' or 'year'")
}

func endOf(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 2 {
		return nil, fmt.Errorf("endOf() expects exactly two string argument")
	}
	s, ok := arguments[0].(string)
	if !ok {
		return nil, fmt.Errorf("endOf() expects exactly two string argument")
	}
	t, _, err := parseDateAllFormat(s)
	if err != nil {
		return nil, fmt.Errorf("endOf() %s", err.Error())
	}

	endOf, ok := arguments[1].(string)
	if !ok {
		return nil, fmt.Errorf("expects exactly two string argument")
	}
	switch endOf {
	case "day":
		return utils.GetEndOfDay(t), nil
	case "month":
		return utils.GetEndOfMonth(t), nil
	case "year":
		return utils.GetEndOfYear(t), nil
	}
	return nil, fmt.Errorf("endOf() expect 'day', 'month' or 'year'")
}

// dateToMillis returns the input date in milliseconds
// Usage: <date>
func dateToMillis(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 1 {
		return nil, fmt.Errorf("dateToMillis() expects exactly one string argument")
	}
	s, ok := arguments[0].(string)
	if !ok {
		return nil, fmt.Errorf("dateToMillis() expects exactly one string argument")
	}
	t, _, err := parseDateAllFormat(s)
	if err != nil {
		return nil, fmt.Errorf("dateToMillis() %s", err.Error())
	}
	return t.UnixNano() / 1e6, nil
}

// delayInDays returns the duration between two date in open days/time
// Usage: <date1> <date2> [calendar_name]
func delayInDays(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 2 {
		return nil, fmt.Errorf("delayInDays() expects exactly 2 string argument")
	}
	s1, ok1 := arguments[0].(string)
	s2, ok2 := arguments[1].(string)
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("delayInDays() expects exactly 2 string argument")
	}

	t1, _, err := parseDateAllFormat(s1)
	if err != nil {
		return nil, fmt.Errorf("delayInDays() %s", err.Error())
	}
	t2, _, err := parseDateAllFormat(s2)
	if err != nil {
		return nil, fmt.Errorf("delayInDays() %s", err.Error())
	}
	if t1.IsZero() || t2.IsZero() {
		return nil, fmt.Errorf("delayInDays() at least one date is empty")
	}
	return t2.Sub(t1).Nanoseconds() / 1e6, nil
}

// addDurationDays adds a duration in "open days/time" to a specific date
// Usage: <date> <duration> [calendar_name]
func addDurationDays(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 2 {
		return nil, fmt.Errorf("addDurationDays() expects exactly 2 string argument")
	}
	s1, ok1 := arguments[0].(string)
	s2, ok2 := arguments[1].(string)
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("addDurationDays() expects exactly 2 string argument")
	}
	d, err := time.ParseDuration(s2)
	if err != nil {
		return nil, fmt.Errorf("addDurationDays() %s", err.Error())
	}
	t, _, err := parseDateAllFormat(s1)
	if err != nil {
		return nil, fmt.Errorf("addDurationDays() %s", err.Error())
	}
	return formatDateWithZone(t.Add(d)), nil
}

func truncateDate(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 2 {
		return nil, fmt.Errorf("truncateDate() expects exactly 2 string argument")
	}
	s1, ok1 := arguments[0].(string)
	s2, ok2 := arguments[1].(string)
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("truncateDate() expects exactly 2 string argument")
	}
	t, _, err := parseDateAllFormat(s1)
	if err != nil {
		return nil, fmt.Errorf("truncateDate() %s", err.Error())
	}
	d, err := time.ParseDuration(s2)
	if err != nil {
		return nil, fmt.Errorf("truncateDate() %s", err.Error())
	}
	// Truncate works on absolute time, so it runs on the wall clock read as UTC:
	// a truncation to "24h" then lands on the midnight of the input offset
	wall := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC).Truncate(d)
	truncated := time.Date(wall.Year(), wall.Month(), wall.Day(), wall.Hour(), wall.Minute(), wall.Second(), wall.Nanosecond(), t.Location())
	return formatDateWithZone(truncated), nil
}

func extractFromDate(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 2 {
		return nil, fmt.Errorf("extractFromDate() expects exactly two string argument <date> <component>")
	}
	s1, ok := arguments[0].(string)
	if !ok {
		return nil, fmt.Errorf("extractFromDate() expects exactly two string argument <date> <component>")
	}
	s2, ok := arguments[1].(string)
	if !ok {
		return nil, fmt.Errorf("extractFromDate() expects exactly two string argument <date> <component>")
	}
	t, _, err := parseDateAllFormat(s1)
	if err != nil {
		return nil, fmt.Errorf("extractFromDate() %s", err.Error())
	}
	switch s2 {
	case "year":
		return t.Year(), nil
	case "month":
		return int(t.Month()), nil
	case "day":
		return t.Day(), nil
	case "dayOfMonth":
		return t.Day(), nil
	case "dayOfWeek":
		// Monday = 1, Sunday = 7, as dayOfWeek()
		return ((int(t.Weekday()) + 6) % 7) + 1, nil
	case "hour":
		return t.Hour(), nil
	case "minute":
		return t.Minute(), nil
	case "second":
		return t.Second(), nil
	}
	return nil, fmt.Errorf("extractFromDate() %s is not a valid component", s2)
}

func formatDate(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 2 {
		return nil, fmt.Errorf("formatDate() expects exactly two string argument <date> <format>")
	}

	s1, ok := arguments[0].(string)
	if !ok {
		return nil, fmt.Errorf("formatDate() expects exactly two string argument <date> <format>")
	}
	s2, ok := arguments[1].(string)
	if !ok {
		return nil, fmt.Errorf("formatDate() expects exactly two string argument <date> <format>")
	}
	t, _, err := parseDateAllFormat(s1)
	if err != nil {
		return nil, fmt.Errorf("extractFromDate() %s", err.Error())
	}

	// if s2 layout is wrong, the format function will output given s2 string as result
	return t.Format(s2), nil
}

// setTimezone states the timezone of a date
// Usage: <date> <timezone> [layout]
//   - timezone: an IANA name ("Europe/Paris", "UTC", ...)
//   - layout: optional Go layout of the result. By default the layout of the input
//     date is kept; when it does not print an offset, the offset is appended to it
//
// A date without offset is taken as the wall clock of the timezone: only the offset
// is added. A date with an offset is converted to the timezone, keeping its instant.
func setTimezone(arguments ...interface{}) (interface{}, error) {
	return applyTimezone("setTimezone", false, arguments...)
}

// convertTimezone expresses a date in another timezone, keeping its instant
// Usage: <date> <timezone> [layout]
//   - timezone: an IANA name ("Europe/Paris", "UTC", ...)
//   - layout: optional Go layout of the result. By default the layout of the input
//     date is kept; when it does not print an offset, the offset is appended to it
//
// A date without offset is read as UTC, as the "now" keyword is on a UTC server.
func convertTimezone(arguments ...interface{}) (interface{}, error) {
	return applyTimezone("convertTimezone", true, arguments...)
}

// applyTimezone implements setTimezone and convertTimezone, which only differ on a
// date without offset: convert reads it as UTC, otherwise its wall clock is kept.
func applyTimezone(name string, convert bool, arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 2 && len(arguments) != 3 {
		return nil, fmt.Errorf("%s() expects 2 or 3 string arguments <date> <timezone> [layout]", name)
	}
	s, ok := arguments[0].(string)
	if !ok {
		return nil, fmt.Errorf("%s() expects 2 or 3 string arguments <date> <timezone> [layout]", name)
	}
	tz, ok := arguments[1].(string)
	if !ok || strings.TrimSpace(tz) == "" {
		return nil, fmt.Errorf("%s() expects a non-empty timezone", name)
	}
	t, layout, err := parseDateAllFormat(s)
	if err != nil {
		return nil, fmt.Errorf("%s() %s", name, err.Error())
	}
	loc, err := time.LoadLocation(strings.TrimSpace(tz))
	if err != nil {
		return nil, fmt.Errorf("%s() %s", name, err.Error())
	}

	if layout == time.RFC3339 {
		// RFC3339 parses fractional seconds but does not print them
		layout = time.RFC3339Nano
	}
	if layoutHasZone(layout) || convert {
		t = t.In(loc)
	} else {
		t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), loc)
	}
	if !layoutHasZone(layout) {
		layout += "Z07:00"
	}

	if len(arguments) == 3 {
		layout, ok = arguments[2].(string)
		if !ok || layout == "" {
			return nil, fmt.Errorf("%s() expects a non-empty layout", name)
		}
	}
	return t.Format(layout), nil
}

func getValueForCurrentDay(arguments ...interface{}) (interface{}, error) {
	if len(arguments) != 3 {
		return nil, fmt.Errorf("getValueForCurrentDay() expects 3 arguments, a list of values, a list of days and a default value")
	}

	values, ok := arguments[0].([]interface{})
	if !ok {
		return nil, fmt.Errorf("getValueForCurrentDay() list of values is not valid")
	}

	keys, ok := arguments[1].([]interface{})
	if !ok {
		return nil, fmt.Errorf("getValueForCurrentDay() list of days is not valid")
	}

	defaultValue := arguments[2]
	if !ok {
		return nil, fmt.Errorf("getValueForCurrentDay() default value is not valid")
	}

	if len(values) != len(keys) {
		return nil, fmt.Errorf("getValueForCurrentDay() list of values and list of days should have the same size")
	}

	// maybe add French ?
	validDayNames := GetValidDayNames()
	result := map[string]interface{}{}

	// check keys
	for i, keyInt := range keys {
		key, valid := keyInt.(string)

		if valid {
			valid = false
			for _, validDay := range validDayNames {
				if key == validDay {
					valid = true
					break
				}
			}
		}

		if !valid {
			return nil, fmt.Errorf("getValueForCurrentDay() key in keys list not valid: \"%s\" (valid are %s)", key, strings.Join(validDayNames, ", "))
		}

		result[strings.ToLower(key)] = values[i]

	}

	currentDay := strings.ToLower(time.Now().Weekday().String())

	if value, ok := result[currentDay]; ok {
		return value, nil
	}

	return defaultValue, nil
}

func getFormattedDuration(duration, inputUnit, format, separator, keepSeparator, printZeroValues interface{}) string {
	durationTyped, err := convertAsFloat(duration)

	if err != nil {
		return fmt.Sprintf("error parsing duration, value given is %v, of type %T", duration, duration)
	}

	inputUnitTyped, ok := inputUnit.(string)
	if !ok {
		return fmt.Sprintf("error parsing inputUnit, type is %T", inputUnit)
	}

	formatTyped, ok := format.(string)
	if !ok {
		return fmt.Sprintf("error parsing format, type is %T", format)
	}

	separatorTyped, ok := separator.(string)
	if !ok {
		return fmt.Sprintf("error parsing separator, type is %T", separator)
	}

	keepSeparatorTyped, err := convertAsBool(keepSeparator)
	if err != nil {
		return fmt.Sprintf("error parsing keepSeparator, type is %T", keepSeparator)
	}
	printZeroValuesTyped, err := convertAsBool(printZeroValues)
	if err != nil {
		return fmt.Sprintf("error parsing printZeroValues, type is %T", printZeroValues)
	}

	return getFormattedDurationTyped(
		durationTyped, inputUnitTyped, formatTyped,
		separatorTyped, keepSeparatorTyped, printZeroValuesTyped,
	)
}

// duration : to convert
// input Unit : ms | s | m | h | d
// format : wanted output for duration
// separator : specify your separator to explicitly set where elements limits are in string
// keepSeparator : if separator should be kept in output
// printZeroValues : during conversion on each required unit in format, if value is 0, it can be kept or not in output string
func getFormattedDurationTyped(duration float64, inputUnit, format, separator string, keepSeparator, printZeroValues bool) string {

	durationMs := asMilliseconds(duration, inputUnit)
	nextIndex := 0

	durationFormatSplited := splitFormat(format, separator)

	durationMs, nextIndex, durationFormatSplited =
		insertCalculatedUnit(durationMs, nextIndex, 1000*60*60*24, durationFormatSplited, format, "{d}", printZeroValues)
	durationMs, nextIndex, durationFormatSplited =
		insertCalculatedUnit(durationMs, nextIndex, 1000*60*60, durationFormatSplited, format, "{h}", printZeroValues)
	durationMs, nextIndex, durationFormatSplited =
		insertCalculatedUnit(durationMs, nextIndex, 1000*60, durationFormatSplited, format, "{m}", printZeroValues)
	durationMs, nextIndex, durationFormatSplited =
		insertCalculatedUnit(durationMs, nextIndex, 1000, durationFormatSplited, format, "{s}", printZeroValues)
	durationMs, nextIndex, durationFormatSplited =
		insertCalculatedUnit(durationMs, nextIndex, 1, durationFormatSplited, format, "{ms}", printZeroValues)

	if keepSeparator {
		return fmt.Sprintf("%v", strings.Join(durationFormatSplited, separator))
	} else {
		return fmt.Sprintf("%v", strings.Join(durationFormatSplited, ""))
	}
}

// Separates date format elements
func splitFormat(format, separator string) []string {
	var durationFormatSplited []string
	if separator == "" {
		// Attempting intelligent separation without a separator
		var isTextAfter = strings.HasPrefix(strings.Trim(format, " "), "{")
		if isTextAfter {
			format = strings.Join(strings.Split(format, "{"), "&separator;{")
		} else {
			format = strings.Join(strings.Split(format, "}"), "}&separator;")
		}
		durationFormatSplited = strings.Split(format, "&separator;")

		if isTextAfter {
			durationFormatSplited = durationFormatSplited[1:]
		}
	} else {
		durationFormatSplited = strings.Split(format, separator)
	}

	return durationFormatSplited
}

// converts the number of milliseconds to another unit using "convertUnit".
// adds the value to "durationFormatSplited" instead of "regex".
// but removes the entry from the array if "printZeroValue" = false
func insertCalculatedUnit(
	durationMs float64,
	nextIndex, convertUnit int,
	durationFormatSplited []string,
	format, regex string,
	printZeroValues bool,
) (float64, int, []string) {
	if strings.Contains(format, regex) {
		unitValue := math.Floor(durationMs / float64(convertUnit))
		if unitValue > 0 || printZeroValues {
			durationFormatSplited[nextIndex] = strings.ReplaceAll(durationFormatSplited[nextIndex], regex, strconv.Itoa(int(unitValue)))
			durationMs -= unitValue * float64(convertUnit)
			nextIndex++
		} else {
			durationFormatSplited = append(durationFormatSplited[:nextIndex], durationFormatSplited[nextIndex+1:]...)
		}
	}

	return durationMs, nextIndex, durationFormatSplited
}

// Converts a duration into milliseconds
func asMilliseconds(duration float64, inputUnit string) float64 {
	switch inputUnit {
	case "ms":
		return duration
	case "s":
		return duration * 1000
	case "m":
		return asMilliseconds(duration*60, "s")
	case "h":
		return asMilliseconds(duration*60, "m")
	case "d":
		return asMilliseconds(duration*24, "h")
	default:
		return 0
	}
}

// once_today_at_hour(nowUTC, send_time, tzOrAuto) -> bool
//
// Args (all strings):
//   - nowUTC:    UTC timestamp, e.g. "2025-09-03T10:15:00Z"
//   - send_time: HMS-only French-style time (strict):
//     "23h", "23h30m", "23h30m30s"
//     Precision is inferred:
//   - "HHh"         -> match hour exactly (HH must match)
//   - "HHhMMm"      -> match minute exactly (HH:MM must match)
//   - "HHhMMmSSs"   -> match second exactly (HH:MM:SS must match)
//   - tzOrAuto:  "auto" (Europe/Paris if available, else manual DST)
//     OR a UTC offset for local time like "2h", "+2h", "1h", "+1h", "-3h"
//     Meaning: local_time = UTC + tz
//
// Behavior:
//   - Computes today's *local* target instant from send_time using tzOrAuto,
//     converts to UTC, then compares components according to inferred precision:
//   - hour precision   -> nowUTC.Hour   == targetUTC.Hour
//   - minute precision -> nowUTC.Hour:Minute   == targetUTC.Hour:Minute
//   - second precision -> nowUTC.Hour:Minute:Second == targetUTC.Hour:Minute:Second
func onceTodayAtHour(args ...interface{}) (interface{}, error) {
	if len(args) != 3 {
		return nil, fmt.Errorf("once_today_at_hour() expects 3 string args: nowUTC, send_time, tzOrAuto")
	}
	nowStr, ok1 := args[0].(string)
	sendTimeStr, ok2 := args[1].(string)
	tzSpec, ok3 := args[2].(string)
	if !ok1 || !ok2 || !ok3 {
		return nil, fmt.Errorf("once_today_at_hour() expects 3 string args")
	}

	nowUTC, _, err := parseDateAllFormat(nowStr)
	if err != nil {
		return nil, fmt.Errorf("once_today_at_hour() invalid nowUTC: %v", err)
	}
	nowUTC = nowUTC.UTC()

	startUTC := time.Date(nowUTC.Year(), nowUTC.Month(), nowUTC.Day(), 0, 0, 0, 0, time.UTC)

	// Parse "HHh[MMm[SSs]]" and infer precision
	h, m, s, prec, err := parseHMSStrict(sendTimeStr)
	if err != nil {
		return nil, fmt.Errorf("once_today_at_hour() %v", err)
	}

	// Build today's target in UTC using tz semantics: local = UTC + tz  =>  UTC = local - tz
	targetUTC, err := computeTargetUTC_UTCplus(nowUTC, startUTC, h, m, s, tzSpec)
	if err != nil {
		return nil, fmt.Errorf("once_today_at_hour() %v", err)
	}

	// Compare by precision
	switch prec {
	case precisionHour:
		return nowUTC.Hour() == targetUTC.Hour(), nil
	case precisionMinute:
		return nowUTC.Hour() == targetUTC.Hour() && nowUTC.Minute() == targetUTC.Minute(), nil
	case precisionSecond:
		return nowUTC.Hour() == targetUTC.Hour() &&
			nowUTC.Minute() == targetUTC.Minute() &&
			nowUTC.Second() == targetUTC.Second(), nil
	default:
		return false, fmt.Errorf("unknown precision")
	}
}

// generateTimeRangeIndexes generates index names from a prefix + dynamic date format.
// Usage:
//
//	generate_time_range_indexes("myrtea-YYYY.MM")
//	generate_time_range_indexes("myrtea-YYYY.MM", -2)
//	generate_time_range_indexes("myrtea-YYYYMMDD", 3)
//
// Rules:
// - The date format is automatically detected from the template
// - The second argument (optional) is an integer: negative for the past, positive for the future
// - Always returns a single string (indexes separated by commas)
func generateTimeRangeIndexes(args ...interface{}) (string, error) {
	if len(args) < 1 || len(args) > 2 {
		return "", fmt.Errorf("generate_time_range_indexes() expects 1 or 2 arguments: (template[, offset])")
	}

	template, ok := args[0].(string)
	if !ok || strings.TrimSpace(template) == "" {
		return "", fmt.Errorf("first argument 'template' must be a non-empty string")
	}

	dateFormat, mode, err := detectDateFormat(template)
	if err != nil {
		return "", err
	}

	idx := strings.Index(template, "YYYY")
	if idx == -1 {
		return "", fmt.Errorf("template must contain a valid date format (YYYY...)")
	}
	prefix := strings.TrimRight(template[:idx], "-_. /")

	offset := 0
	if len(args) == 2 {
		switch v := args[1].(type) {
		case int:
			offset = v
		case int64:
			offset = int(v)
		case float64:
			offset = int(v)
		case string:
			n, _ := strconv.Atoi(v)
			offset = n
		default:
			return "", fmt.Errorf("second argument must be an integer or a numeric string")
		}
	}

	now := time.Now()
	start := now
	end := now

	switch mode {
	case "hourly":
		if offset < 0 {
			start = now.Add(time.Duration(offset) * time.Hour)
		} else {
			end = now.Add(time.Duration(offset) * time.Hour)
		}
	case "daily":
		if offset < 0 {
			start = now.AddDate(0, 0, offset)
		} else {
			end = now.AddDate(0, 0, offset)
		}
	case "monthly":
		if offset < 0 {
			start = now.AddDate(0, offset, 0)
		} else {
			end = now.AddDate(0, offset, 0)
		}
	case "yearly":
		if offset < 0 {
			start = now.AddDate(offset, 0, 0)
		} else {
			end = now.AddDate(offset, 0, 0)
		}
	}

	var indices []string
	cur := start
	for !cur.After(end) {
		dateStr := cur.Format(dateFormat)
		index := fmt.Sprintf("%s-%s", prefix, dateStr)
		indices = append(indices, index)

		switch mode {
		case "hourly":
			cur = cur.Add(time.Hour)
		case "daily":
			cur = cur.AddDate(0, 0, 1)
		case "monthly":
			cur = cur.AddDate(0, 1, 0)
		case "yearly":
			cur = cur.AddDate(1, 0, 0)
		}
	}

	return strings.Join(indices, ","), nil
}

func detectDateFormat(template string) (format string, mode string, err error) {
	switch {
	// Hourly formats first: they contain the daily ones
	case strings.Contains(template, "YYYYMMDDHH"):
		return "2006010215", "hourly", nil
	case strings.Contains(template, "YYYY-MM-DD-HH"):
		return "2006-01-02-15", "hourly", nil

	case strings.Contains(template, "YYYY.MM.DD"):
		return "2006.01.02", "daily", nil
	case strings.Contains(template, "YYYY-MM-DD"):
		return "2006-01-02", "daily", nil
	case strings.Contains(template, "YYYY/MM/DD"):
		return "2006/01/02", "daily", nil
	case strings.Contains(template, "YYYYMMDD"):
		return "20060102", "daily", nil

	case strings.Contains(template, "YYYY.MM"):
		return "2006.01", "monthly", nil
	case strings.Contains(template, "YYYY-MM"):
		return "2006-01", "monthly", nil
	case strings.Contains(template, "YYYY/MM"):
		return "2006/01", "monthly", nil
	case strings.Contains(template, "YYYYMM"):
		return "200601", "monthly", nil

	case strings.Contains(template, "YYYY"):
		return "2006", "yearly", nil
	}

	return "", "", fmt.Errorf("unrecognized date format in template: %s", template)
}
