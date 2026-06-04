package usecase

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

type cronSchedule struct {
	minute     cronField
	hour       cronField
	dayOfMonth cronField
	month      cronField
	dayOfWeek  cronField
}

type cronField struct {
	any    bool
	values map[int]bool
}

func nextScheduledTime(now time.Time, scheduleType string, cronExpr string, intervalSeconds int, timezone string) (*time.Time, error) {
	if strings.TrimSpace(timezone) == "" {
		timezone = "Asia/Bangkok"
	}
	loc, err := time.LoadLocation(timezone)
	if err != nil {
		return nil, fmt.Errorf("invalid timezone %q: %w", timezone, err)
	}
	switch strings.ToLower(strings.TrimSpace(scheduleType)) {
	case "", "cron":
		return nextCronTime(now, cronExpr, loc)
	case "interval":
		if intervalSeconds <= 0 {
			return nil, fmt.Errorf("interval_seconds must be greater than 0")
		}
		next := now.In(loc).Add(time.Duration(intervalSeconds) * time.Second)
		return &next, nil
	default:
		return nil, fmt.Errorf("unsupported schedule_type %q", scheduleType)
	}
}

func nextCronTime(now time.Time, expr string, loc *time.Location) (*time.Time, error) {
	schedule, err := parseCronSchedule(expr)
	if err != nil {
		return nil, err
	}
	candidate := now.In(loc).Truncate(time.Minute).Add(time.Minute)
	const maxMinutes = 366 * 24 * 60 * 5
	for i := 0; i < maxMinutes; i++ {
		if schedule.matches(candidate) {
			next := candidate
			return &next, nil
		}
		candidate = candidate.Add(time.Minute)
	}
	return nil, fmt.Errorf("could not find next run time for cron expression %q", expr)
}

func parseCronSchedule(expr string) (cronSchedule, error) {
	fields := strings.Fields(strings.TrimSpace(expr))
	if len(fields) != 5 {
		return cronSchedule{}, fmt.Errorf("cron expression must have 5 fields: minute hour day month weekday")
	}
	minute, err := parseCronField(fields[0], 0, 59, nil)
	if err != nil {
		return cronSchedule{}, fmt.Errorf("invalid minute field: %w", err)
	}
	hour, err := parseCronField(fields[1], 0, 23, nil)
	if err != nil {
		return cronSchedule{}, fmt.Errorf("invalid hour field: %w", err)
	}
	dayOfMonth, err := parseCronField(fields[2], 1, 31, nil)
	if err != nil {
		return cronSchedule{}, fmt.Errorf("invalid day-of-month field: %w", err)
	}
	month, err := parseCronField(fields[3], 1, 12, cronMonthNames())
	if err != nil {
		return cronSchedule{}, fmt.Errorf("invalid month field: %w", err)
	}
	dayOfWeek, err := parseCronField(fields[4], 0, 7, cronWeekdayNames())
	if err != nil {
		return cronSchedule{}, fmt.Errorf("invalid weekday field: %w", err)
	}
	if dayOfWeek.values[7] {
		dayOfWeek.values[0] = true
		delete(dayOfWeek.values, 7)
	}
	return cronSchedule{
		minute:     minute,
		hour:       hour,
		dayOfMonth: dayOfMonth,
		month:      month,
		dayOfWeek:  dayOfWeek,
	}, nil
}

func parseCronField(raw string, min int, max int, aliases map[string]int) (cronField, error) {
	raw = strings.ToLower(strings.TrimSpace(raw))
	if raw == "" {
		return cronField{}, fmt.Errorf("empty field")
	}
	field := cronField{values: map[int]bool{}}
	if raw == "*" || raw == "?" {
		field.any = true
		return field, nil
	}
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			return cronField{}, fmt.Errorf("empty list item")
		}
		step := 1
		if strings.Contains(item, "/") {
			parts := strings.Split(item, "/")
			if len(parts) != 2 {
				return cronField{}, fmt.Errorf("invalid step %q", item)
			}
			item = parts[0]
			parsedStep, err := strconv.Atoi(parts[1])
			if err != nil || parsedStep <= 0 {
				return cronField{}, fmt.Errorf("invalid step %q", parts[1])
			}
			step = parsedStep
		}
		start, end, err := parseCronRange(item, min, max, aliases)
		if err != nil {
			return cronField{}, err
		}
		for value := start; value <= end; value += step {
			if value < min || value > max {
				return cronField{}, fmt.Errorf("value %d outside range %d-%d", value, min, max)
			}
			field.values[value] = true
		}
	}
	if len(field.values) == 0 {
		return cronField{}, fmt.Errorf("no values")
	}
	return field, nil
}

func parseCronRange(raw string, min int, max int, aliases map[string]int) (int, int, error) {
	if raw == "*" || raw == "?" {
		return min, max, nil
	}
	if strings.Contains(raw, "-") {
		parts := strings.Split(raw, "-")
		if len(parts) != 2 {
			return 0, 0, fmt.Errorf("invalid range %q", raw)
		}
		start, err := parseCronValue(parts[0], aliases)
		if err != nil {
			return 0, 0, err
		}
		end, err := parseCronValue(parts[1], aliases)
		if err != nil {
			return 0, 0, err
		}
		if start > end {
			return 0, 0, fmt.Errorf("range start must be <= end")
		}
		return start, end, nil
	}
	value, err := parseCronValue(raw, aliases)
	return value, value, err
}

func parseCronValue(raw string, aliases map[string]int) (int, error) {
	raw = strings.ToLower(strings.TrimSpace(raw))
	if value, ok := aliases[raw]; ok {
		return value, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid value %q", raw)
	}
	return value, nil
}

func (s cronSchedule) matches(t time.Time) bool {
	if !s.minute.matches(t.Minute()) || !s.hour.matches(t.Hour()) || !s.month.matches(int(t.Month())) {
		return false
	}
	domMatches := s.dayOfMonth.matches(t.Day())
	dowMatches := s.dayOfWeek.matches(int(t.Weekday()))
	if !s.dayOfMonth.any && !s.dayOfWeek.any {
		return domMatches || dowMatches
	}
	return domMatches && dowMatches
}

func (f cronField) matches(value int) bool {
	if f.any {
		return true
	}
	return f.values[value]
}

func cronMonthNames() map[string]int {
	return map[string]int{
		"jan": 1,
		"feb": 2,
		"mar": 3,
		"apr": 4,
		"may": 5,
		"jun": 6,
		"jul": 7,
		"aug": 8,
		"sep": 9,
		"oct": 10,
		"nov": 11,
		"dec": 12,
	}
}

func cronWeekdayNames() map[string]int {
	return map[string]int{
		"sun": 0,
		"mon": 1,
		"tue": 2,
		"wed": 3,
		"thu": 4,
		"fri": 5,
		"sat": 6,
	}
}
