// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package ql

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// Only resolved calls own locations. A second resolution copies the immutable
// binding so compiling an operator doesn't read the zone database again.
type boundTimeLocation struct {
	loc  *time.Location
	name string
}

type timeLocationResolver func(string) (*time.Location, error)

func timeFunctions() []FunctionDescriptor {
	option := FunctionParameter{Type: ExpressionString, Static: true}
	ts := FunctionParameter{Type: ExpressionTimestamp}
	calendar := []FunctionParameter{option, ts, option}
	return []FunctionDescriptor{
		{
			ID: "DATE_TRUNC", MinArgs: 2, MaxArgs: 3, Parameters: calendar,
			Resolve: timeResult(ExpressionTimestamp), ValidateBind: validateCalendar("unit", truncation), NewKernel: newDateTrunc,
		},
		{
			ID: "DATE_PART", MinArgs: 2, MaxArgs: 3, Parameters: calendar,
			Resolve: timeResult(ExpressionInt), ValidateBind: validateCalendar("field", datePart), NewKernel: newDatePart,
		},
		{
			ID: "TZ", MinArgs: 2, MaxArgs: 2, Parameters: []FunctionParameter{ts, option},
			Resolve: timeResult(ExpressionString), ValidateBind: validateTimeZone, NewKernel: newTimeZone,
		},
	}
}

func builtinFunctions(load timeLocationResolver) FunctionRegistry {
	definitions := append(mathFunctions(), stringFunctions()...)
	definitions = append(definitions, timeFunctions()...)
	registry, err := NewFunctionRegistry(definitions...)
	if err != nil {
		panic(err)
	}
	registry.locations = load
	return *registry
}

func timeResult(typ ExpressionType) func([]*Expression) (ExpressionType, error) {
	return func([]*Expression) (ExpressionType, error) { return typ, nil }
}

func validateCalendar[T any](name string, lookup func(string) func(time.Time) T) func([]*Expression) error {
	return func(args []*Expression) error {
		option := args[0].Literal
		if !option.Null && lookup(option.String) == nil {
			return fmt.Errorf("invalid %s %q", name, option.String)
		}
		return validateTimeZone(args)
	}
}

func validateTimeZone(args []*Expression) error {
	zone := args[len(args)-1]
	if zone.Type == ExpressionString && !zone.Literal.Null && (zone.Literal.String == "" || zone.Literal.String == "Local") {
		return fmt.Errorf("invalid time zone %q", zone.Literal.String)
	}
	return nil
}

// bind completes zone validation on the private call copy. ValidateBind sees
// only the arguments and cannot retain the result of a successful IANA lookup.
func (load timeLocationResolver) bind(expr *Expression) error {
	if load == nil || !hasTimeZone(expr) {
		expr.location = nil
		return nil
	}
	zone := expr.Args[len(expr.Args)-1].Literal
	if zone.Null || zone.String == "UTC" {
		expr.location = nil
		return nil
	}
	if expr.location != nil && expr.location.name == zone.String {
		return nil
	}
	loc, err := load(zone.String)
	if err != nil {
		return fmt.Errorf("invalid time zone %q: %w", zone.String, err)
	}
	expr.location = &boundTimeLocation{name: zone.String, loc: loc}
	return nil
}

func hasTimeZone(expr *Expression) bool {
	switch expr.Function {
	case "DATE_TRUNC", "DATE_PART":
		return len(expr.Args) == 3
	case "TZ":
		return true
	default:
		return false
	}
}

func (expr *Expression) timeLocation() *time.Location {
	if expr.location == nil {
		return time.UTC
	}
	return expr.location.loc
}

func newDateTrunc(expr *Expression) (FunctionKernel, error) {
	loc := expr.timeLocation()
	truncate := truncation(expr.Args[0].Literal.String)
	return func(_ context.Context, row FunctionRow) error {
		start := truncate(time.Unix(0, row.Int64(1)).In(loc))
		nanos, err := expressionTimestampNanos(start)
		if err != nil {
			return err
		}
		row.SetInt64(nanos)
		return nil
	}, nil
}

// Subtract wall-clock remainders from the instant to preserve both occurrences
// of a repeated hour. Larger periods start at local calendar midnight.
func truncation(unit string) func(time.Time) time.Time {
	switch strings.ToLower(unit) {
	case "second":
		return func(t time.Time) time.Time { return t.Add(-time.Duration(t.Nanosecond())) }
	case "minute":
		return func(t time.Time) time.Time {
			return t.Add(-time.Duration(t.Second())*time.Second - time.Duration(t.Nanosecond()))
		}
	case "hour":
		return func(t time.Time) time.Time {
			_, minute, second := t.Clock()
			return t.Add(-time.Duration(minute*60+second)*time.Second - time.Duration(t.Nanosecond()))
		}
	case "day":
		return func(t time.Time) time.Time {
			year, month, day := t.Date()
			return midnight(year, month, day, t.Location())
		}
	case "week":
		return func(t time.Time) time.Time {
			daysSinceMonday := (int(t.Weekday()) + 6) % 7
			year, month, day := t.Date()
			return midnight(year, month, day-daysSinceMonday, t.Location())
		}
	case "month":
		return func(t time.Time) time.Time {
			year, month, _ := t.Date()
			return midnight(year, month, 1, t.Location())
		}
	case "year":
		return func(t time.Time) time.Time { return midnight(t.Year(), time.January, 1, t.Location()) }
	default:
		return nil
	}
}

// midnight returns the first instant of a local calendar date. The day can
// fall outside the month when finding the Monday of a week.
func midnight(year int, month time.Month, day int, loc *time.Location) time.Time {
	start := time.Date(year, month, day, 0, 0, 0, 0, loc)
	if loc == time.UTC {
		return start
	}

	// For a skipped midnight, Date may land on either side of the gap.
	// Compare wall times on a common scale and choose the transition itself.
	begin, end := start.ZoneBounds()
	_, offset := start.Zone()
	wall := start.Add(time.Duration(offset) * time.Second)
	target := time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
	if wall.Before(target) {
		return end
	}
	if wall.After(target) {
		return begin
	}

	// If Date chose the second midnight, the previous offset maps the
	// same wall time to an instant before the transition.
	if begin.IsZero() {
		return start
	}
	_, previous := begin.Add(-time.Nanosecond).Zone()
	earlier := start.Add(time.Duration(offset-previous) * time.Second)
	if earlier.Before(begin) {
		if _, actual := earlier.Zone(); actual == previous {
			return earlier
		}
	}
	return start
}

func newDatePart(expr *Expression) (FunctionKernel, error) {
	loc := expr.timeLocation()
	part := datePart(expr.Args[0].Literal.String)
	return func(_ context.Context, row FunctionRow) error {
		row.SetInt64(part(time.Unix(0, row.Int64(1)).In(loc)))
		return nil
	}, nil
}

func datePart(field string) func(time.Time) int64 {
	switch name := strings.ToLower(field); name {
	case "year":
		return func(t time.Time) int64 { return int64(t.Year()) }
	case "quarter":
		return func(t time.Time) int64 { return int64(t.Month()-1)/3 + 1 }
	case "month":
		return func(t time.Time) int64 { return int64(t.Month()) }
	case "week":
		return func(t time.Time) int64 {
			_, week := t.ISOWeek()
			return int64(week)
		}
	case "day":
		return func(t time.Time) int64 { return int64(t.Day()) }
	case "doy":
		return func(t time.Time) int64 { return int64(t.YearDay()) }
	case "dow":
		return func(t time.Time) int64 { return int64(t.Weekday()) }
	default:
		return clockPart(name)
	}
}

func clockPart(field string) func(time.Time) int64 {
	switch field {
	case "hour":
		return func(t time.Time) int64 { return int64(t.Hour()) }
	case "minute":
		return func(t time.Time) int64 { return int64(t.Minute()) }
	case "second":
		return func(t time.Time) int64 { return int64(t.Second()) }
	case "millisecond":
		return func(t time.Time) int64 { return int64(t.Second()*1000 + t.Nanosecond()/1e6) }
	case "epoch":
		return time.Time.Unix
	default:
		return nil
	}
}

func newTimeZone(expr *Expression) (FunctionKernel, error) {
	loc := expr.timeLocation()
	return func(_ context.Context, row FunctionRow) error {
		t := time.Unix(0, row.Int64(0)).In(loc)
		_, offset := t.Zone()
		if offset%60 != 0 {
			return fmt.Errorf("RFC3339 cannot represent offset %d seconds in %s", offset, loc)
		}
		// Nanosecond timestamps have four-digit years and at most nine fractional digits.
		var buf [len("2006-01-02T15:04:05.999999999-07:00")]byte
		if err := row.ReserveString(len(buf)); err != nil {
			return err
		}
		row.SetString(string(t.AppendFormat(buf[:0], time.RFC3339Nano)))
		return nil
	}, nil
}
