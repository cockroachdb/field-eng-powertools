// Copyright 2023 The Cockroach Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// SPDX-License-Identifier: Apache-2.0

// Package hlc contains a representation of CockroachDB's hybrid logical
// clock (HLC) timestamp, as returned by cluster_logical_timestamp() and
// written by changefeeds into their updated and resolved fields.
package hlc

import (
	"database/sql"
	"database/sql/driver"
	"encoding"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// logicalDigits is how many digits CockroachDB gives the logical
// counter in the decimal form of a timestamp.
const logicalDigits = 10

// Time is a CockroachDB HLC timestamp: wall-clock nanoseconds since the
// Unix epoch and a logical counter that orders events within one
// nanosecond. It is an immutable value type, suitable for use as a map
// key. The zero value is the zero timestamp.
type Time struct {
	nanos   int64
	logical int32
}

var (
	_ driver.Valuer            = Time{}
	_ encoding.TextMarshaler   = Time{}
	_ encoding.TextUnmarshaler = (*Time)(nil)
	_ fmt.Stringer             = Time{}
	_ sql.Scanner              = (*Time)(nil)
)

// New constructs a Time from its wall and logical parts.
func New(nanos int64, logical int32) Time {
	return Time{nanos: nanos, logical: logical}
}

// From constructs a Time from a wall time, with a zero logical part.
func From(t time.Time) Time {
	return Time{nanos: t.UnixNano()}
}

// Zero returns the zero Time.
func Zero() Time { return Time{} }

// Compare returns a negative number if a is earlier than b, zero if
// they are equal, and a positive number if a is later than b.
func Compare(a, b Time) int {
	switch {
	case a.nanos < b.nanos:
		return -1
	case a.nanos > b.nanos:
		return 1
	case a.logical < b.logical:
		return -1
	case a.logical > b.logical:
		return 1
	default:
		return 0
	}
}

// Parse reads a timestamp in CockroachDB's decimal form,
// "<nanos>.<logical>", where the logical part is either exactly ten
// digits or zero. This is the form cluster_logical_timestamp()::STRING
// returns and changefeeds write.
func Parse(timestamp string) (Time, error) {
	nanosText, logicalText, ok := strings.Cut(timestamp, ".")
	if !ok || !isDigits(nanosText) || !isDigits(logicalText) {
		return Time{}, fmt.Errorf("can't parse HLC timestamp %q", timestamp)
	}
	nanos, err := strconv.ParseInt(nanosText, 10, 64)
	if err != nil {
		return Time{}, fmt.Errorf("can't parse HLC timestamp %q: %w", timestamp, err)
	}
	logical, err := strconv.ParseInt(logicalText, 10, 64)
	if err != nil || logical > math.MaxInt32 {
		return Time{}, fmt.Errorf("can't parse HLC timestamp %q: logical part out of range", timestamp)
	}
	if len(logicalText) != logicalDigits && logical != 0 {
		return Time{}, fmt.Errorf(
			"can't parse HLC timestamp %q: logical part must be %d digits or zero",
			timestamp, logicalDigits)
	}
	return Time{nanos: nanos, logical: int32(logical)}, nil
}

// isDigits reports whether s is one or more ASCII digits.
func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// Before returns the time minus one logical tick. If the logical part
// is zero, it returns the largest logical tick of the previous
// nanosecond.
func (t Time) Before() Time {
	if t.logical > 0 {
		return Time{nanos: t.nanos, logical: t.logical - 1}
	}
	return Time{nanos: t.nanos - 1, logical: math.MaxInt32}
}

// IsZero reports whether t is the zero Time.
func (t Time) IsZero() bool { return t == Time{} }

// Logical returns the logical counter.
func (t Time) Logical() int32 { return t.logical }

// Nanos returns the wall time in nanoseconds since the Unix epoch.
func (t Time) Nanos() int64 { return t.nanos }

// Next returns the time plus one logical tick. If the logical part
// would overflow, it returns the next nanosecond with a zero logical
// part.
func (t Time) Next() Time {
	if t.logical == math.MaxInt32 {
		return Time{nanos: t.nanos + 1}
	}
	return Time{nanos: t.nanos, logical: t.logical + 1}
}

// String returns the Time in CockroachDB's decimal form, which [Parse]
// reads. Because it is built from two integers only, it is safe to
// interpolate into SQL, e.g. in an AS OF SYSTEM TIME clause.
func (t Time) String() string {
	return fmt.Sprintf("%d.%010d", t.nanos, t.logical)
}

// Wall returns the wall-time part as a [time.Time].
func (t Time) Wall() time.Time { return time.Unix(0, t.nanos) }

// MarshalText implements [encoding.TextMarshaler]. Through it, a Time
// is represented as a JSON string in decimal form.
func (t Time) MarshalText() ([]byte, error) {
	return []byte(t.String()), nil
}

// UnmarshalText implements [encoding.TextUnmarshaler]. It accepts the
// decimal form that [Parse] reads.
func (t *Time) UnmarshalText(text []byte) error {
	parsed, err := Parse(string(text))
	if err != nil {
		return err
	}
	*t = parsed
	return nil
}

// Scan implements [sql.Scanner]. It accepts the decimal form as a
// string or bytes, which is how a DECIMAL such as
// cluster_logical_timestamp() is scanned, and a lone "0" as the zero
// Time.
func (t *Time) Scan(src any) error {
	var text string
	switch src := src.(type) {
	case []byte:
		text = string(src)
	case string:
		text = src
	default:
		return fmt.Errorf("cannot scan %T as an hlc.Time", src)
	}
	if text == "0" {
		*t = Time{}
		return nil
	}
	return t.UnmarshalText([]byte(text))
}

// Value implements [driver.Valuer], representing the Time as a decimal
// string.
func (t Time) Value() (driver.Value, error) {
	return t.String(), nil
}
