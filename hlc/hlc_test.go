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

package hlc

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBefore(t *testing.T) {
	a := assert.New(t)

	a.Equal(New(1, 0), New(1, 1).Before())
	a.Equal(New(1, math.MaxInt32), New(2, 0).Before())
}

func TestNext(t *testing.T) {
	a := assert.New(t)

	a.Equal(New(1, 1), New(1, 0).Next())
	a.Equal(New(2, 0), New(1, math.MaxInt32).Next(), "carries into the next nanosecond")
	a.Equal(New(5, 7), New(5, 7).Next().Before())
	a.Equal(New(5, 0), New(5, 0).Before().Next())
}

func TestCompare(t *testing.T) {
	a := assert.New(t)

	a.Zero(Compare(New(1, 1), New(1, 1)))

	a.Positive(Compare(New(2, 1), New(1, 1)))
	a.Negative(Compare(New(1, 1), New(2, 1)))

	a.Positive(Compare(New(1, 2), New(1, 1)))
	a.Negative(Compare(New(1, 1), New(1, 2)))

	// Differences that do not fit an int must not wrap.
	a.Positive(Compare(New(math.MaxInt64, 0), New(math.MinInt64, 0)))
	a.Negative(Compare(New(1, math.MinInt32), New(1, math.MaxInt32)))

	times := []Time{New(3, 0), New(1, 2), Zero(), New(1, 1)}
	slices.SortFunc(times, Compare)
	a.Equal([]Time{Zero(), New(1, 1), New(1, 2), New(3, 0)}, times)
}

func TestFrom(t *testing.T) {
	a := assert.New(t)

	now := time.Now()
	ts := From(now)
	a.Equal(now.UnixNano(), ts.Nanos())
	a.Zero(ts.Logical())
	a.True(now.Equal(ts.Wall()))
	a.True(Zero().IsZero())
	a.False(ts.IsZero())
}

func TestParse(t *testing.T) {
	tests := []struct {
		testcase        string
		expectedPass    bool
		expectedNanos   int64
		expectedLogical int32
		canonical       string // If different from testcase.
	}{
		{"", false, 0, 0, ""},
		{".", false, 0, 0, ""},
		{"1233", false, 0, 0, ""},
		{".1233", false, 0, 0, ""},
		{"1233.", false, 0, 0, ""},
		{"123.123", false, 0, 0, ""},
		{"-1.0000000000", false, 0, 0, ""},
		{"+1.0000000000", false, 0, 0, ""},
		{"0x10.0000000000", false, 0, 0, ""},
		{"1.00000000001", false, 0, 0, ""},
		{"1.0000000000.0", false, 0, 0, ""},
		{"1 .0000000000", false, 0, 0, ""},
		{"1.2147483648", false, 0, 0, ""},
		{"9223372036854775808.0000000000", false, 0, 0, ""},
		{"0.0000000000", true, 0, 0, ""},
		{"5.0", true, 5, 0, "5.0000000000"},
		{"1586019746136571000.0000000000", true, 1586019746136571000, 0, ""},
		{"1586019746136571000.0000000001", true, 1586019746136571000, 1, ""},
		{"9223372036854775807.2147483647", true, math.MaxInt64, math.MaxInt32, ""},
	}

	for i, test := range tests {
		t.Run(fmt.Sprintf("%d - %s", i, test.testcase), func(t *testing.T) {
			a := assert.New(t)
			actual, err := Parse(test.testcase)
			if !test.expectedPass {
				a.Error(err)
				return
			}
			require.NoError(t, err)
			a.Equal(test.expectedNanos, actual.Nanos(), "nanos")
			a.Equal(test.expectedLogical, actual.Logical(), "logical")
			canonical := test.canonical
			if canonical == "" {
				canonical = test.testcase
			}
			a.Equal(canonical, actual.String())

			// Round-trip through JSON.
			bytes, err := json.Marshal(actual)
			require.NoError(t, err)
			a.Equal(fmt.Sprintf("%q", canonical), string(bytes))
			var unmarshaled Time
			require.NoError(t, json.Unmarshal(bytes, &unmarshaled))
			a.Equal(actual, unmarshaled)
		})
	}
}

func TestJSON(t *testing.T) {
	a := assert.New(t)

	type wrapper struct {
		TS Time `json:"ts"`
	}
	bytes, err := json.Marshal(wrapper{New(100, 2)})
	a.NoError(err)
	a.JSONEq(`{"ts":"100.0000000002"}`, string(bytes))

	var w wrapper
	a.NoError(json.Unmarshal(bytes, &w))
	a.Equal(New(100, 2), w.TS)

	a.Error(json.Unmarshal([]byte(`{"ts":"bogus"}`), &w))
	a.Error(json.Unmarshal([]byte(`{"ts":100}`), &w))
}

func TestSQLHelpers(t *testing.T) {
	r := require.New(t)

	now := New(100, 200)

	value, err := now.Value()
	r.NoError(err)
	r.Equal("100.0000000200", value)

	var next Time
	r.NoError(next.Scan(value))
	r.Equal(now, next)

	r.NoError(next.Scan([]byte("101.0000000001")))
	r.Equal(New(101, 1), next)

	r.NoError(next.Scan("0"))
	r.Equal(Zero(), next)

	r.NoError(next.Scan([]byte("0")))
	r.Equal(Zero(), next)

	r.Error(next.Scan(nil))
	r.Error(next.Scan(int64(1)))
	r.Error(next.Scan("bogus"))
}
