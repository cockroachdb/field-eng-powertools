// Copyright 2026 The Cockroach Authors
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

package changefeed

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/cockroachdb/field-eng-powertools/hlc"
)

// Row is one decoded changefeed row: either a change to a row of a
// target table, or a resolved timestamp.
type Row struct {
	// Table names the target the change belongs to, as the feed writes
	// it: the bare table name without database or schema, followed by
	// "." and the family name for a [Target] with a Family. It is empty
	// for a resolved timestamp. Targets in different databases or
	// schemas that share a table name cannot be told apart.
	Table string
	// Key is the changed row's primary key as a JSON array, e.g.
	// ["4d1c...", 7]. CockroachDB writes it with a space after each
	// comma, so decode it rather than compare it with the output of
	// [json.Marshal].
	Key json.RawMessage
	// After is the row's columns after the change, as a JSON object
	// keyed by column name. It is nil for a delete. BYTES columns are
	// written in hex escape format; see [DecodeBytes].
	After json.RawMessage
	// Updated is the MVCC timestamp of the change. It is zero for a
	// resolved timestamp.
	Updated hlc.Time
	// Resolved, when not zero, means that the feed has delivered every
	// change at or before it since the feed's cursor.
	Resolved hlc.Time
}

// IsResolved reports whether the row carries a resolved timestamp
// rather than a change.
func (r Row) IsResolved() bool { return !r.Resolved.IsZero() }

// IsDelete reports whether the row is a deletion.
func (r Row) IsDelete() bool { return !r.IsResolved() && r.After == nil }

// envelope is the wrapped envelope of a changefeed row's value.
type envelope struct {
	After    json.RawMessage `json:"after"`
	Updated  string          `json:"updated"`
	Resolved string          `json:"resolved"`
}

// decodeRow decodes one row of a sinkless changefeed from its three
// columns: table (nil for a resolved timestamp), key and value.
func decodeRow(table *string, key, value []byte) (Row, error) {
	var env envelope
	if err := json.Unmarshal(value, &env); err != nil {
		return Row{}, fmt.Errorf("decode changefeed row: %w", err)
	}
	if table == nil {
		resolved, err := hlc.Parse(env.Resolved)
		if err != nil {
			return Row{}, fmt.Errorf("decode resolved timestamp: %w", err)
		}
		if resolved.IsZero() {
			return Row{}, fmt.Errorf("decode resolved timestamp: zero in %s", value)
		}
		return Row{Resolved: resolved}, nil
	}
	updated, err := hlc.Parse(env.Updated)
	if err != nil {
		return Row{}, fmt.Errorf("decode %s row: %w", *table, err)
	}
	row := Row{Table: *table, Updated: updated}
	if len(key) > 0 {
		row.Key = bytes.Clone(key)
	}
	if !isNull(env.After) {
		row.After = env.After
	}
	return row, nil
}

// isNull reports whether a raw JSON value is absent or null.
func isNull(raw json.RawMessage) bool {
	return len(raw) == 0 || bytes.Equal(raw, []byte("null"))
}

// DecodeBytes decodes the value of a BYTES column from a row's After,
// which changefeeds write in the hex escape format: `\x` followed by
// two hex digits per byte.
func DecodeBytes(text string) ([]byte, error) {
	digits, ok := strings.CutPrefix(text, `\x`)
	if !ok {
		return nil, fmt.Errorf("BYTES value %q is not in hex escape format", text)
	}
	return hex.DecodeString(digits)
}
