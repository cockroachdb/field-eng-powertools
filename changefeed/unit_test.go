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
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/cockroachdb/field-eng-powertools/hlc"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClassify(t *testing.T) {
	tests := []struct {
		name string
		err  error
		kind error
	}{
		{"nil", nil, nil},
		{"plain", errors.New("boom"), nil},
		{"canceled", context.Canceled, nil},
		{"silent", errSilent, nil},
		{"rangefeeds", &pgconn.PgError{Code: "XXUUU",
			Message: "rangefeeds require the kv.rangefeed.enabled setting. See ..."},
			ErrRangefeedsDisabled},
		{"rangefeed check", fmt.Errorf("wrapped: %w", errRangefeedCheck), ErrRangefeedsDisabled},
		{"privilege", &pgconn.PgError{Code: "42501", Message: "user u requires the SELECT " +
			"privilege on all target tables to be able to run a core changefeed"}, ErrPrivilege},
		{"families at start", &pgconn.PgError{Code: "XXUUU", Message: "CHANGEFEED targeting a table " +
			"(fam) with multiple column families requires WITH split_column_families"},
			ErrColumnFamilies},
		{"families while running", &pgconn.PgError{Code: "XXUUU", Message: "CHANGEFEED created on a " +
			"table with a single column family (runs) cannot now target a table with 2 families"},
			ErrColumnFamilies},
		{"unknown table", &pgconn.PgError{Code: "XXUUU", Message: "failed to resolve targets in the " +
			`CHANGEFEED stmt: table "nope" does not exist`}, ErrUnknownTarget},
		{"target resolution", &pgconn.PgError{Code: "XXUUU", Message: "failed to resolve targets in " +
			"the CHANGEFEED stmt: result is ambiguous: context deadline exceeded"}, nil},
		{"dropped table", &pgconn.PgError{Code: "42P01",
			Message: `relation "dropme" is being dropped`}, ErrUnknownTarget},
		{"unknown family", &pgconn.PgError{Code: "XXUUU", Message: "CHANGEFEED targeting " +
			"nonexistent or removed column family nope of table fam"}, ErrUnknownTarget},
		{"unknown database", &pgconn.PgError{Code: "3D000"}, ErrUnknownTarget},
		{"syntax", &pgconn.PgError{Code: "42601"}, ErrUnsupported},
		{"option", &pgconn.PgError{Code: "XXUUU", Message: `invalid option "bogus_option"`},
			ErrUnsupported},
		{"option value", &pgconn.PgError{Code: "22023", Message: "unknown schema_change_policy: " +
			"bogus, valid values are: 'backfill', 'nobackfill', 'stop'"}, ErrUnsupported},
		{"option parse", &pgconn.PgError{Code: "22023",
			Message: `problem parsing option resolved: time: invalid duration "x"`}, ErrUnsupported},
		{"view", &pgconn.PgError{Code: "XXUUU", Message: "CHANGEFEED cannot target views: v"},
			ErrUnsupported},
		{"sequence", &pgconn.PgError{Code: "XXUUU", Message: "CHANGEFEED cannot target sequences: s"},
			ErrUnsupported},
		{"virtual table", &pgconn.PgError{Code: "XXUUU",
			Message: "CHANGEFEED cannot target virtual tables: pg_class"}, ErrUnsupported},
		{"system table", &pgconn.PgError{Code: "XXUUU",
			Message: "CHANGEFEEDs are not supported on system tables"}, ErrUnsupported},
		{"offline table", &pgconn.PgError{Code: "XXUUU", Message: "CHANGEFEED cannot target offline " +
			`table: t (offline reason: "importing")`}, nil},
		{"future cursor", &pgconn.PgError{Code: "22023",
			Message: "AS OF SYSTEM TIME: timestamp '...' is in the future"}, nil},
		{"wrapped", fmt.Errorf("feed: %w", &pgconn.PgError{Code: "42501"}), ErrPrivilege},
		{"permanent", &PermanentError{Kind: ErrUnsupported, Err: errors.New("x")}, ErrUnsupported},
		{"catch-up", &catchUpError{cursor: "1.0000000000", err: &pgconn.PgError{Code: "42P01"}}, nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.kind, Classify(test.err))
		})
	}

	server := &pgconn.PgError{Code: "42501", Message: "no"}
	err := &PermanentError{Kind: ErrPrivilege, Err: server}
	assert.ErrorIs(t, err, ErrPermanent)
	assert.ErrorIs(t, err, ErrPrivilege)
	assert.ErrorIs(t, err, server)
	assert.NotErrorIs(t, err, ErrUnknownTarget)
	assert.Contains(t, err.Error(), ErrPrivilege.Error())
	assert.Contains(t, err.Error(), "no")
}

func TestDecodeRow(t *testing.T) {
	r := require.New(t)
	table := "t"

	row, err := decodeRow(&table, []byte(`[1, "a"]`),
		[]byte(`{"after": {"k": 1, "v": "x"}, "updated": "1700000000000000000.0000000002"}`))
	r.NoError(err)
	r.Equal("t", row.Table)
	r.JSONEq(`[1, "a"]`, string(row.Key))
	r.JSONEq(`{"k": 1, "v": "x"}`, string(row.After))
	r.Equal(hlc.New(1700000000000000000, 2), row.Updated)
	r.False(row.IsResolved())
	r.False(row.IsDelete())

	row, err = decodeRow(&table, []byte(`[1]`),
		[]byte(`{"after": null, "updated": "1700000000000000001.0000000000"}`))
	r.NoError(err)
	r.True(row.IsDelete())
	r.Nil(row.After)

	row, err = decodeRow(nil, nil, []byte(`{"resolved":"1700000000000000002.0000000000"}`))
	r.NoError(err)
	r.True(row.IsResolved())
	r.False(row.IsDelete())
	r.Empty(row.Table)
	r.Equal(hlc.New(1700000000000000002, 0), row.Resolved)

	_, err = decodeRow(&table, []byte(`[1]`), []byte(`{"after": {}}`))
	r.Error(err, "no updated timestamp")
	_, err = decodeRow(nil, nil, []byte(`{}`))
	r.Error(err, "no resolved timestamp")
	_, err = decodeRow(nil, nil, []byte(`{"resolved":"0.0000000000"}`))
	r.Error(err, "zero resolved timestamp")
	_, err = decodeRow(&table, nil, []byte(`not json`))
	r.Error(err)
}

func TestDecodeBytes(t *testing.T) {
	r := require.New(t)
	decoded, err := DecodeBytes(`\x00ff10`)
	r.NoError(err)
	r.Equal([]byte{0, 0xff, 0x10}, decoded)
	decoded, err = DecodeBytes(`\x`)
	r.NoError(err)
	r.Empty(decoded)
	_, err = DecodeBytes("00ff")
	r.Error(err)
	_, err = DecodeBytes(`\xzz`)
	r.Error(err)
}

func TestSanitize(t *testing.T) {
	a := assert.New(t)
	connConfig, err := pgx.ParseConfig("postgres://root@localhost:26257/defaultdb")
	require.NoError(t, err)

	cfg := Config{}
	a.EqualError(cfg.sanitize(), "connection config must be set")

	cfg.ConnConfig = connConfig
	a.EqualError(cfg.sanitize(), "at least one target is required")

	cfg.Targets = []Target{{}}
	a.EqualError(cfg.sanitize(), "target 0: table must be set")

	cfg.Targets = []Target{{Table: ident("t"), Family: ident("")}}
	a.EqualError(cfg.sanitize(), "target 0: family must be nil or non-empty")

	cfg.Targets = []Target{{Table: ident("db.public.t")}, {Table: ident("u"), Family: ident("f")}}
	a.NoError(cfg.sanitize())
	a.Equal(defaultResolved, cfg.Resolved)
	a.Equal(defaultLiveness, cfg.Liveness)
	a.Equal(defaultResolvedLag, cfg.ResolvedLag)
	a.Equal(defaultStartup, cfg.Startup)
	a.Equal(defaultBackoffInitial, cfg.BackoffInitial)
	a.Equal(defaultBackoffMax, cfg.BackoffMax)
	a.NotNil(cfg.Dial)
	a.NotNil(cfg.Logger)
	a.Equal("CREATE CHANGEFEED FOR TABLE db.public.t, u FAMILY f WITH updated, cursor = $1, "+
		"resolved = '1000ms', min_checkpoint_frequency = '1000ms', "+
		"schema_change_policy = 'nobackfill'", cfg.statement())

	bad := cfg
	bad.Liveness = bad.Resolved
	a.EqualError(bad.sanitize(), "liveness must exceed the resolved interval")

	bad = cfg
	bad.ResolvedLag = bad.Resolved
	a.EqualError(bad.sanitize(), "resolved lag must exceed the resolved interval")

	bad = cfg
	bad.Resolved = time.Microsecond
	a.EqualError(bad.sanitize(), "resolved interval must be at least one millisecond")

	bad = cfg
	bad.BackoffMax = bad.BackoffInitial / 2
	a.EqualError(bad.sanitize(), "maximum backoff must not be less than the initial backoff")

	bad = cfg
	bad.BackoffMax = 2 * time.Hour
	a.EqualError(bad.sanitize(), "maximum backoff must not exceed 1h0m0s")

	bad = cfg
	bad.BackoffInitial = time.Microsecond
	a.EqualError(bad.sanitize(), "initial backoff must be at least one millisecond")

	_, err = New(Config{})
	a.Error(err)
}
