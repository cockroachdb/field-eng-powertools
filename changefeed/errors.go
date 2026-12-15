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
	"errors"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// Permanent error kinds. A [Feed] stops, instead of restarting, on an
// error of one of these kinds. Each is returned inside a
// [*PermanentError], which also matches [ErrPermanent] and the server's
// error with [errors.Is] and [errors.As].
var (
	// ErrPermanent matches every permanent error.
	ErrPermanent = errors.New("changefeed cannot run")
	// ErrRangefeedsDisabled reports that the cluster setting
	// kv.rangefeed.enabled is off, as it is on a new self-hosted
	// cluster.
	ErrRangefeedsDisabled = errors.New("rangefeeds are disabled (kv.rangefeed.enabled)")
	// ErrPrivilege reports that the user lacks the SELECT privilege on a
	// target table, which a sinkless changefeed requires.
	ErrPrivilege = errors.New("the user lacks SELECT on a target table")
	// ErrColumnFamilies reports that a target table has, or gained,
	// more than one column family and is not targeted with FAMILY.
	ErrColumnFamilies = errors.New("a target table has more than one column family")
	// ErrUnknownTarget reports that a target table or column family does
	// not exist or was dropped.
	ErrUnknownTarget = errors.New("a target table or column family does not exist")
	// ErrUnsupported reports that the server rejects the statement, one
	// of its options or one of its targets: a view, a virtual table, a
	// sequence or a system table.
	ErrUnsupported = errors.New("the server does not support the changefeed statement")
)

// errRangefeedCheck is the server's error stand-in when the rangefeed
// check, rather than the statement, finds rangefeeds disabled.
var errRangefeedCheck = errors.New("rangefeeds require the kv.rangefeed.enabled setting " +
	"(SHOW CLUSTER SETTING kv.rangefeed.enabled returned false)")

// catchUpError wraps an error from a [Handler]'s CatchUp. It is never
// permanent, even if it wraps a server error that would be: it comes
// from the consumer's reads, not from the feed.
type catchUpError struct {
	cursor string
	err    error
}

func (e *catchUpError) Error() string { return "catch up to " + e.cursor + ": " + e.err.Error() }

func (e *catchUpError) Unwrap() error { return e.err }

// PermanentError is an error that a [Feed] does not retry. Kind is one
// of the permanent error kinds, such as [ErrRangefeedsDisabled], and Err
// is the underlying error.
type PermanentError struct {
	Kind error
	Err  error
}

func (e *PermanentError) Error() string {
	return "changefeed: " + e.Kind.Error() + ": " + e.Err.Error()
}

// Unwrap returns [ErrPermanent], the kind and the underlying error, so
// that [errors.Is] matches all three.
func (e *PermanentError) Unwrap() []error { return []error{ErrPermanent, e.Kind, e.Err} }

// SQLSTATE codes that classify an error regardless of its message.
const (
	codeInsufficientPrivilege = "42501"
	codeInvalidCatalogName    = "3D000"
	codeInvalidParameterValue = "22023"
	codeSyntaxError           = "42601"
	codeUndefinedTable        = "42P01"
)

// unsupportedTargets are the messages of targets that a changefeed can
// never watch. An offline table, which an import or restore leaves
// behind for a while, is not one of them.
var unsupportedTargets = []string{
	"CHANGEFEED cannot target views",
	"CHANGEFEED cannot target virtual tables",
	"CHANGEFEED cannot target sequences",
	"CHANGEFEEDs are not supported on system tables",
	"changefeed cannot target the system database",
}

// Classify returns the permanent error kind of err, or nil if err is
// worth retrying at a fresh cursor. The server reports most changefeed
// errors with the generic SQLSTATE XXUUU, so the message decides.
func Classify(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*catchUpError](err); ok {
		return nil
	}
	if permanent, ok := errors.AsType[*PermanentError](err); ok {
		return permanent.Kind
	}
	if errors.Is(err, errRangefeedCheck) {
		return ErrRangefeedsDisabled
	}
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok {
		return nil
	}
	message := pgErr.Message
	switch {
	case strings.Contains(message, "rangefeeds require the kv.rangefeed.enabled setting"):
		return ErrRangefeedsDisabled
	case pgErr.Code == codeInsufficientPrivilege ||
		strings.Contains(message, "requires the SELECT privilege"):
		return ErrPrivilege
	case strings.Contains(message, "split_column_families") ||
		strings.Contains(message, "cannot now target a table with"):
		return ErrColumnFamilies
	case pgErr.Code == codeInvalidCatalogName || pgErr.Code == codeUndefinedTable ||
		// The server wraps every error from resolving the targets,
		// transient ones included, so the cause must be a missing one.
		strings.Contains(message, "failed to resolve targets in the CHANGEFEED stmt") &&
			strings.Contains(message, "does not exist") ||
		strings.Contains(message, "nonexistent or removed column family"):
		return ErrUnknownTarget
	case pgErr.Code == codeSyntaxError ||
		strings.HasPrefix(message, "invalid option ") ||
		// Only some of these: a cursor ahead of the clock is 22023 too.
		pgErr.Code == codeInvalidParameterValue &&
			(strings.HasPrefix(message, "unknown ") ||
				strings.Contains(message, "problem parsing option")) ||
		slices.ContainsFunc(unsupportedTargets, func(target string) bool {
			return strings.Contains(message, target)
		}):
		return ErrUnsupported
	}
	return nil
}
