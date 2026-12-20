package pgcdc

import (
	"context"
	"encoding/hex"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
)

// Op represents a PostgreSQL WAL row operation.
type Op string

const (
	OpInsert Op = "insert"
	OpUpdate Op = "update"
	OpDelete Op = "delete"
)

// RowChange represents a single row-level change decoded from pgoutput.
// Columns maps column name -> decoded text value (nil means SQL NULL).
type RowChange struct {
	Table   string
	Op      Op
	Columns map[string]*string
}

// String returns the column value as a string, or "" if missing or NULL.
func (r RowChange) String(col string) string {
	v, ok := r.Columns[col]
	if !ok || v == nil {
		return ""
	}
	return *v
}

// HasNonNull reports whether col is present and non-NULL.
func (r RowChange) HasNonNull(col string) bool {
	v, ok := r.Columns[col]
	return ok && v != nil
}

// Int64 parses a column as int64 (returns 0 on missing/NULL/parse error).
func (r RowChange) Int64(col string) int64 {
	s := strings.TrimSpace(r.String(col))
	if s == "" {
		return 0
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// Int32 parses a column as int32.
func (r RowChange) Int32(col string) int32 {
	return int32(r.Int64(col))
}

// Int16 parses a column as int16.
func (r RowChange) Int16(col string) int16 {
	return int16(r.Int64(col))
}

// Bool parses a PostgreSQL boolean text representation ("t", "true", "1").
func (r RowChange) Bool(col string) bool {
	switch strings.ToLower(strings.TrimSpace(r.String(col))) {
	case "t", "true", "1", "yes", "on":
		return true
	default:
		return false
	}
}

// ByteaHex decodes PostgreSQL hex-encoded bytea (`\xdeadbeef`) to lowercase hex string (`deadbeef`).
// If already plain hex or non-prefixed, returns trimmed string.
func (r RowChange) ByteaHex(col string) string {
	s := strings.TrimSpace(r.String(col))
	if s == "" {
		return ""
	}
	if strings.HasPrefix(s, `\x`) || strings.HasPrefix(s, `\X`) {
		raw := s[2:]
		if b, err := hex.DecodeString(raw); err == nil {
			return hex.EncodeToString(b)
		}
		return strings.ToLower(raw)
	}
	return s
}

// Int64Array parses a PostgreSQL int8[] text representation (e.g. "{1,2,3}") into []int64.
func (r RowChange) Int64Array(col string) []int64 {
	s := strings.TrimSpace(r.String(col))
	if s == "" || s == "{}" {
		return nil
	}
	s = strings.TrimPrefix(s, "{")
	s = strings.TrimSuffix(s, "}")
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]int64, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" || strings.EqualFold(p, "NULL") {
			continue
		}
		if n, err := strconv.ParseInt(p, 10, 64); err == nil {
			out = append(out, n)
		}
	}
	return out
}

// Time parses a PostgreSQL timestamp / timestamptz text representation into UTC time.Time.
func (r RowChange) Time(col string) time.Time {
	s := strings.TrimSpace(r.String(col))
	if s == "" {
		return time.Time{}
	}
	layouts := []string{
		time.RFC3339Nano,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999-07",
		"2006-01-02 15:04:05.999999999+00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05-07:00",
		"2006-01-02 15:04:05-07",
		"2006-01-02 15:04:05",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}

// Transaction buffers all row changes belonging to a single committed PostgreSQL transaction.
type Transaction struct {
	Xid        uint32
	FinalLSN   pglogrepl.LSN
	CommitTime time.Time
	Changes    []RowChange
}

// TxHandler normalizes a committed PG transaction into zero or more CloudEvents envelopes.
type TxHandler interface {
	NormalizeTx(tx Transaction) []event.Envelope
}

// SlotResetEventBuilder creates the `<prefix>.admin.stream.slot_reset` event on slot invalidation.
type SlotResetEventBuilder interface {
	BuildSlotResetEvent(slotName, reason string, at time.Time) event.Envelope
}

// CacheRefresher refreshes in-memory caches from PostgreSQL after a slot reset.
type CacheRefresher interface {
	Refresh(ctx context.Context) error
}
