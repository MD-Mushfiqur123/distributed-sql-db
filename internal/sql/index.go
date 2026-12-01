package sql

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/vibe/distributed-sql-db/internal/mvcc"
)

// Secondary index storage:
//
//	entry key:  x:<table>:<col>:<encodedValue><pkString(pk)>
//	entry val:  pkString(pk)
//
// encodedValue is order-preserving so any comparison/range predicate becomes
// one half-open range scan over the index keyspace:
//
//	INT   = 8-byte big-endian of (v ^ 1<<63)  — the sign-flip trick
//	        LevelDB/RocksDB use for signed integer keys
//	TEXT  = raw bytes with 0x00 escaped to 0x00 0xFF, terminated by a
//	        bare 0x00 (a terminator below every byte keeps prefix ordering:
//	        "ab" < "abc" < "abz", and "bob" < "e" bytewise)
//	BOOL  = single byte 0x00 | 0x01
//
// The PK is appended to the KEY so rows sharing a column value (legal for a
// non-unique index) never overwrite each other's entry, and duplicated in
// the VALUE so a scanned entry needs no key parsing: pkString may contain
// ':' or 0x00 (text values), making key-splitting ambiguous.
//
// NULL is never indexed: NULL never satisfies any comparison, so an entry
// could never be consulted — the classic "IS NULL is not in the index"
// property (SQL.md indexes).
//
// The MVCC layer escapes stored keys (0x00 -> 0x00 0xFF), so all scan
// bounds are escaped here with mvcc.EscapeKey before hitting the store.

func indexPrefix(table, col string) []byte {
	return []byte("x:" + table + ":" + col + ":")
}

// encodeIndexValue renders one column value in order-preserving,
// self-delimiting form (nil is never encoded — callers skip NULLs).
func encodeIndexValue(v Value) []byte {
	switch x := v.(type) {
	case int64:
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(x)^1<<63)
		return b[:]
	case string:
		out := make([]byte, 0, len(x)+1)
		for i := 0; i < len(x); i++ {
			out = append(out, x[i])
			if x[i] == 0x00 {
				out = append(out, 0xFF)
			}
		}
		return append(out, 0x00)
	case bool:
		if x {
			return []byte{1}
		}
		return []byte{0}
	}
	return nil
}

// indexEntryKey builds the full key for one row's entry. Two rows with equal
// column values differ in the pkString suffix, so both entries exist.
func indexEntryKey(table, col string, val Value, pk Value) []byte {
	return append(append(indexPrefix(table, col), encodeIndexValue(val)...), []byte(pkString(pk))...)
}

// decodePkValue inverts pkString.
func decodePkValue(s string) (Value, error) {
	switch {
	case s == "n":
		return nil, nil
	case strings.HasPrefix(s, "s:"):
		return s[2:], nil
	case s == "b:0":
		return false, nil
	case s == "b:1":
		return true, nil
	}
	var n int64
	if _, err := fmt.Sscan(s, &n); err != nil {
		return nil, fmt.Errorf("sql: corrupt index pk %q: %w", s, err)
	}
	return n, nil
}

// boundsFor converts col<op>lit into a half-open [lo, hi) range over the
// raw encoded value space (nil side = unbounded). Every entry matching the
// predicate has a key of enc(v)+pk inside the range; exclusivity is baked
// in via incrementBytes, so no separate excl flags are needed.
func boundsFor(op string, lit Value) (lo, hi []byte, ok bool) {
	enc := encodeIndexValue(lit)
	if enc == nil {
		return nil, nil, false
	}
	switch op {
	case "=":
		return enc, incrementBytes(enc), true
	case ">":
		return incrementBytes(enc), nil, true
	case ">=":
		return enc, nil, true
	case "<":
		return nil, enc, true
	case "<=":
		return nil, incrementBytes(enc), true
	}
	return nil, nil, false
}

// findIndexFor returns the best usable index for a top-level comparison or
// AND-chain on one column (unique preferred), else nil.
func findIndexFor(t *Table, where Expr) (*IndexDef, string) {
	col, _, ok := colLitFromWhere(where)
	if !ok {
		return nil, ""
	}
	var best *IndexDef
	for i := range t.Indexes {
		idx := &t.Indexes[i]
		if idx.Col != col {
			continue
		}
		if best == nil || (idx.Unique && !best.Unique) {
			best = idx
		}
	}
	if best == nil {
		return nil, ""
	}
	return best, col
}

// colLitFromWhere digs (col, lit) out of the top-level comparison or the
// AND-chain's comparisons (the planner extracts one usable conjunct).
func colLitFromWhere(where Expr) (string, Value, bool) {
	switch x := where.(type) {
	case BinOp:
		if c, l, ok := colLitPair(&x); ok {
			return c, l, true
		}
		if x.Op == "AND" {
			if c, l, ok := colLitFromWhere(x.L); ok {
				return c, l, true
			}
			return colLitFromWhere(x.R)
		}
	}
	return "", nil, false
}

// extractIndexBounds folds every usable conjunct on col into one tight
// range and returns the residual predicate (nil when fully consumed).
func extractIndexBounds(where Expr, col string) (lo, hi []byte, residual Expr) {
	var lo2, hi2 []byte
	var rest []Expr
	found := false
	var collect func(e Expr)
	collect = func(e Expr) {
		if and, isAnd := e.(BinOp); isAnd && and.Op == "AND" {
			collect(and.L)
			collect(and.R)
			return
		}
		if b, isBin := e.(BinOp); isBin {
			if c, l, ok := colLitPair(&b); ok && c == col {
				if blo, bhi, usable := boundsFor(b.Op, l); usable {
					found = true
					if blo != nil && (lo2 == nil || compareBytes(blo, lo2) > 0) {
						lo2 = blo
					}
					if bhi != nil && (hi2 == nil || compareBytes(bhi, hi2) < 0) {
						hi2 = bhi
					}
					return
				}
			}
		}
		rest = append(rest, e)
	}
	collect(where)
	if !found {
		return nil, nil, where
	}
	lo, hi = lo2, hi2
	if len(rest) == 0 {
		return lo, hi, nil
	}
	residual = rest[0]
	for _, r := range rest[1:] {
		residual = &BinOp{Op: "AND", L: residual, R: r}
	}
	return lo, hi, residual
}

func compareBytes(a, b []byte) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	}
	return 0
}

// indexScanRange turns value-space bounds into escaped store bounds: the
// scan covers exactly the entry keys whose encoded value lies in [lo, hi).
func indexScanRange(table, col string, lo, hi []byte) (scanLo, scanHi []byte) {
	rawBase := indexPrefix(table, col)
	base := mvcc.EscapeKey(rawBase)
	scanLo = base
	if lo != nil {
		scanLo = mvcc.EscapeKey(append(append([]byte(nil), rawBase...), lo...))
	}
	scanHi = incrementBytes(base)
	if hi != nil {
		scanHi = mvcc.EscapeKey(append(append([]byte(nil), rawBase...), hi...))
	}
	return scanLo, scanHi
}

// scanIndex returns the rows reachable through an index range, applying the
// residual filter. Entries whose data row is missing are skipped.
func (e *Engine) scanIndex(t *Table, idx *IndexDef, lo, hi []byte, filter Expr, env *env) ([]tableRow, error) {
	scanLo, scanHi := indexScanRange(t.Name, idx.Col, lo, hi)
	var out []tableRow
	var scanErr error
	err := e.db.ScanLatest(scanLo, scanHi, func(_, v []byte) bool {
		pk, derr := decodePkValue(string(v))
		if derr != nil {
			scanErr = derr
			return false
		}
		raw, found, gerr := e.db.GetLatest(rowKey(t.Name, pk))
		if gerr != nil {
			scanErr = gerr
			return false
		}
		if !found {
			return true
		}
		row, derr := decodeRow(raw, t)
		if derr != nil {
			scanErr = derr
			return false
		}
		if filter != nil {
			match, merr := evalBool(filter, env, row)
			if merr != nil {
				scanErr = merr
				return false
			}
			if !match {
				return true
			}
		}
		out = append(out, tableRow{key: rowKey(t.Name, pk), row: row})
		return true
	})
	if err != nil {
		return nil, err
	}
	if scanErr != nil {
		return nil, scanErr
	}
	return out, nil
}

// estimateIndexRows counts the index entries in a range — exact, since each
// entry is one key.
func (e *Engine) estimateIndexRows(t *Table, idx *IndexDef, lo, hi []byte) int64 {
	scanLo, scanHi := indexScanRange(t.Name, idx.Col, lo, hi)
	var n int64
	_ = e.db.ScanLatest(scanLo, scanHi, func(_, _ []byte) bool {
		n++
		return true
	})
	return n
}

// maintainIndex writes/deletes index entries for one row transition
// (oldRow=nil insert; newRow=nil delete; both = update / PK move).
func (e *Engine) maintainIndex(t *Table, oldRow, newRow Row) error {
	for _, idx := range t.Indexes {
		ci := colIndex(t, idx.Col)
		if ci < 0 {
			continue
		}
		if oldRow != nil && oldRow[ci] != nil {
			if err := e.deleteRowEntriesForIndex(t, &idx, oldRow[ci], pkColValue(oldRow, t)); err != nil {
				return err
			}
		}
		if newRow != nil && newRow[ci] != nil {
			pk := pkColValue(newRow, t)
			pkc := pkString(pk)
			if idx.Unique {
				if taken, err := e.uniqueIndexTaken(t, &idx, newRow[ci], pkc); err != nil {
					return err
				} else if taken {
					return fmt.Errorf("sql: duplicate key value %v violates UNIQUE index %q", newRow[ci], idx.Name)
				}
			}
			if err := e.db.AutocommitPut(indexEntryKey(t.Name, idx.Col, newRow[ci], pk), []byte(pkc)); err != nil {
				return err
			}
		}
	}
	return nil
}

// uniqueIndexTaken reports whether another row already holds val in a
// UNIQUE index (scan of the one-value range; our own entries don't count).
func (e *Engine) uniqueIndexTaken(t *Table, idx *IndexDef, val Value, pk string) (bool, error) {
	enc := encodeIndexValue(val)
	if enc == nil {
		return false, nil
	}
	lo, hi := indexScanRange(t.Name, idx.Col, enc, incrementBytes(enc))
	taken := false
	err := e.db.ScanLatest(lo, hi, func(_, v []byte) bool {
		if string(v) != pk {
			taken = true
			return false
		}
		return true
	})
	return taken, err
}

// deleteRowEntries removes a row's index entries (called before the row
// delete so the entries never dangle).
func (e *Engine) deleteRowEntries(t *Table, row Row) error {
	for _, idx := range t.Indexes {
		ci := colIndex(t, idx.Col)
		if ci < 0 || row[ci] == nil {
			continue
		}
		if err := e.deleteRowEntriesForIndex(t, &idx, row[ci], pkColValue(row, t)); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) deleteRowEntriesForIndex(t *Table, idx *IndexDef, val, pk Value) error {
	if val == nil {
		return nil
	}
	return e.db.AutocommitDelete(indexEntryKey(t.Name, idx.Col, val, pk))
}

func colIndex(t *Table, col string) int {
	for i, c := range t.Cols {
		if c.Name == col {
			return i
		}
	}
	return -1
}

func pkColValue(row Row, t *Table) Value {
	for i, c := range t.Cols {
		if c.PK {
			return row[i]
		}
	}
	return nil
}

// execCreateIndex validates, backfills from existing rows (enforcing UNIQUE),
// and persists the definition in the table schema.
func (e *Engine) execCreateIndex(s *CreateIndexStmt) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	t, ok := e.tbl[s.Table]
	if !ok {
		return fmt.Errorf("sql: table %q does not exist", s.Table)
	}
	ci := colIndex(t, s.Col)
	if ci < 0 {
		return fmt.Errorf("sql: unknown column %q", s.Col)
	}
	for _, idx := range t.Indexes {
		if idx.Name == s.Name {
			return fmt.Errorf("sql: index %q already exists", s.Name)
		}
	}

	var backfillErr error
	err := e.db.ScanLatest(tablePrefix(t.Name), incrementBytes(tablePrefix(t.Name)), func(_, v []byte) bool {
		row, derr := decodeRow(v, t)
		if derr != nil {
			backfillErr = derr
			return false
		}
		if row[ci] == nil {
			return true
		}
		pk := pkColValue(row, t)
		pkc := pkString(pk)
		if s.Unique {
			if taken, err := e.uniqueIndexTaken(t, &IndexDef{Name: s.Name, Col: s.Col}, row[ci], pkc); err != nil {
				backfillErr = err
				return false
			} else if taken {
				backfillErr = fmt.Errorf("sql: duplicate key value %v violates UNIQUE index %q", row[ci], s.Name)
				return false
			}
		}
		if perr := e.db.AutocommitPut(indexEntryKey(t.Name, s.Col, row[ci], pk), []byte(pkc)); perr != nil {
			backfillErr = perr
			return false
		}
		return true
	})
	if err != nil {
		return err
	}
	if backfillErr != nil {
		return backfillErr
	}

	t.Indexes = append(t.Indexes, IndexDef{Name: s.Name, Col: s.Col, Unique: s.Unique})
	raw, merr := json.Marshal(t)
	if merr != nil {
		return merr
	}
	if err := e.db.AutocommitPut([]byte("c:"+t.Name), raw); err != nil {
		return err
	}
	return nil
}

// execDropIndex deletes the stored entries and removes the definition.
func (e *Engine) execDropIndex(s *DropIndexStmt) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	t, ok := e.tbl[s.Table]
	if !ok {
		return fmt.Errorf("sql: table %q does not exist", s.Table)
	}
	pos := -1
	var target IndexDef
	for i, idx := range t.Indexes {
		if idx.Name == s.Name {
			pos, target = i, idx
			break
		}
	}
	if pos < 0 {
		return fmt.Errorf("sql: index %q does not exist", s.Name)
	}
	if err := e.deleteIndexEntries(t, target.Col); err != nil {
		return err
	}
	t.Indexes = append(t.Indexes[:pos], t.Indexes[pos+1:]...)
	raw, err := json.Marshal(t)
	if err != nil {
		return err
	}
	return e.db.AutocommitPut([]byte("c:"+t.Name), raw)
}

func (e *Engine) deleteIndexEntries(t *Table, col string) error {
	lo, hi := indexScanRange(t.Name, col, nil, nil)
	var keys [][]byte
	err := e.db.ScanLatest(lo, hi, func(k, _ []byte) bool {
		keys = append(keys, append([]byte(nil), k...))
		return true
	})
	if err != nil {
		return err
	}
	for _, k := range keys {
		if err := e.db.AutocommitDelete(unescapeIndexKey(k)); err != nil {
			return err
		}
	}
	return nil
}

func unescapeIndexKey(k []byte) []byte {
	out := make([]byte, 0, len(k))
	for i := 0; i < len(k); i++ {
		if k[i] == 0x00 && i+1 < len(k) && k[i+1] == 0xFF {
			out = append(out, 0x00)
			i++
			continue
		}
		out = append(out, k[i])
	}
	return out
}

// dropTableIndexes removes all index entries for a dropped table.
func (e *Engine) dropTableIndexes(t *Table) error {
	for _, idx := range t.Indexes {
		if err := e.deleteIndexEntries(t, idx.Col); err != nil {
			return err
		}
	}
	return nil
}
