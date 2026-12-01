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
//	entry key:  x:<table>:<indexName>:<enc(v1)><enc(v2)>...<pkString(pk)>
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
// Composite indexes concatenate the per-column encodings: every component is
// order-preserving AND self-delimiting (TEXT ends in a bare 0x00, INT is
// fixed 8 bytes, BOOL is 1 byte), so lexicographic byte order is exactly
// (v1, v2, ...) tuple order — the same trick RocksDB's prefix exporters rely
// on. Only a leftmost contiguous prefix of columns can enter the bounds; the
// remaining conjuncts stay in the residual filter.
//
// NULL is never indexed: NULL never satisfies any comparison, so an entry
// could never be consulted — the classic "IS NULL is not in the index"
// property (SQL.md indexes).
//
// The MVCC layer escapes stored keys (0x00 -> 0x00 0xFF), so all scan
// bounds are escaped here with mvcc.EscapeKey before hitting the store.

func indexPrefix(table, indexName string) []byte {
	return []byte("x:" + table + ":" + indexName + ":")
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

// indexEntryKey builds the full key for one row's entry: the concatenated
// encodings of the indexed column values, then the pkString suffix. Two rows
// with equal key tuples differ in the suffix, so both entries exist.
func indexEntryKey(table, indexName string, vals []Value, pk Value) []byte {
	k := indexPrefix(table, indexName)
	for _, v := range vals {
		k = append(k, encodeIndexValue(v)...)
	}
	return append(k, []byte(pkString(pk))...)
}

// encodeIndexTuple concatenates the order-preserving encodings of a row's
// indexed values (nil never reaches here — callers skip NULL tuples).
func encodeIndexTuple(vals []Value) []byte {
	var out []byte
	for _, v := range vals {
		out = append(out, encodeIndexValue(v)...)
	}
	return out
}

// conjunct is one folded AND-chain comparison col<op>lit.
type conjunct struct {
	col string
	op  string
	lit Value
}

// collectConjuncts flattens the AND-chain of a WHERE into per-column
// comparisons; everything else is dropped (the caller keeps the original
// expression as residual when nothing is consumed).
func collectConjuncts(where Expr) []conjunct {
	var out []conjunct
	var walk func(e Expr)
	walk = func(e Expr) {
		if and, ok := e.(BinOp); ok && and.Op == "AND" {
			walk(and.L)
			walk(and.R)
			return
		}
		if b, ok := e.(BinOp); ok {
			if c, l, ok := colLitPair(&b); ok {
				out = append(out, conjunct{col: c, op: b.Op, lit: l})
			}
		}
	}
	walk(where)
	return out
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

// findIndexFor returns the index whose leftmost columns consume the most
// conjuncts of the WHERE AND-chain (unique wins ties), else nil — the
// leftmost-prefix rule of composite indexes.
func findIndexFor(t *Table, where Expr) *IndexDef {
	cjs := collectConjuncts(where)
	if len(cjs) == 0 {
		return nil
	}
	has := map[string]bool{}
	for _, c := range cjs {
		has[c.col] = true
	}
	var best *IndexDef
	bestDepth := 0
	for i := range t.Indexes {
		idx := &t.Indexes[i]
		depth := 0
		for _, c := range idx.Cols {
			if !has[c] {
				break
			}
			depth++
		}
		if depth == 0 {
			continue
		}
		if best == nil || depth > bestDepth || (depth == bestDepth && idx.Unique && !best.Unique) {
			best, bestDepth = idx, depth
		}
	}
	return best
}

// extractIndexBounds folds the WHERE's conjuncts into one tight range over
// the composite encoded value space. Only the leftmost contiguous equality
// prefix can keep folding deeper columns; a range conjunct on column i
// composes with the point prefix and stops the fold. When the range leaves
// the upper side unbounded inside a point prefix, the scan becomes a
// superset (everything under that prefix) and the column's conjuncts stay
// in the residual filter — bounds may over-scan, never under-scan.
func extractIndexBounds(where Expr, idx *IndexDef) (lo, hi []byte, residual Expr) {
	cjs := collectConjuncts(where)
	used := make([]bool, len(cjs))
	found := false
	var prefix []byte
	for _, col := range idx.Cols {
		colFound, eq := false, false
		var blo, bhi []byte
		var marked []int
		for i, c := range cjs {
			if used[i] || c.col != col {
				continue
			}
			b2lo, b2hi, usable := boundsFor(c.op, c.lit)
			if !usable {
				continue
			}
			used[i], colFound, found = true, true, true
			marked = append(marked, i)
			if b2lo != nil && (blo == nil || compareBytes(b2lo, blo) > 0) {
				blo = b2lo
			}
			if b2hi != nil && (bhi == nil || compareBytes(b2hi, bhi) < 0) {
				bhi = b2hi
			}
			if c.op == "=" {
				eq = true
			}
		}
		if !colFound {
			break
		}
		if eq && blo != nil && bhi != nil && compareBytes(bhi, incrementBytes(blo)) == 0 {
			prefix = append(prefix, blo...)
			continue
		}
		if blo != nil {
			lo = append(append([]byte(nil), prefix...), blo...)
		} else if len(prefix) > 0 {
			lo = append([]byte(nil), prefix...)
		}
		if bhi != nil {
			hi = append(append([]byte(nil), prefix...), bhi...)
		} else if len(prefix) > 0 {
			hi = incrementBytes(prefix)
			for _, i := range marked {
				used[i] = false
			}
		}
		break
	}
	if lo == nil && hi == nil && len(prefix) > 0 {
		lo = append([]byte(nil), prefix...)
		hi = incrementBytes(prefix)
	}
	if !found {
		return nil, nil, where
	}
	var rest []Expr
	var walk func(e Expr)
	walk = func(e Expr) {
		if and, isAnd := e.(BinOp); isAnd && and.Op == "AND" {
			walk(and.L)
			walk(and.R)
			return
		}
		if b, isBin := e.(BinOp); isBin {
			if c, l, ok := colLitPair(&b); ok {
				for i, cj := range cjs {
					if used[i] && cj.col == c && cj.op == b.Op && keyString(cj.lit) == keyString(l) {
						return
					}
				}
			}
		}
		rest = append(rest, e)
	}
	walk(where)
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
// scan covers exactly the entry keys whose encoded value tuple lies in
// [lo, hi).
func indexScanRange(table, indexName string, lo, hi []byte) (scanLo, scanHi []byte) {
	rawBase := indexPrefix(table, indexName)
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
	scanLo, scanHi := indexScanRange(t.Name, idx.Name, lo, hi)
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
	scanLo, scanHi := indexScanRange(t.Name, idx.Name, lo, hi)
	var n int64
	_ = e.db.ScanLatest(scanLo, scanHi, func(_, _ []byte) bool {
		n++
		return true
	})
	return n
}

// maintainIndex writes/deletes index entries for one row transition
// (oldRow=nil insert; newRow=nil delete; both = update / PK move). A tuple
// containing NULL is never indexed — a NULL in any column means the row has
// no entry in that index.
func (e *Engine) maintainIndex(t *Table, oldRow, newRow Row) error {
	for _, idx := range t.Indexes {
		oldVals, oldOK := indexTuple(t, &idx, oldRow)
		if oldRow != nil && oldOK {
			if err := e.deleteRowEntriesForIndex(t, &idx, oldVals, pkColValue(oldRow, t)); err != nil {
				return err
			}
		}
		if newRow != nil {
			newVals, ok := indexTuple(t, &idx, newRow)
			if !ok {
				continue
			}
			pk := pkColValue(newRow, t)
			pkc := pkString(pk)
			if idx.Unique {
				if taken, err := e.uniqueIndexTaken(t, &idx, encodeIndexTuple(newVals), pkc); err != nil {
					return err
				} else if taken {
					return fmt.Errorf("sql: duplicate key value (%v) violates UNIQUE index %q", joinValues(newVals), idx.Name)
				}
			}
			if err := e.db.AutocommitPut(indexEntryKey(t.Name, idx.Name, newVals, pk), []byte(pkc)); err != nil {
				return err
			}
		}
	}
	return nil
}

// indexTuple extracts the indexed column values of a row; ok=false when the
// row is nil or any indexed column is NULL (such rows have no entry).
func indexTuple(t *Table, idx *IndexDef, row Row) ([]Value, bool) {
	if row == nil {
		return nil, false
	}
	vals := make([]Value, len(idx.Cols))
	for i, c := range idx.Cols {
		ci := colIndex(t, c)
		if ci < 0 || row[ci] == nil {
			return nil, false
		}
		vals[i] = row[ci]
	}
	return vals, true
}

func joinValues(vals []Value) string {
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = fmt.Sprint(v)
	}
	return strings.Join(parts, ", ")
}

// uniqueIndexTaken reports whether another row already holds the encoded
// value tuple in a UNIQUE index (scan of the one-value range; our own
// entries don't count).
func (e *Engine) uniqueIndexTaken(t *Table, idx *IndexDef, enc []byte, pk string) (bool, error) {
	if len(enc) == 0 {
		return false, nil
	}
	lo, hi := indexScanRange(t.Name, idx.Name, enc, incrementBytes(enc))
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
		vals, ok := indexTuple(t, &idx, row)
		if !ok {
			continue
		}
		if err := e.deleteRowEntriesForIndex(t, &idx, vals, pkColValue(row, t)); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) deleteRowEntriesForIndex(t *Table, idx *IndexDef, vals []Value, pk Value) error {
	if vals == nil {
		return nil
	}
	return e.db.AutocommitDelete(indexEntryKey(t.Name, idx.Name, vals, pk))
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
	for _, c := range s.Cols {
		if colIndex(t, c) < 0 {
			return fmt.Errorf("sql: unknown column %q", c)
		}
	}
	if len(s.Cols) == 0 {
		return fmt.Errorf("sql: index needs at least one column")
	}
	for _, idx := range t.Indexes {
		if idx.Name == s.Name {
			return fmt.Errorf("sql: index %q already exists", s.Name)
		}
	}
	def := IndexDef{Name: s.Name, Cols: s.Cols, Unique: s.Unique}

	var backfillErr error
	err := e.db.ScanLatest(tablePrefix(t.Name), incrementBytes(tablePrefix(t.Name)), func(_, v []byte) bool {
		row, derr := decodeRow(v, t)
		if derr != nil {
			backfillErr = derr
			return false
		}
		vals, ok := indexTuple(t, &def, row)
		if !ok {
			return true
		}
		pk := pkColValue(row, t)
		pkc := pkString(pk)
		if s.Unique {
			if taken, err := e.uniqueIndexTaken(t, &def, encodeIndexTuple(vals), pkc); err != nil {
				backfillErr = err
				return false
			} else if taken {
				backfillErr = fmt.Errorf("sql: duplicate key value (%v) violates UNIQUE index %q", joinValues(vals), s.Name)
				return false
			}
		}
		if perr := e.db.AutocommitPut(indexEntryKey(t.Name, s.Name, vals, pk), []byte(pkc)); perr != nil {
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

	t.Indexes = append(t.Indexes, def)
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
	if err := e.deleteIndexEntries(t, target.Name); err != nil {
		return err
	}
	t.Indexes = append(t.Indexes[:pos], t.Indexes[pos+1:]...)
	raw, err := json.Marshal(t)
	if err != nil {
		return err
	}
	return e.db.AutocommitPut([]byte("c:"+t.Name), raw)
}

func (e *Engine) deleteIndexEntries(t *Table, indexName string) error {
	lo, hi := indexScanRange(t.Name, indexName, nil, nil)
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
		if err := e.deleteIndexEntries(t, idx.Name); err != nil {
			return err
		}
	}
	return nil
}
