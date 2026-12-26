package main

import (
	"slices"
	"strings"
)

// maxPlaceholders is the most placeholders one MySQL statement may have.
const maxPlaceholders = 65535

// insert is what mode write does with each row.
type insert struct {
	table      string // table or schema.table, checked by identRE
	columns    []string
	onConflict string
	keys       []string
}

// quoteIdent quotes a name, each part of schema.table on its own. Names
// are checked by identRE before; quotes in them are doubled all the same.
func quoteIdent(name, q string) string {
	parts := strings.Split(name, ".")
	for i, p := range parts {
		parts[i] = q + strings.ReplaceAll(p, q, q+q) + q
	}
	return strings.Join(parts, ".")
}

func quoteAll(names []string, q string) []string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = quoteIdent(n, q)
	}
	return out
}

// updated are the columns that onConflict update sets: all but the keys.
func (ins *insert) updated() []string {
	return slices.DeleteFunc(slices.Clone(ins.columns), func(c string) bool { return slices.Contains(ins.keys, c) })
}

// postgresSQL inserts one row. A batch sends it once per row in one round
// trip, so the row at fault is known and a key may come twice in a batch
// (ON CONFLICT DO UPDATE refuses that within one statement).
func (ins *insert) postgresSQL() string {
	var b strings.Builder
	b.WriteString("INSERT INTO " + quoteIdent(ins.table, `"`) + " (" + strings.Join(quoteAll(ins.columns, `"`), ", ") + ") VALUES (")
	for i := range ins.columns {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString("$" + itoa(i+1))
	}
	b.WriteString(")")
	if ins.onConflict == conflictError {
		return b.String()
	}
	b.WriteString(" ON CONFLICT")
	if len(ins.keys) > 0 {
		b.WriteString(" (" + strings.Join(quoteAll(ins.keys, `"`), ", ") + ")")
	}
	set := quoteAll(ins.updated(), `"`)
	if ins.onConflict == conflictIgnore || len(set) == 0 {
		b.WriteString(" DO NOTHING")
		return b.String()
	}
	for i, c := range set {
		set[i] = c + " = EXCLUDED." + c
	}
	b.WriteString(" DO UPDATE SET " + strings.Join(set, ", "))
	return b.String()
}

// mysqlSQL inserts n rows with one statement.
func (ins *insert) mysqlSQL(n int) string {
	var b strings.Builder
	b.WriteString("INSERT ")
	if ins.onConflict == conflictIgnore {
		b.WriteString("IGNORE ")
	}
	b.WriteString("INTO " + quoteIdent(ins.table, "`") + " (" + strings.Join(quoteAll(ins.columns, "`"), ", ") + ") VALUES ")
	row := "(" + strings.TrimSuffix(strings.Repeat("?, ", len(ins.columns)), ", ") + ")"
	for i := range n {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(row)
	}
	if ins.onConflict != conflictUpdate {
		return b.String()
	}
	set := quoteAll(ins.updated(), "`")
	for i, c := range set {
		// VALUES() and not a row alias, which MariaDB does not know.
		set[i] = c + " = VALUES(" + c + ")"
	}
	if len(set) == 0 { // only keys: nothing to change
		k := quoteIdent(ins.keys[0], "`")
		set = []string{k + " = " + k}
	}
	b.WriteString(" ON DUPLICATE KEY UPDATE " + strings.Join(set, ", "))
	return b.String()
}
