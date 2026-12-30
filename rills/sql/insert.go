package main

import (
	"regexp"
	"slices"
	"strings"
)

// maxPlaceholders is the most placeholders one MySQL statement may have.
const maxPlaceholders = 65535

// The bounds of one SQL Server statement: the rows of a VALUES list, and the
// parameters, of which a request may have 2100; two are the statement itself
// and the list of its parameters' types.
const (
	sqlserverMaxRows   = 1000
	sqlserverMaxParams = 2100 - 2
)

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

// sqlserverRows is how many rows go into one statement of SQL Server.
func (ins *insert) sqlserverRows() int {
	return max(1, min(sqlserverMaxRows, sqlserverMaxParams/len(ins.columns)))
}

// brackets quotes a name, each part of schema.table on its own, as SQL Server
// does whatever the session's QUOTED_IDENTIFIER.
func brackets(name string) string {
	parts := strings.Split(name, ".")
	for i, p := range parts {
		parts[i] = "[" + strings.ReplaceAll(p, "]", "]]") + "]"
	}
	return strings.Join(parts, ".")
}

// collationRE is what a collation's name may be: it comes from the server and
// goes into a statement.
var collationRE = regexp.MustCompile(`^[A-Za-z0-9_]+$`)

// sqlserverSQL writes n rows with one statement; cols are what the table says
// of the columns. MERGE refuses a key that comes twice among its rows, so one
// row of each key is taken: the last one for an update, the first one for
// ignore, which is what is left when they are written one after another. The
// server compares the keys, as the key column does.
func (ins *insert) sqlserverSQL(cols []mssqlColumn, n int) string {
	names := make([]string, len(ins.columns))
	for i, c := range ins.columns {
		names[i] = brackets(c)
	}
	list := strings.Join(names, ", ")
	merge := ins.onConflict != conflictError
	var values strings.Builder
	p := 0
	for i := range n {
		if i > 0 {
			values.WriteString(", ")
		}
		values.WriteString("(")
		if merge {
			values.WriteString(itoa(i) + ", ")
		}
		for j := range ins.columns {
			if j > 0 {
				values.WriteString(", ")
			}
			p++
			ph := "@p" + itoa(p)
			if cols[j].cast != "" {
				ph = "CAST(" + ph + " AS " + cols[j].cast + ")"
			}
			values.WriteString(ph)
		}
		values.WriteString(")")
	}
	if !merge {
		return "INSERT INTO " + brackets(ins.table) + " (" + list + ") VALUES " + values.String()
	}
	var on, part []string
	for _, k := range ins.keys {
		q := brackets(k)
		on = append(on, "t."+q+" = s."+q)
		if c := cols[slices.Index(ins.columns, k)].collation; collationRE.MatchString(c) {
			q += " COLLATE " + c
		}
		part = append(part, q)
	}
	order, source := "ASC", make([]string, len(names))
	if ins.onConflict == conflictUpdate {
		order = "DESC"
	}
	for i, q := range names {
		source[i] = "s." + q
	}
	// A column written has no - in its name, so these two are never one.
	const row, nth = "[runnel-row]", "[runnel-nth]"
	var b strings.Builder
	b.WriteString("MERGE INTO " + brackets(ins.table) + " WITH (HOLDLOCK) AS t USING (SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY " +
		strings.Join(part, ", ") + " ORDER BY " + row + " " + order + ") AS " + nth + " FROM (VALUES " + values.String() + ") AS v (" + row + ", " + list + ")) AS r WHERE " +
		nth + " = 1) AS s ON " + strings.Join(on, " AND "))
	if set := ins.updated(); ins.onConflict == conflictUpdate && len(set) > 0 {
		for i, c := range set {
			q := brackets(c)
			set[i] = "t." + q + " = s." + q
		}
		b.WriteString(" WHEN MATCHED THEN UPDATE SET " + strings.Join(set, ", "))
	}
	b.WriteString(" WHEN NOT MATCHED THEN INSERT (" + list + ") VALUES (" + strings.Join(source, ", ") + ");")
	return b.String()
}
