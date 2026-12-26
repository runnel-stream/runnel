package main

import "testing"

func TestInsertSQL(t *testing.T) {
	ab := []string{"id", "a", "b"}
	for _, tc := range []struct {
		name        string
		ins         insert
		n           int
		pg, mysqlTo string
	}{
		{"error", insert{table: "t", columns: ab, onConflict: conflictError}, 2,
			`INSERT INTO "t" ("id", "a", "b") VALUES ($1, $2, $3)`,
			"INSERT INTO `t` (`id`, `a`, `b`) VALUES (?, ?, ?), (?, ?, ?)"},
		{"ignore", insert{table: "s.t", columns: ab, onConflict: conflictIgnore}, 1,
			`INSERT INTO "s"."t" ("id", "a", "b") VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
			"INSERT IGNORE INTO `s`.`t` (`id`, `a`, `b`) VALUES (?, ?, ?)"},
		{"ignore with keys", insert{table: "t", columns: ab, onConflict: conflictIgnore, keys: []string{"id"}}, 1,
			`INSERT INTO "t" ("id", "a", "b") VALUES ($1, $2, $3) ON CONFLICT ("id") DO NOTHING`,
			"INSERT IGNORE INTO `t` (`id`, `a`, `b`) VALUES (?, ?, ?)"},
		{"update", insert{table: "t", columns: ab, onConflict: conflictUpdate, keys: []string{"id", "a"}}, 1,
			`INSERT INTO "t" ("id", "a", "b") VALUES ($1, $2, $3) ON CONFLICT ("id", "a") DO UPDATE SET "b" = EXCLUDED."b"`,
			"INSERT INTO `t` (`id`, `a`, `b`) VALUES (?, ?, ?) ON DUPLICATE KEY UPDATE `b` = VALUES(`b`)"},
		{"update, only keys", insert{table: "t", columns: []string{"id"}, onConflict: conflictUpdate, keys: []string{"id"}}, 1,
			`INSERT INTO "t" ("id") VALUES ($1) ON CONFLICT ("id") DO NOTHING`,
			"INSERT INTO `t` (`id`) VALUES (?) ON DUPLICATE KEY UPDATE `id` = `id`"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.ins.postgresSQL(); got != tc.pg {
				t.Errorf("postgres\n%s\nwant\n%s", got, tc.pg)
			}
			if got := tc.ins.mysqlSQL(tc.n); got != tc.mysqlTo {
				t.Errorf("mysql\n%s\nwant\n%s", got, tc.mysqlTo)
			}
		})
	}
}

func TestQuoteIdent(t *testing.T) {
	if got := quoteIdent(`a"b.c`, `"`); got != `"a""b"."c"` {
		t.Errorf("got %s", got)
	}
	for name, ok := range map[string]bool{"id": true, "_x$1": true, "1a": false, "a b": false, `a"`: false, "a`": false, "a;b": false,
		"": false, "é": false, "a\n": false, "a.b": false, "a-b": false} {
		if got := checkColumns([]string{name}) == nil; got != ok {
			t.Errorf("%q accepted: %v, want %v", name, got, ok)
		}
	}
}
