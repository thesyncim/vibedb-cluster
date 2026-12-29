package gateway

import (
	"fmt"
	"slices"
	"testing"
)

// A cluster doesn't run a write inside WITH; it refuses those before anything
// is written. UPDATE ... FROM ... RETURNING (including source columns) runs
// through the interactive transaction path and returns the joined values.
func TestPGWireRefusesWritesItWouldLose(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	sess := openSQLDiagnosticWireSession(t, h.server)
	wireRequireOK(t, sess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1), ('%s', 2)`, h.leftKey, h.rightKey)), 'I')
	h.resetCounters()

	const gone = `WITH d AS (DELETE FROM messages RETURNING id) SELECT id FROM d`
	for _, q := range []string{
		gone,
		`WITH n AS (INSERT INTO messages (id, n) VALUES ('new', 1) RETURNING id) SELECT id FROM n`,
		`WITH u AS (UPDATE messages SET n = 9 RETURNING id, n) SELECT id, n FROM u`,
		`WITH d AS (DELETE FROM messages) SELECT 1`,
		`EXPLAIN ` + gone,
		`EXPLAIN ANALYZE ` + gone,
		`SELECT * FROM (` + gone + `) q`,
		`SELECT 1 WHERE EXISTS (` + gone + `)`,
		`SELECT id FROM messages WHERE id IN (` + gone + `)`,
		`INSERT INTO messages (id, n) SELECT id, 1 FROM (` + gone + `) q`,
		`INSERT INTO messages (id, n) WITH d AS (DELETE FROM messages RETURNING id) SELECT id, 1 FROM d`,
		`UPDATE messages SET n = 0 WHERE id IN (` + gone + `)`,
		`DELETE FROM messages WHERE id IN (` + gone + `)`,
		`CREATE VIEW lost AS ` + gone,
		`CREATE TABLE lost AS ` + gone,
		`CREATE TEMP TABLE lost AS ` + gone,
		`COPY (` + gone + `) TO STDOUT`,
	} {
		assertWireSQLState(t, q, sess.query(t, q), "0A000")
		assertWireSQLState(t, "extended "+q, sess.extendedQuery(t, q), "0A000")
		wireRequireOK(t, sess.query(t, `BEGIN`), 'T')
		assertWireSQLState(t, "transaction "+q, sess.query(t, q), "0A000")
		wireRequireOK(t, sess.query(t, `ROLLBACK`), 'I')
	}
	for _, q := range []string{
		`WITH d AS (DELETE FROM messages WHERE id = $1 RETURNING id) SELECT id FROM d`,
		`WITH d AS (DELETE FROM messages WHERE id = $1 RETURNING id) SELECT id FROM d WHERE id = $1`,
	} {
		assertWireSQLState(t, q, sess.extendedQuery(t, q, h.leftKey), "0A000")
	}
	if n := h.stageCalls.Load() + h.singleHits.Load(); n != 0 {
		t.Fatalf("refused statements wrote %d times", n)
	}
	if rows := wireRows(t, sess.query(t, `SELECT n FROM messages ORDER BY n`)); len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "2" {
		t.Fatalf("rows afterwards = %v", rows)
	}

	// UPDATE ... FROM ... RETURNING returns target and FROM source columns.
	wantByID := map[string]string{h.leftKey: "1", h.rightKey: "2"}
	for _, q := range []string{
		`UPDATE messages AS m SET n = s.n FROM messages AS s WHERE s.id = m.id RETURNING m.id, s.n AS other`,
	} {
		for _, mode := range []struct {
			name string
			msgs map[byte][][]byte
		}{
			{"simple", sess.query(t, q)},
			{"extended", sess.extendedQuery(t, q)},
		} {
			wireRequireOK(t, mode.msgs, 'I')
			if mode.name == "simple" {
				if cols := wireColumnNames(t, mode.msgs); !slices.Equal(cols, []string{"id", "other"}) {
					t.Fatalf("%s %s cols = %v", mode.name, q, cols)
				}
			}
			rows := wireRows(t, mode.msgs)
			if len(rows) != 2 {
				t.Fatalf("%s %s rows = %v, want 2 rows", mode.name, q, rows)
			}
			for _, r := range rows {
				id := r[0][1 : len(r[0])-1]
				if wantByID[id] != r[1] {
					t.Fatalf("%s %s row %v, want n=%s", mode.name, q, r, wantByID[id])
				}
			}
		}
	}
	paramMsgs := sess.extendedQuery(t, `UPDATE messages AS m SET n = s.n FROM messages AS s WHERE s.id = m.id AND m.id = $1 RETURNING m.id, s.n AS other`, h.leftKey)
	wireRequireOK(t, paramMsgs, 'I')
	if rows := wireRows(t, paramMsgs); len(rows) != 1 || rows[0][1] != "1" {
		t.Fatalf("parameterized UPDATE FROM RETURNING = %v, want [[%q 1]]", rows, h.leftKey)
	}
	srcOnlyMsgs := sess.query(t, `UPDATE messages AS m SET n = s.n FROM messages AS s WHERE s.id = m.id AND m.id = '`+h.leftKey+`' RETURNING s.id`)
	wireRequireOK(t, srcOnlyMsgs, 'I')
	if rows := wireRows(t, srcOnlyMsgs); len(rows) != 1 || rows[0][0] != `"`+h.leftKey+`"` {
		t.Fatalf("source-only UPDATE FROM RETURNING = %v, want [[%q]]", rows, h.leftKey)
	}

	// RETURNING the target's own columns still answers.
	got := wireRows(t, sess.query(t, `UPDATE messages AS m SET n = s.n + 1 FROM messages AS s WHERE s.id = m.id AND m.n = 1 RETURNING m.n`))
	if len(got) != 1 || got[0][0] != "2" {
		t.Fatalf("RETURNING the target's column = %v", got)
	}
}
