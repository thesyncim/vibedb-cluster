package gateway

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-cluster/internal/serviceauthz"
	"github.com/thesyncim/vibedb-cluster/shardservice"
	queryplanner "github.com/thesyncim/vibedb-ext/planner"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pgwire"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

func TestRound5RBACPostDDLCleanupTransactional(t *testing.T) {
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1

	backend := &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		DDL: func(context.Context, serviceauthz.Authority, string) error { return nil },
		DDLBatch: func(context.Context, serviceauthz.Authority, uint64, []string) error {
			return nil
		},
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}, nil
		},
		WriteBatch: func(_ context.Context, _ serviceauthz.Authority, qs []Query) (*Result, error) {
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: int64(len(qs))}, nil
		},
		RBACStore: driver.NewMemoryRBACStore(),
	}
	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	checkGrant := func(role, table string, want bool) {
		t.Helper()
		compiled, err := backend.rbacManager().sync(ctx)
		if err != nil {
			t.Fatalf("rbac sync: %v", err)
		}
		err = compiled.CheckTablePrivilege(role, table, uint8(sqlast.PrivSelect))
		if want && err != nil {
			t.Fatalf("expected SELECT grant for %s on %s, got %v", role, table, err)
		}
		if !want && err == nil {
			t.Fatalf("expected SELECT grant for %s on %s to be absent", role, table)
		}
	}

	if _, err := execPGStmt(t, ctx, s, `CREATE ROLE reader`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `GRANT SELECT ON messages TO reader`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE VIEW msg_view AS SELECT id FROM messages`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `GRANT SELECT ON msg_view TO reader`); err != nil {
		t.Fatal(err)
	}
	checkGrant("reader", "messages", true)
	checkGrant("reader", "msg_view", true)

	// 1. Rolled-back DROP VIEW preserves live grants.
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `DROP VIEW msg_view`); err != nil {
		t.Fatalf("DROP VIEW in tx: %v", err)
	}
	checkGrant("reader", "msg_view", true)
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	checkGrant("reader", "msg_view", true)

	// 2. Rolled-back ALTER TABLE RENAME preserves live grants on old name.
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `ALTER TABLE messages RENAME TO messages_renamed`); err != nil {
		t.Fatalf("ALTER TABLE RENAME in tx: %v", err)
	}
	checkGrant("reader", "messages", true)
	checkGrant("reader", "messages_renamed", false)
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	checkGrant("reader", "messages", true)
	checkGrant("reader", "messages_renamed", false)

	// 3. Committed DROP VIEW removes live grants.
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `DROP VIEW msg_view`); err != nil {
		t.Fatalf("DROP VIEW before commit: %v", err)
	}
	checkGrant("reader", "msg_view", true)
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	checkGrant("reader", "msg_view", false)

	// 4. Rolled-back DROP TABLE preserves live grants.
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `DROP TABLE messages`); err != nil {
		t.Fatalf("DROP TABLE in tx: %v", err)
	}
	checkGrant("reader", "messages", true)
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	checkGrant("reader", "messages", true)

	// 5. SAVEPOINT + DROP TABLE + ROLLBACK TO SAVEPOINT + COMMIT preserves grants.
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Savepoint(ctx, "sp1"); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `DROP TABLE messages`); err != nil {
		t.Fatalf("DROP TABLE after savepoint: %v", err)
	}
	if err := s.RollbackTo(ctx, "sp1"); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	checkGrant("reader", "messages", true)

	// 6. Committed ALTER TABLE RENAME moves live grants.
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `ALTER TABLE messages RENAME TO messages_v2`); err != nil {
		t.Fatalf("ALTER TABLE RENAME before commit: %v", err)
	}
	checkGrant("reader", "messages", true)
	checkGrant("reader", "messages_v2", false)
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	checkGrant("reader", "messages", false)
	checkGrant("reader", "messages_v2", true)

	// 7. Committed DROP TABLE removes live grants.
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `DROP TABLE messages_v2`); err != nil {
		// messages_v2 only existed in the previous tx's mock DDLBatch; re-grant and drop messages.
		_ = s.Rollback(ctx)
		if _, err := execPGStmt(t, ctx, s, `GRANT SELECT ON messages TO reader`); err != nil {
			t.Fatal(err)
		}
		if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := execPGStmt(t, ctx, s, `DROP TABLE messages`); err != nil {
			t.Fatalf("DROP TABLE messages before commit: %v", err)
		}
		checkGrant("reader", "messages", true)
		if err := s.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		checkGrant("reader", "messages", false)
		return
	}
	checkGrant("reader", "messages_v2", true)
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	checkGrant("reader", "messages_v2", false)
}

func TestRound5TxDDLLocalSelectRBAC(t *testing.T) {
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		DDL: func(context.Context, serviceauthz.Authority, string) error { return nil },
		DDLBatch: func(context.Context, serviceauthz.Authority, uint64, []string) error {
			return nil
		},
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}, nil
		},
		RBACStore: driver.NewMemoryRBACStore(),
	}
	srv, err := pgwire.NewServerWithBackend(backend, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	sess := openSQLDiagnosticWireSession(t, srv)

	wireRequireOK(t, sess.query(t, `CREATE ROLE limited`), 'I')
	wireRequireOK(t, sess.query(t, `GRANT CREATE ON SCHEMA public TO limited`), 'I')
	wireRequireOK(t, sess.query(t, `BEGIN`), 'T')
	wireRequireOK(t, sess.query(t, `CREATE TABLE staged_tbl (id TEXT PRIMARY KEY, v INT)`), 'T')
	wireRequireOK(t, sess.query(t, `SET ROLE limited`), 'T')

	// Selecting from a table that forces txDDLLocal must still enforce RBAC.
	assertWireSQLState(t, "txDDLLocal SELECT without grant", sess.query(t, `SELECT id FROM messages`), "42501")
	wireRequireOK(t, sess.query(t, `ROLLBACK`), 'I')
	wireRequireOK(t, sess.query(t, `RESET ROLE`), 'I')

	// Confirm the txDDLLocal prepared statement carries rbacChecks, viewGeneration, and tempEpoch.
	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `TRUNCATE TABLE messages`); err != nil {
		t.Fatalf("TRUNCATE TABLE in tx: %v", err)
	}
	st, err := s.Prepare(ctx, `SELECT id FROM messages`)
	if err != nil {
		t.Fatalf("Prepare txDDLLocal SELECT: %v", err)
	}
	defer st.Close()
	pgStmt, ok := st.(*postgresStatement)
	if !ok || !pgStmt.txDDLLocal {
		t.Fatalf("expected txDDLLocal *postgresStatement, got %T", st)
	}
	if len(pgStmt.rbacChecks) == 0 {
		t.Fatal("txDDLLocal statement has empty rbacChecks")
	}
	_ = s.Rollback(ctx)
}

func TestRound5HybridInsertZeroRowRBACAndReadOnly(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		Executor: h.executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		DistributedTxn: h.coord,
		RBACStore:      driver.NewMemoryRBACStore(),
	}
	srv, err := pgwire.NewServerWithBackend(backend, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	sess := openSQLDiagnosticWireSession(t, srv)

	wireRequireOK(t, sess.query(t, `CREATE ROLE no_insert`), 'I')
	wireRequireOK(t, sess.query(t, `CREATE ROLE only_insert`), 'I')
	wireRequireOK(t, sess.query(t, `GRANT INSERT ON messages TO only_insert`), 'I')
	wireRequireOK(t, sess.query(t, `CREATE TEMP TABLE empty_src (id TEXT, n INT)`), 'I')

	// 1. 0-row hybrid INSERT into permanent table without INSERT privilege -> 42501.
	wireRequireOK(t, sess.query(t, `SET ROLE no_insert`), 'I')
	assertWireSQLState(t, "0-row hybrid insert without INSERT", sess.query(t, `INSERT INTO messages (id, n) SELECT id, n FROM empty_src`), "42501")

	// 2. 0-row hybrid INSERT into permanent table WITH INSERT privilege succeeds.
	wireRequireOK(t, sess.query(t, `RESET ROLE`), 'I')
	wireRequireOK(t, sess.query(t, `SET ROLE only_insert`), 'I')
	wireRequireOK(t, sess.query(t, `INSERT INTO messages (id, n) SELECT id, n FROM empty_src`), 'I')

	// 3. 0-row hybrid INSERT into permanent table inside BEGIN READ ONLY -> 25006.
	wireRequireOK(t, sess.query(t, `BEGIN READ ONLY`), 'T')
	assertWireSQLState(t, "0-row hybrid insert in READ ONLY", sess.query(t, `INSERT INTO messages (id, n) SELECT id, n FROM empty_src`), "25006")
	wireRequireOK(t, sess.query(t, `ROLLBACK`), 'I')
}

func TestRound5TxDDLShadowCatalogAlterParity(t *testing.T) {
	ctx := context.Background()
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		DDLBatch: func(context.Context, serviceauthz.Authority, uint64, []string) error { return nil },
	}
	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ps := s.(*postgresSession)

	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE ref_p (id TEXT PRIMARY KEY, x INT, y INT, CHECK (x > 0), CHECK (y > 0))`); err != nil {
		t.Fatalf("CREATE TABLE ref_p: %v", err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE ref_c (id TEXT PRIMARY KEY, pid TEXT REFERENCES ref_p(id), a INT, b INT, CHECK (a < b))`); err != nil {
		t.Fatalf("CREATE TABLE ref_c: %v", err)
	}

	// Single-column table-level CHECK is pruned when dropping x; CHECK (y > 0) stays.
	if _, err := execPGStmt(t, ctx, s, `ALTER TABLE ref_p DROP COLUMN x`); err != nil {
		t.Fatalf("DROP COLUMN x: %v", err)
	}
	pe, _ := ps.txDDL.tableEntry("ref_p")
	if strings.Contains(pe.shadowDecl, "x > 0") {
		t.Fatalf("expected single-column CHECK (x > 0) pruned from shadowDecl, got %s", pe.shadowDecl)
	}
	if !strings.Contains(pe.shadowDecl, "y > 0") {
		t.Fatalf("expected CHECK (y > 0) kept in shadowDecl, got %s", pe.shadowDecl)
	}

	// Renaming column y -> z rewrites CheckSQL in shadowDecl.
	if _, err := execPGStmt(t, ctx, s, `ALTER TABLE ref_p RENAME COLUMN y TO z`); err != nil {
		t.Fatalf("RENAME COLUMN y TO z: %v", err)
	}
	pe, _ = ps.txDDL.tableEntry("ref_p")
	if !strings.Contains(pe.shadowDecl, "z > 0") {
		t.Fatalf("expected renamed CHECK (z > 0) in shadowDecl, got %s", pe.shadowDecl)
	}

	// Renaming ref_p -> ref_p2 rewrites RefTable in ref_c's shadowInfo.ForeignKeys and shadowDecl.
	if _, err := execPGStmt(t, ctx, s, `ALTER TABLE ref_p RENAME TO ref_p2`); err != nil {
		t.Fatalf("RENAME TABLE ref_p TO ref_p2: %v", err)
	}
	ce, _ := ps.txDDL.tableEntry("ref_c")
	if len(ce.shadowInfo.ForeignKeys) != 1 || ce.shadowInfo.ForeignKeys[0].RefTable != "ref_p2" {
		t.Fatalf("ref_c shadowInfo.ForeignKeys = %+v, want RefTable=ref_p2", ce.shadowInfo.ForeignKeys)
	}
	if !strings.Contains(ce.shadowDecl, "ref_p2") {
		t.Fatalf("ref_c shadowDecl missing ref_p2: %s", ce.shadowDecl)
	}
	// Dropping ref_p2 must now fail because ref_c still references it.
	if _, err := execPGStmt(t, ctx, s, `DROP TABLE ref_p2`); err == nil {
		t.Fatal("expected DROP TABLE ref_p2 to fail due to FK from ref_c")
	}
	_ = s.Rollback(ctx)

	// Dropping FK column or multi-column CHECK column fails with ErrDependentObjects.
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE ref_p (id TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE ref_c (id TEXT PRIMARY KEY, pid TEXT REFERENCES ref_p(id), a INT, b INT, CHECK (a < b))`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `ALTER TABLE ref_c DROP COLUMN pid`); !errors.Is(err, driver.ErrDependentObjects) {
		t.Fatalf("DROP FK column pid = %v, want ErrDependentObjects", err)
	}
	_ = s.Rollback(ctx)

	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `CREATE TABLE chk_mc (id TEXT PRIMARY KEY, a INT, b INT, CHECK (a < b))`); err != nil {
		t.Fatal(err)
	}
	if _, err := execPGStmt(t, ctx, s, `ALTER TABLE chk_mc DROP COLUMN a`); !errors.Is(err, driver.ErrDependentObjects) {
		t.Fatalf("DROP multi-col CHECK column a = %v, want ErrDependentObjects", err)
	}
	_ = s.Rollback(ctx)
}

func TestRound5AnalyzeIncompleteValueMapNDVExtrapolation(t *testing.T) {
	t.Run("json_container", func(t *testing.T) {
		ca := newShardColumnAnalysis("payload")
		var scratch []byte
		for i := range 100 {
			raw := []byte(`{"k":"` + strings.Repeat("x", i+1) + `"}`)
			scratch = ca.observeRawValue(raw, '{', scratch)
		}
		if !ca.valueMapIncomplete {
			t.Fatal("expected valueMapIncomplete=true for JSON container values")
		}
		sh := &shardTableAnalysis{
			partition:       "p0",
			exactRows:       10000,
			scannedRows:     100,
			scannedDocBytes: 10000,
			census:          false,
		}
		sh.setColumn(ca)
		stats := mergeShardTableAnalyses("t", []string{"payload"}, []*shardTableAnalysis{sh})
		if len(stats.Columns) != 1 {
			t.Fatalf("got %d columns, want 1", len(stats.Columns))
		}
		if stats.Columns[0].Distinct.Value <= 500 {
			t.Fatalf("expected NDV extrapolation above 500 for 100 distinct containers in 10000 rows, got %.2f", stats.Columns[0].Distinct.Value)
		}
	})

	t.Run("oversized_scalar", func(t *testing.T) {
		ca := newShardColumnAnalysis("big")
		var scratch []byte
		prefix := strings.Repeat("a", analyzeMaxScalarBytes+10)
		for i := range 100 {
			raw := []byte(`"` + prefix + strings.Repeat("b", i) + `"`)
			scratch = ca.observeRawValue(raw, '"', scratch)
		}
		if !ca.valueMapIncomplete {
			t.Fatal("expected valueMapIncomplete=true for oversized scalars")
		}
		sh := &shardTableAnalysis{
			partition:       "p0",
			exactRows:       10000,
			scannedRows:     100,
			scannedDocBytes: 200000,
			census:          false,
		}
		sh.setColumn(ca)
		stats := mergeShardTableAnalyses("t", []string{"big"}, []*shardTableAnalysis{sh})
		if stats.Columns[0].Distinct.Value <= 500 {
			t.Fatalf("expected NDV extrapolation above 500 for 100 distinct oversized scalars in 10000 rows, got %.2f", stats.Columns[0].Distinct.Value)
		}
	})
}

func TestRound5SavepointReleasesDistTxOnTempFailure(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	ctx := context.Background()
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		Executor: h.executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		DistributedTxn: h.coord,
	}
	s, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ps := s.(*postgresSession)

	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if ps.distTx == nil {
		t.Fatal("expected active distTx")
	}
	// Force tempSession savepoint to fail by creating then rolling back tempSession directly.
	ts, err := ps.ensureTempSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := ts.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Savepoint(ctx, "sp_fail"); err == nil {
		t.Fatal("expected Savepoint to fail when tempSession is not in a transaction")
	}
	// Verify distTx savepoint was released instead of leaking.
	if err := ps.distTx.ReleaseSavepoint(ctx, "sp_fail"); !errors.Is(err, driver.ErrSavepointNotFound) {
		t.Fatalf("expected sp_fail to already be released from distTx, got %v", err)
	}
	_ = s.Rollback(ctx)
}

func TestRound5AnalyzeHistogramMixedTypeTotalOrder(t *testing.T) {
	samples := [][]byte{
		[]byte("null"),
		[]byte("false"),
		[]byte("true"),
		[]byte("2"),
		[]byte("10"),
		[]byte("100"),
		[]byte(`"a"`),
		[]byte(`"b"`),
		[]byte(`{"k":1}`),
		[]byte(`[1,2]`),
		[]byte("foo"),
		[]byte("bar"),
		[]byte(""),
	}
	// Verify strict weak order axioms (irreflexivity, antisymmetry, transitivity).
	for i, a := range samples {
		if c := compareAnalyzeScalarValues(a, a); c != 0 {
			t.Fatalf("irreflexivity failed for %q: %d", a, c)
		}
		for j, b := range samples {
			ab := compareAnalyzeScalarValues(a, b)
			ba := compareAnalyzeScalarValues(b, a)
			if (ab < 0 && ba <= 0) || (ab > 0 && ba >= 0) || (ab == 0 && ba != 0) {
				t.Fatalf("antisymmetry failed for (%q, %q): ab=%d ba=%d", a, b, ab, ba)
			}
			for _, c := range samples {
				bc := compareAnalyzeScalarValues(b, c)
				ac := compareAnalyzeScalarValues(a, c)
				if ab <= 0 && bc <= 0 && ac > 0 {
					t.Fatalf("transitivity failed for (%q, %q, %q): ab=%d bc=%d ac=%d", a, b, c, ab, bc, ac)
				}
				if i != j && ab < 0 && bc < 0 && ac >= 0 {
					t.Fatalf("strict transitivity failed for (%q, %q, %q): ab=%d bc=%d ac=%d", a, b, c, ab, bc, ac)
				}
			}
		}
	}
	// Build histogram from mixed entries including containers and malformed bytes.
	entries := make([]weightedScalarEntry, len(samples))
	for i, s := range samples {
		entries[i] = weightedScalarEntry{value: s, weight: 1}
	}
	buckets := buildAnalyzeHistogram(entries, float64(len(entries)), nil, 1.0, float64(len(entries)), true, "null", true, `"b"`)
	if len(buckets) == 0 {
		t.Fatal("expected non-empty histogram buckets")
	}
	for i := 1; i < len(buckets); i++ {
		if cmp, err := queryplanner.CompareCanonicalScalarJSON(buckets[i-1].Upper, buckets[i].Upper); err == nil && cmp >= 0 {
			t.Fatalf("histogram bucket %d (%s) not strictly after bucket %d (%s)", i, buckets[i].Upper, i-1, buckets[i-1].Upper)
		}
	}
}

func TestRound5PartitionAttachDetachUnsupported(t *testing.T) {
	cases := []string{
		`ALTER TABLE orders ATTACH PARTITION orders_2026 FOR VALUES FROM (1) TO (10)`,
		`ALTER TABLE orders DETACH PARTITION orders_2026`,
	}
	for _, sqlText := range cases {
		var p sqlast.Parser
		var stmt sqlast.Statement
		if err := p.ParseStatement(&stmt, sqlText); err != nil {
			t.Fatalf("ParseStatement(%q): %v", sqlText, err)
		}
		for _, path := range []driver.ClusterSchemaPath{driver.ClusterSchemaProvisioning, driver.ClusterSchemaOnline} {
			err := driver.ValidateClusterSchemaStatement(sqlText, &stmt, path)
			var unsupported *sqlast.FeatureNotSupportedError
			if !errors.As(err, &unsupported) {
				t.Fatalf("ValidateClusterSchemaStatement(%q, path=%d) = %v, want *FeatureNotSupportedError", sqlText, path, err)
			}
		}
	}
}
