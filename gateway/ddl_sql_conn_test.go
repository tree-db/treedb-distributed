package gateway_test

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"treedb.dev/protocol/pgwire"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/asyncmm"
	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/txn"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func seedTwoRegionStore(t *testing.T) *controlplane.MemoryStore {
	t.Helper()
	three := seedThreeRegionStore(t)
	st, _, err := three.Load(context.Background())
	if err != nil {
		t.Fatalf("Load 3-region store: %v", err)
	}
	for id, n := range st.Nodes {
		if n.EffectiveRegion() == "eu-central" {
			delete(st.Nodes, id)
		}
	}
	two := controlplane.NewMemoryStore()
	if _, err := two.CompareAndSwap(context.Background(), "", st); err != nil {
		t.Fatalf("seed 2-region store: %v", err)
	}
	return two
}

func assertPGWireSQLState(t *testing.T, res pgQueryResult, wantCode, label string) {
	t.Helper()
	if res.err == nil {
		t.Fatalf("%s: expected SQLSTATE %s, got nil error (tag=%q rows=%v)", label, wantCode, res.tag, res.rows)
	}
	if !strings.Contains(res.err.Error(), "C="+wantCode) {
		t.Fatalf("%s: expected SQLSTATE %s, got error %v", label, wantCode, res.err)
	}
}

func assertDriverSQLState(t *testing.T, err error, wantCode, label string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected SQLSTATE %s, got nil error", label, wantCode)
	}
	var sqlErr *tdbsql.SQLStateError
	if !errors.As(err, &sqlErr) || sqlErr.Code != wantCode {
		t.Fatalf("%s: expected SQLStateError %s, got %T: %v", label, wantCode, err, err)
	}
	if mapped := pgwire.MapError(err); mapped == nil || mapped.Code != wantCode {
		t.Fatalf("%s: pgwire.MapError = %+v, want code %s", label, mapped, wantCode)
	}
}

func TestDDLClassifiersAndUniqueIndexExtractor(t *testing.T) {
	cases := []struct {
		ddl        string
		wantAsync  bool
		wantLocale bool
	}{
		{
			ddl:        "ALTER TABLE orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW);",
			wantAsync:  true,
			wantLocale: false,
		},
		{
			ddl:        "-- lead\n/* outer /* nested */ */ alter table \"shop\".\"orders\" set locality async active-active conflict policy crdt force;",
			wantAsync:  true,
			wantLocale: false,
		},
		{
			ddl:        "ALTER TABLE orders SET LOCALITY ASYNC;",
			wantAsync:  true,
			wantLocale: false,
		},
		{
			ddl:        "ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east';",
			wantAsync:  false,
			wantLocale: true,
		},
		{
			ddl:        "/* c */ ALTER TABLE users SET LOCALITY REGIONAL BY ROW AS home_region",
			wantAsync:  false,
			wantLocale: true,
		},
		{
			ddl:        "ALTER TABLE flags SET LOCALITY GLOBAL;",
			wantAsync:  false,
			wantLocale: true,
		},
		{
			ddl:        "ALTER TABLE ledger SET LOCALITY MULTI REGION SURVIVE REGION FAILURE",
			wantAsync:  false,
			wantLocale: true,
		},
		{
			ddl:        "ALTER DATABASE app SURVIVE REGION FAILURE;",
			wantAsync:  false,
			wantLocale: true,
		},
		{
			ddl:        "ALTER DATABASE app SURVIVE ZONE FAILURE",
			wantAsync:  false,
			wantLocale: true,
		},
		{
			ddl:        "ALTER TABLE orders ADD COLUMN c INT;",
			wantAsync:  false,
			wantLocale: false,
		},
		{
			ddl:        "ALTER TABLE orders DROP COLUMN c;",
			wantAsync:  false,
			wantLocale: false,
		},
		{
			ddl:        "ALTER TABLE orders SET SCHEMA archive;",
			wantAsync:  false,
			wantLocale: false,
		},
		{
			ddl:        "ALTER DATABASE app RENAME TO app2;",
			wantAsync:  false,
			wantLocale: false,
		},
		{
			ddl:        "SELECT * FROM orders;",
			wantAsync:  false,
			wantLocale: false,
		},
		{
			ddl:        "",
			wantAsync:  false,
			wantLocale: false,
		},
	}

	for _, tc := range cases {
		gotAsync := gateway.IsAsyncConflictPolicyDDL(tc.ddl)
		gotLocale := gateway.IsLocalityDDL(tc.ddl)
		if gotAsync != tc.wantAsync || gotLocale != tc.wantLocale {
			t.Errorf("DDL %q: (async=%v, locality=%v), want (%v, %v)",
				tc.ddl, gotAsync, gotLocale, tc.wantAsync, tc.wantLocale)
		}
	}

	idxCases := []struct {
		ddl     string
		wantTbl string
		wantIdx string
		wantOK  bool
	}{
		{
			ddl:     "CREATE UNIQUE INDEX idx_users_email ON users (email);",
			wantTbl: "users",
			wantIdx: "idx_users_email",
			wantOK:  true,
		},
		{
			ddl:     `-- comment` + "\n" + `CREATE UNIQUE INDEX IF NOT EXISTS "idx_email" ON "public"."users" ("email");`,
			wantTbl: "public.users",
			wantIdx: "idx_email",
			wantOK:  true,
		},
		{
			ddl:     "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_code ON shop.orders USING btree (code)",
			wantTbl: "shop.orders",
			wantIdx: "idx_code",
			wantOK:  true,
		},
		{
			ddl:     "CREATE UNIQUE INDEX idx_tight ON users(email)",
			wantTbl: "users",
			wantIdx: "idx_tight",
			wantOK:  true,
		},
		{
			ddl:    "CREATE INDEX idx_nonunique ON users (email);",
			wantOK: false,
		},
		{
			ddl:    "CREATE TABLE users (id INT PRIMARY KEY, email TEXT);",
			wantOK: false,
		},
		{
			ddl:    `CREATE UNIQUE INDEX "" ON users (email);`,
			wantOK: false,
		},
		{
			ddl:    "CREATE UNIQUE INDEX idx_broken ON users;",
			wantOK: false,
		},
	}

	for _, tc := range idxCases {
		tbl, idx, ok := gateway.ExtractUniqueIndexFromCreateIndexSQL(tc.ddl)
		if ok != tc.wantOK || tbl != tc.wantTbl || idx != tc.wantIdx {
			t.Errorf("ExtractUniqueIndexFromCreateIndexSQL(%q) = (%q, %q, %v), want (%q, %q, %v)",
				tc.ddl, tbl, idx, ok, tc.wantTbl, tc.wantIdx, tc.wantOK)
		}
	}
}

func TestLocalityAndConflictPolicyDDL_SQLStateWrapping(t *testing.T) {
	ctx := t.Context()

	// 1. Insufficient regions wraps controlplane.ErrInsufficientRegions with SQLSTATE 22023.
	twoReg := seedTwoRegionStore(t)
	_, err := gateway.ApplyLocalityDDL(ctx, twoReg, "ALTER DATABASE app SURVIVE REGION FAILURE;")
	assertDriverSQLState(t, err, pgwire.SQLStateInvalidParameter, "ApplyLocalityDDL 2-region SURVIVE REGION")
	if !errors.Is(err, controlplane.ErrInsufficientRegions) {
		t.Fatalf("expected errors.Is(err, controlplane.ErrInsufficientRegions), got %v", err)
	}

	// 2. Guardrail violation wraps gateway.ErrConflictPolicyGuardrail with SQLSTATE 22023.
	threeReg := seedThreeRegionStore(t)
	schema := &gateway.TableSchemaConstraints{
		TableName:              "orders",
		UniqueSecondaryIndexes: []string{"idx_orders_code"},
	}
	_, err = gateway.ApplyAsyncConflictPolicyDDL(ctx, threeReg, schema,
		"ALTER TABLE orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD);")
	assertDriverSQLState(t, err, pgwire.SQLStateInvalidParameter, "ApplyAsyncConflictPolicyDDL guardrail")
	if !errors.Is(err, gateway.ErrConflictPolicyGuardrail) {
		t.Fatalf("expected errors.Is(err, gateway.ErrConflictPolicyGuardrail), got %v", err)
	}

	// 3. Invalid conflict policy wraps gateway.ErrInvalidConflictPolicy with SQLSTATE 22023.
	_, err = gateway.ApplyAsyncConflictPolicyDDL(ctx, threeReg, &gateway.TableSchemaConstraints{TableName: "orders"},
		"ALTER TABLE orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (NO_SUCH_POLICY);")
	assertDriverSQLState(t, err, pgwire.SQLStateInvalidParameter, "ApplyAsyncConflictPolicyDDL invalid policy")
	if !errors.Is(err, gateway.ErrInvalidConflictPolicy) {
		t.Fatalf("expected errors.Is(err, gateway.ErrInvalidConflictPolicy), got %v", err)
	}
}

func startSingleRangeProviderAndRouter(t *testing.T) (*rangeGatewayHostProvider, *gateway.RangeRouter) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	provider := newRangeGatewayHostProvider(t)
	t.Cleanup(provider.CloseAll)

	dir, err := rangedir.NewDirectory(controlplane.NewMemoryStore())
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	desc, _, err := dir.BootstrapInitialRange(ctx, rangedir.RangeDescriptor{
		RangeID:           1,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	})
	if err != nil {
		t.Fatalf("BootstrapInitialRange: %v", err)
	}
	if _, err := provider.mountRange(ctx, desc); err != nil {
		t.Fatalf("mountRange: %v", err)
	}
	cache := rangedir.NewRangeCache(dir)
	if err := cache.Refresh(ctx); err != nil {
		t.Fatalf("cache.Refresh: %v", err)
	}
	rr, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
		Cache:    cache,
		Provider: provider,
	})
	if err != nil {
		t.Fatalf("NewRangeRouter: %v", err)
	}
	return provider, rr
}

func TestPGWire_ReplicatedSQLConnector_LocalityAndConflictPolicyDDL(t *testing.T) {
	ctx := t.Context()

	// 1. MetadataStore == nil fails closed with SQLSTATE 0A000.
	t.Run("NilMetadataStoreFailsClosed", func(t *testing.T) {
		provider, _ := startSingleRangeProviderAndRouter(t)
		ps, err := gateway.StartProtocolServers(ctx, provider, gateway.ProtocolConfig{
			PGAddr: "127.0.0.1:0",
		})
		if err != nil {
			t.Fatalf("StartProtocolServers: %v", err)
		}
		defer func() { _ = ps.Close(context.Background()) }()

		c := dialPGTest(t, ps.PGAddr())
		defer func() { _ = c.Close() }()

		assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east'`),
			pgwire.SQLStateFeatureNotSupported, "replicated nil MetadataStore locality")
		assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`),
			pgwire.SQLStateFeatureNotSupported, "replicated nil MetadataStore conflict policy")
	})

	// 2. 2-region MetadataStore rejects SURVIVE REGION FAILURE with SQLSTATE 22023.
	t.Run("InsufficientRegions22023", func(t *testing.T) {
		provider, _ := startSingleRangeProviderAndRouter(t)
		twoReg := seedTwoRegionStore(t)
		ps, err := gateway.StartProtocolServers(ctx, provider, gateway.ProtocolConfig{
			PGAddr:        "127.0.0.1:0",
			MetadataStore: twoReg,
		})
		if err != nil {
			t.Fatalf("StartProtocolServers: %v", err)
		}
		defer func() { _ = ps.Close(context.Background()) }()

		c := dialPGTest(t, ps.PGAddr())
		defer func() { _ = c.Close() }()

		assertPGWireSQLState(t, c.SimpleQuery(`ALTER DATABASE app SURVIVE REGION FAILURE`),
			pgwire.SQLStateInvalidParameter, "replicated 2-region SURVIVE REGION")
	})

	// 3. Full E2E with 3-region MetadataStore: passthrough, read-only tx 25006, locality, guardrails + FORCE.
	t.Run("FullE2E", func(t *testing.T) {
		provider, _ := startSingleRangeProviderAndRouter(t)
		store := seedThreeRegionStore(t)
		ps, err := gateway.StartProtocolServers(ctx, provider, gateway.ProtocolConfig{
			PGAddr:        "127.0.0.1:0",
			MetadataStore: store,
		})
		if err != nil {
			t.Fatalf("StartProtocolServers: %v", err)
		}
		defer func() { _ = ps.Close(context.Background()) }()

		c := dialPGTest(t, ps.PGAddr())
		defer func() { _ = c.Close() }()

		// 3a. Ordinary ALTER TABLE ... ADD COLUMN passes through untouched to tdbsql.
		if res := c.SimpleQuery(`CREATE TABLE alter_pass (id INT PRIMARY KEY, name TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE alter_pass: %v", res.err)
		}
		if res := c.SimpleQuery(`ALTER TABLE alter_pass ADD COLUMN extra INT`); res.err != nil {
			t.Fatalf("ALTER TABLE alter_pass ADD COLUMN: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO alter_pass (id, name, extra) VALUES (1, 'ok', 42)`); res.err != nil {
			t.Fatalf("INSERT alter_pass: %v", res.err)
		}
		if res := c.SimpleQuery(`SELECT id, name, extra FROM alter_pass WHERE id = 1`); res.err != nil || len(res.rows) != 1 || res.rows[0][2] != "42" {
			t.Fatalf("SELECT alter_pass: %+v", res)
		}

		// 3b. Read-only tx rejects both locality and conflict policy DDL with SQLSTATE 25006.
		if res := c.SimpleQuery(`BEGIN READ ONLY`); res.err != nil {
			t.Fatalf("BEGIN READ ONLY: %v", res.err)
		}
		assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east'`),
			pgwire.SQLStateReadOnlySQLTransaction, "replicated RO tx locality")
		_ = c.SimpleQuery(`ROLLBACK`)

		if res := c.SimpleQuery(`BEGIN READ ONLY`); res.err != nil {
			t.Fatalf("BEGIN READ ONLY (2): %v", res.err)
		}
		assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`),
			pgwire.SQLStateReadOnlySQLTransaction, "replicated RO tx conflict policy")
		_ = c.SimpleQuery(`ROLLBACK`)

		// 3c. Declarative SET LOCALITY and ALTER DATABASE SURVIVE REGION persist PlacementPolicy.
		if res := c.SimpleQuery(`-- locality comment` + "\n" + `ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east';`); res.err != nil {
			t.Fatalf("ALTER TABLE orders SET LOCALITY: %v", res.err)
		}
		pol, err := gateway.GetPlacementPolicy(ctx, store, "orders")
		if err != nil || pol.Mode != controlplane.PlacementModeRegional || pol.PrimaryRegion != "us-east" {
			t.Fatalf("GetPlacementPolicy(orders) = (%+v, %v)", pol, err)
		}

		if res := c.SimpleQuery(`ALTER DATABASE app SURVIVE REGION FAILURE;`); res.err != nil {
			t.Fatalf("ALTER DATABASE app SURVIVE REGION FAILURE: %v", res.err)
		}
		dbPol, err := gateway.GetPlacementPolicy(ctx, store, "db:app")
		if err != nil || dbPol.Mode != controlplane.PlacementModeMultiRegion || dbPol.SurvivalGoal != controlplane.SurvivalGoalRegion {
			t.Fatalf("GetPlacementPolicy(db:app) = (%+v, %v)", dbPol, err)
		}

		// 3d. CREATE TABLE with column & table-level REFERENCES/UNIQUE/CHECK enforces fail-closed guardrail.
		if res := c.SimpleQuery(`CREATE TABLE accounts (id INT PRIMARY KEY)`); res.err != nil {
			t.Fatalf("CREATE TABLE accounts: %v", res.err)
		}
		if res := c.SimpleQuery(`CREATE TABLE guarded_orders (
			id INT PRIMARY KEY,
			acct_id INT REFERENCES accounts(id),
			code TEXT UNIQUE,
			amount INT CHECK (amount > 0),
			CONSTRAINT fk_acct FOREIGN KEY (acct_id) REFERENCES accounts(id),
			CONSTRAINT uq_code_amt UNIQUE (code, amount),
			CONSTRAINT chk_max CHECK (amount < 100000)
		)`); res.err != nil {
			t.Fatalf("CREATE TABLE guarded_orders: %v", res.err)
		}
		assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE guarded_orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD)`),
			pgwire.SQLStateInvalidParameter, "replicated guardrail reject without FORCE")
		if res := c.SimpleQuery(`ALTER TABLE guarded_orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD) FORCE`); res.err != nil {
			t.Fatalf("replicated guardrail FORCE: %v", res.err)
		}
		cp, err := gateway.GetAsyncConflictPolicy(ctx, store, "guarded_orders")
		if err != nil || cp.Policy != asyncmm.ConflictPolicyLWWField || !cp.Forced {
			t.Fatalf("GetAsyncConflictPolicy(guarded_orders) = (%+v, %v)", cp, err)
		}

		// 3e. Standalone CREATE UNIQUE INDEX also triggers fail-closed guardrail without FORCE.
		if res := c.SimpleQuery(`CREATE TABLE idx_guarded (id INT PRIMARY KEY, email TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE idx_guarded: %v", res.err)
		}
		if res := c.SimpleQuery(`CREATE UNIQUE INDEX idx_guarded_email ON idx_guarded (email)`); res.err != nil {
			t.Fatalf("CREATE UNIQUE INDEX idx_guarded_email: %v", res.err)
		}
		assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE idx_guarded SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD)`),
			pgwire.SQLStateInvalidParameter, "replicated CREATE UNIQUE INDEX guardrail reject")
		if res := c.SimpleQuery(`ALTER TABLE idx_guarded SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD) FORCE`); res.err != nil {
			t.Fatalf("replicated CREATE UNIQUE INDEX FORCE: %v", res.err)
		}

		// 3f. Unconstrained table succeeds without FORCE.
		if res := c.SimpleQuery(`CREATE TABLE clean_sessions (id INT PRIMARY KEY, payload TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE clean_sessions: %v", res.err)
		}
		if res := c.SimpleQuery(`ALTER TABLE clean_sessions SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`); res.err != nil {
			t.Fatalf("replicated clean table async policy: %v", res.err)
		}
		cleanPol, err := gateway.GetAsyncConflictPolicy(ctx, store, "clean_sessions")
		if err != nil || cleanPol.Policy != asyncmm.ConflictPolicyLWWRow || cleanPol.Forced {
			t.Fatalf("GetAsyncConflictPolicy(clean_sessions) = (%+v, %v)", cleanPol, err)
		}
	})
}

func TestPGWire_RangeSQLConnector_LocalityAndConflictPolicyDDL(t *testing.T) {
	ctx := t.Context()

	t.Run("NilMetadataStoreFailsClosed", func(t *testing.T) {
		_, rr := startSingleRangeProviderAndRouter(t)
		ps, err := gateway.StartRangeProtocolServers(ctx, rr, gateway.ProtocolConfig{
			PGAddr: "127.0.0.1:0",
		})
		if err != nil {
			t.Fatalf("StartRangeProtocolServers: %v", err)
		}
		defer func() { _ = ps.Close(context.Background()) }()

		c := dialPGTest(t, ps.PGAddr())
		defer func() { _ = c.Close() }()

		assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east'`),
			pgwire.SQLStateFeatureNotSupported, "range nil MetadataStore locality")
		assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`),
			pgwire.SQLStateFeatureNotSupported, "range nil MetadataStore conflict policy")
	})

	t.Run("InsufficientRegions22023", func(t *testing.T) {
		_, rr := startSingleRangeProviderAndRouter(t)
		twoReg := seedTwoRegionStore(t)
		ps, err := gateway.StartRangeProtocolServers(ctx, rr, gateway.ProtocolConfig{
			PGAddr:        "127.0.0.1:0",
			MetadataStore: twoReg,
		})
		if err != nil {
			t.Fatalf("StartRangeProtocolServers: %v", err)
		}
		defer func() { _ = ps.Close(context.Background()) }()

		c := dialPGTest(t, ps.PGAddr())
		defer func() { _ = c.Close() }()

		assertPGWireSQLState(t, c.SimpleQuery(`ALTER DATABASE app SURVIVE REGION FAILURE`),
			pgwire.SQLStateInvalidParameter, "range 2-region SURVIVE REGION")
	})

	t.Run("FullE2E", func(t *testing.T) {
		_, rr := startSingleRangeProviderAndRouter(t)
		store := seedThreeRegionStore(t)
		ps, err := gateway.StartRangeProtocolServers(ctx, rr, gateway.ProtocolConfig{
			PGAddr:        "127.0.0.1:0",
			MetadataStore: store,
		})
		if err != nil {
			t.Fatalf("StartRangeProtocolServers: %v", err)
		}
		defer func() { _ = ps.Close(context.Background()) }()

		c := dialPGTest(t, ps.PGAddr())
		defer func() { _ = c.Close() }()

		// 1. Ordinary ALTER TABLE ADD COLUMN passes through untouched.
		if res := c.SimpleQuery(`CREATE TABLE r_alter (id INT PRIMARY KEY, name TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE r_alter: %v", res.err)
		}
		if res := c.SimpleQuery(`ALTER TABLE r_alter ADD COLUMN extra INT`); res.err != nil {
			t.Fatalf("ALTER TABLE r_alter ADD COLUMN: %v", res.err)
		}
		if res := c.SimpleQuery(`INSERT INTO r_alter (id, name, extra) VALUES (1, 'range', 7)`); res.err != nil {
			t.Fatalf("INSERT r_alter: %v", res.err)
		}
		if res := c.SimpleQuery(`SELECT id, name, extra FROM r_alter WHERE id = 1`); res.err != nil || len(res.rows) != 1 || res.rows[0][2] != "7" {
			t.Fatalf("SELECT r_alter: %+v", res)
		}

		// 2. Read-only transaction rejects DDL with SQLSTATE 25006.
		if res := c.SimpleQuery(`BEGIN READ ONLY`); res.err != nil {
			t.Fatalf("BEGIN READ ONLY: %v", res.err)
		}
		assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east'`),
			pgwire.SQLStateReadOnlySQLTransaction, "range RO tx locality")
		_ = c.SimpleQuery(`ROLLBACK`)

		// 3. Locality + SURVIVE REGION persist into MetadataStore.
		if res := c.SimpleQuery(`ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east'`); res.err != nil {
			t.Fatalf("range ALTER TABLE SET LOCALITY: %v", res.err)
		}
		if res := c.SimpleQuery(`ALTER DATABASE app SURVIVE REGION FAILURE`); res.err != nil {
			t.Fatalf("range ALTER DATABASE SURVIVE REGION: %v", res.err)
		}
		if pol, err := gateway.GetPlacementPolicy(ctx, store, "orders"); err != nil || pol.PrimaryRegion != "us-east" {
			t.Fatalf("range GetPlacementPolicy(orders) = (%+v, %v)", pol, err)
		}
		if pol, err := gateway.GetPlacementPolicy(ctx, store, "db:app"); err != nil || pol.SurvivalGoal != controlplane.SurvivalGoalRegion {
			t.Fatalf("range GetPlacementPolicy(db:app) = (%+v, %v)", pol, err)
		}

		// 4. CREATE TABLE constraints + CREATE UNIQUE INDEX guardrails.
		if res := c.SimpleQuery(`CREATE TABLE r_parents (id INT PRIMARY KEY)`); res.err != nil {
			t.Fatalf("CREATE TABLE r_parents: %v", res.err)
		}
		if res := c.SimpleQuery(`CREATE TABLE r_orders (
			id INT PRIMARY KEY,
			parent_id INT REFERENCES r_parents(id),
			sku TEXT UNIQUE,
			qty INT CHECK (qty > 0)
		)`); res.err != nil {
			t.Fatalf("CREATE TABLE r_orders: %v", res.err)
		}
		assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE r_orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD)`),
			pgwire.SQLStateInvalidParameter, "range CREATE TABLE guardrail reject")
		if res := c.SimpleQuery(`ALTER TABLE r_orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD) FORCE`); res.err != nil {
			t.Fatalf("range CREATE TABLE guardrail FORCE: %v", res.err)
		}

		if res := c.SimpleQuery(`CREATE TABLE r_idx (id INT PRIMARY KEY, email TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE r_idx: %v", res.err)
		}
		if res := c.SimpleQuery(`CREATE UNIQUE INDEX r_idx_email ON r_idx (email)`); res.err != nil {
			t.Fatalf("CREATE UNIQUE INDEX r_idx_email: %v", res.err)
		}
		assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE r_idx SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD)`),
			pgwire.SQLStateInvalidParameter, "range CREATE UNIQUE INDEX guardrail reject")
		if res := c.SimpleQuery(`ALTER TABLE r_idx SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD) FORCE`); res.err != nil {
			t.Fatalf("range CREATE UNIQUE INDEX guardrail FORCE: %v", res.err)
		}
		cp, err := gateway.GetAsyncConflictPolicy(ctx, store, "r_idx")
		if err != nil || cp.Policy != asyncmm.ConflictPolicyLWWField || !cp.Forced {
			t.Fatalf("range GetAsyncConflictPolicy(r_idx) = (%+v, %v)", cp, err)
		}
	})
}

func TestPGWire_DistributedSQLConnector_LocalityAndConflictPolicyDDL(t *testing.T) {
	ctx := t.Context()
	coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{
		[]byte("sql/m/"),
	})

	conn, err := gateway.NewDistributedSQLConnector(coord)
	if err != nil {
		t.Fatalf("NewDistributedSQLConnector: %v", err)
	}
	sqlDB := stdsql.OpenDB(conn)
	pgSrv := pgwire.New(nil, pgwire.Config{DB: sqlDB})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() {
		_ = pgSrv.Close()
		_ = ln.Close()
		_ = sqlDB.Close()
	}()
	go func() { _ = pgSrv.Serve(ln) }()

	c := dialPGTest(t, ln.Addr().String())
	defer func() { _ = c.Close() }()

	// 1. MetadataStore == nil fails closed with SQLSTATE 0A000 (both wire & QueryContext).
	assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east'`),
		pgwire.SQLStateFeatureNotSupported, "distributed nil MetadataStore locality")
	assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`),
		pgwire.SQLStateFeatureNotSupported, "distributed nil MetadataStore conflict policy")
	if _, err := sqlDB.QueryContext(ctx, `ALTER TABLE orders SET LOCALITY GLOBAL`); err == nil {
		t.Fatalf("expected QueryContext error when MetadataStore == nil")
	} else {
		assertDriverSQLState(t, err, pgwire.SQLStateFeatureNotSupported, "distributed QueryContext nil MetadataStore")
	}

	// 2. 2-region MetadataStore fails closed with SQLSTATE 22023 + ErrInsufficientRegions.
	twoReg := seedTwoRegionStore(t)
	conn.SetMetadataStore(twoReg)
	assertPGWireSQLState(t, c.SimpleQuery(`ALTER DATABASE app SURVIVE REGION FAILURE`),
		pgwire.SQLStateInvalidParameter, "distributed 2-region SURVIVE REGION wire")
	_, directErr := sqlDB.ExecContext(ctx, `ALTER DATABASE app SURVIVE REGION FAILURE`)
	assertDriverSQLState(t, directErr, pgwire.SQLStateInvalidParameter, "distributed 2-region SURVIVE REGION direct")
	if !errors.Is(directErr, controlplane.ErrInsufficientRegions) {
		t.Fatalf("expected errors.Is(err, controlplane.ErrInsufficientRegions), got %v", directErr)
	}

	// 3. Switch to 3-region MetadataStore for full transaction/guardrail/CRUD proof.
	store := seedThreeRegionStore(t)
	conn.SetMetadataStore(store)

	// 3a. Parameterized ExecContext and QueryContext reject with SQLSTATE 0A000.
	rawConn, err := conn.Connect(ctx)
	if err != nil {
		t.Fatalf("conn.Connect: %v", err)
	}
	defer func() { _ = rawConn.Close() }()
	_, paramErr := rawConn.(driver.ExecerContext).ExecContext(ctx,
		`ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east'`,
		[]driver.NamedValue{{Ordinal: 1, Value: "us-east"}})
	assertDriverSQLState(t, paramErr, pgwire.SQLStateFeatureNotSupported, "distributed parameterized ExecContext")
	_, paramQErr := rawConn.(driver.QueryerContext).QueryContext(ctx,
		`ALTER TABLE orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`,
		[]driver.NamedValue{{Ordinal: 1, Value: "x"}})
	assertDriverSQLState(t, paramQErr, pgwire.SQLStateFeatureNotSupported, "distributed parameterized QueryContext")

	// 3b. Active read-write transaction rejects DDL with SQLSTATE 25001 (wire + QueryContext).
	if res := c.SimpleQuery(`BEGIN`); res.err != nil {
		t.Fatalf("BEGIN: %v", res.err)
	}
	assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east'`),
		"25001", "distributed RW tx locality")
	_ = c.SimpleQuery(`ROLLBACK`)

	if res := c.SimpleQuery(`BEGIN`); res.err != nil {
		t.Fatalf("BEGIN (2): %v", res.err)
	}
	assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`),
		"25001", "distributed RW tx conflict policy")
	_ = c.SimpleQuery(`ROLLBACK`)

	// Direct QueryContext inside active RW tx also returns 25001.
	rwTx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx RW: %v", err)
	}
	_, rwQErr := rwTx.QueryContext(ctx, `ALTER TABLE orders SET LOCALITY GLOBAL`)
	assertDriverSQLState(t, rwQErr, "25001", "distributed QueryContext RW tx")
	_ = rwTx.Rollback()

	// 3c. Active read-only transaction rejects DDL with SQLSTATE 25006 (wire + QueryContext).
	if res := c.SimpleQuery(`BEGIN READ ONLY`); res.err != nil {
		t.Fatalf("BEGIN READ ONLY: %v", res.err)
	}
	assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east'`),
		pgwire.SQLStateReadOnlySQLTransaction, "distributed RO tx locality")
	_ = c.SimpleQuery(`ROLLBACK`)

	roTx, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx RO: %v", err)
	}
	_, roQErr := roTx.QueryContext(ctx, `ALTER TABLE orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`)
	if !errors.Is(roQErr, tdbsql.ErrReadOnlyTransaction) {
		t.Fatalf("expected ErrReadOnlyTransaction on QueryContext RO tx, got %v", roQErr)
	}
	_ = roTx.Rollback()

	// 3d. Declarative locality + SURVIVE REGION persist (via wire AND QueryContext).
	if res := c.SimpleQuery(`ALTER TABLE orders SET LOCALITY REGIONAL IN 'us-east';`); res.err != nil {
		t.Fatalf("distributed SET LOCALITY: %v", res.err)
	}
	if pol, err := gateway.GetPlacementPolicy(ctx, store, "orders"); err != nil || pol.Mode != controlplane.PlacementModeRegional || pol.PrimaryRegion != "us-east" {
		t.Fatalf("distributed GetPlacementPolicy(orders) = (%+v, %v)", pol, err)
	}
	rows, err := sqlDB.QueryContext(ctx, `ALTER DATABASE app SURVIVE REGION FAILURE;`)
	if err != nil {
		t.Fatalf("distributed QueryContext ALTER DATABASE SURVIVE REGION: %v", err)
	}
	_ = rows.Close()
	if pol, err := gateway.GetPlacementPolicy(ctx, store, "db:app"); err != nil || pol.SurvivalGoal != controlplane.SurvivalGoalRegion {
		t.Fatalf("distributed GetPlacementPolicy(db:app) = (%+v, %v)", pol, err)
	}

	// 3e. CREATE TABLE with column & table-level REFERENCES/UNIQUE/CHECK + nested parens:
	//     1) parseCreateTable builds clean 4-column list so INSERT/SELECT work cleanly!
	//     2) conflict policy fails closed with SQLSTATE 22023 + ErrConflictPolicyGuardrail without FORCE.
	//     3) succeeds with FORCE.
	if res := c.SimpleQuery(`CREATE TABLE guarded_orders (
		id TEXT PRIMARY KEY,
		acct_id TEXT REFERENCES accounts(id),
		code TEXT UNIQUE,
		amount NUMERIC(10, 2) CHECK (amount > 0),
		FOREIGN KEY (acct_id) REFERENCES accounts(id),
		UNIQUE (code, amount),
		CHECK (amount < 100000),
		CONSTRAINT uq_code UNIQUE (code)
	)`); res.err != nil {
		t.Fatalf("CREATE TABLE guarded_orders: %v", res.err)
	}
	if res := c.SimpleQuery(`INSERT INTO guarded_orders VALUES ('o1', 'a1', 'C1', '50.25')`); res.err != nil {
		t.Fatalf("INSERT INTO guarded_orders: %v", res.err)
	}
	selRes := c.SimpleQuery(`SELECT id, acct_id, code, amount FROM guarded_orders WHERE id = 'o1'`)
	if selRes.err != nil {
		t.Fatalf("SELECT guarded_orders over pgwire: %v", selRes.err)
	}
	if len(selRes.rows) != 1 || selRes.rows[0][0] != "o1" || selRes.rows[0][1] != "a1" || selRes.rows[0][2] != "C1" || selRes.rows[0][3] != "50.25" {
		t.Fatalf("unexpected guarded_orders pgwire row: %+v", selRes.rows)
	}
	// Verify SELECT * on DistributedSQLConnector expands to the exact 4 clean columns
	// (no table-level constraint clauses leaking into sqlTableDef.Columns).
	starRows, err := sqlDB.QueryContext(ctx, `SELECT * FROM guarded_orders WHERE id = 'o1'`)
	if err != nil {
		t.Fatalf("sqlDB SELECT * FROM guarded_orders: %v", err)
	}
	gotCols, err := starRows.Columns()
	if err != nil {
		_ = starRows.Close()
		t.Fatalf("starRows.Columns: %v", err)
	}
	wantCols := []string{"id", "acct_id", "code", "amount"}
	if len(gotCols) != len(wantCols) {
		_ = starRows.Close()
		t.Fatalf("guarded_orders cols = %v, want %v (parseCreateTable corrupted columns with constraints!)", gotCols, wantCols)
	}
	for i, w := range wantCols {
		if gotCols[i] != w {
			_ = starRows.Close()
			t.Fatalf("guarded_orders col[%d] = %q, want %q (all=%v)", i, gotCols[i], w, gotCols)
		}
	}
	if !starRows.Next() {
		_ = starRows.Close()
		t.Fatalf("expected 1 row from SELECT * FROM guarded_orders")
	}
	var gotID, gotAcct, gotCode, gotAmt string
	if err := starRows.Scan(&gotID, &gotAcct, &gotCode, &gotAmt); err != nil {
		_ = starRows.Close()
		t.Fatalf("starRows.Scan: %v", err)
	}
	_ = starRows.Close()
	if gotID != "o1" || gotAcct != "a1" || gotCode != "C1" || gotAmt != "50.25" {
		t.Fatalf("unexpected SELECT * row: (%q, %q, %q, %q)", gotID, gotAcct, gotCode, gotAmt)
	}

	assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE guarded_orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD)`),
		pgwire.SQLStateInvalidParameter, "distributed guarded_orders reject without FORCE")
	_, grErr := sqlDB.ExecContext(ctx, `ALTER TABLE guarded_orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD)`)
	assertDriverSQLState(t, grErr, pgwire.SQLStateInvalidParameter, "distributed guarded_orders direct")
	if !errors.Is(grErr, gateway.ErrConflictPolicyGuardrail) {
		t.Fatalf("expected errors.Is(err, gateway.ErrConflictPolicyGuardrail), got %v", grErr)
	}
	if res := c.SimpleQuery(`ALTER TABLE guarded_orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD) FORCE`); res.err != nil {
		t.Fatalf("distributed guarded_orders FORCE: %v", res.err)
	}
	cp, err := gateway.GetAsyncConflictPolicy(ctx, store, "guarded_orders")
	if err != nil || cp.Policy != asyncmm.ConflictPolicyLWWField || !cp.Forced {
		t.Fatalf("distributed GetAsyncConflictPolicy(guarded_orders) = (%+v, %v)", cp, err)
	}

	// 3f. Standalone CREATE UNIQUE INDEX on DistributedSQLConnector succeeds and triggers guardrail.
	if res := c.SimpleQuery(`CREATE TABLE idx_orders (id TEXT, email TEXT, PRIMARY KEY (id))`); res.err != nil {
		t.Fatalf("CREATE TABLE idx_orders: %v", res.err)
	}
	if res := c.SimpleQuery(`CREATE UNIQUE INDEX IF NOT EXISTS idx_orders_email ON idx_orders (email)`); res.err != nil {
		t.Fatalf("CREATE UNIQUE INDEX idx_orders_email: %v", res.err)
	}
	if res := c.SimpleQuery(`INSERT INTO idx_orders VALUES ('u1', 'a@b.com')`); res.err != nil {
		t.Fatalf("INSERT idx_orders: %v", res.err)
	}
	if selIdx := c.SimpleQuery(`SELECT id, email FROM idx_orders WHERE id = 'u1'`); selIdx.err != nil || len(selIdx.cols) != 2 || len(selIdx.rows) != 1 || selIdx.rows[0][1] != "a@b.com" {
		t.Fatalf("SELECT idx_orders (table-level PRIMARY KEY): %+v", selIdx)
	}
	assertPGWireSQLState(t, c.SimpleQuery(`ALTER TABLE idx_orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD)`),
		pgwire.SQLStateInvalidParameter, "distributed CREATE UNIQUE INDEX guardrail reject")
	if res := c.SimpleQuery(`ALTER TABLE idx_orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD) FORCE`); res.err != nil {
		t.Fatalf("distributed CREATE UNIQUE INDEX guardrail FORCE: %v", res.err)
	}

	// 3g. Unconstrained table succeeds without FORCE via QueryContext as well.
	if res := c.SimpleQuery(`CREATE TABLE clean_cache (id TEXT PRIMARY KEY, val TEXT)`); res.err != nil {
		t.Fatalf("CREATE TABLE clean_cache: %v", res.err)
	}
	qRows, err := sqlDB.QueryContext(ctx, `ALTER TABLE clean_cache SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`)
	if err != nil {
		t.Fatalf("distributed QueryContext clean_cache async policy: %v", err)
	}
	_ = qRows.Close()
	cleanPol, err := gateway.GetAsyncConflictPolicy(ctx, store, "clean_cache")
	if err != nil || cleanPol.Policy != asyncmm.ConflictPolicyLWWRow || cleanPol.Forced {
		t.Fatalf("distributed GetAsyncConflictPolicy(clean_cache) = (%+v, %v)", cleanPol, err)
	}
}

func TestPGWire_GuardrailsSurviveRestartAndRejectUnknownTables_AllConnectors(t *testing.T) {
	ctx := t.Context()

	t.Run("ReplicatedSQLConnector", func(t *testing.T) {
		provider, _ := startSingleRangeProviderAndRouter(t)
		store := seedThreeRegionStore(t)

		// Server 1 creates constrained tables, a standalone unique index, and a clean table.
		ps1, err := gateway.StartProtocolServers(ctx, provider, gateway.ProtocolConfig{
			PGAddr:        "127.0.0.1:0",
			MetadataStore: store,
		})
		if err != nil {
			t.Fatalf("StartProtocolServers(1): %v", err)
		}
		c1 := dialPGTest(t, ps1.PGAddr())
		for _, q := range []string{
			`CREATE TABLE r_restart_parents (id INT PRIMARY KEY)`,
			`CREATE TABLE r_restart_guarded (id INT PRIMARY KEY, pid INT REFERENCES r_restart_parents(id), qty INT CHECK (qty > 0))`,
			`CREATE TABLE r_restart_idx (id INT PRIMARY KEY, email TEXT)`,
			`CREATE UNIQUE INDEX r_restart_idx_email ON r_restart_idx (email)`,
			`CREATE TABLE r_restart_clean (id INT PRIMARY KEY, payload TEXT)`,
		} {
			if res := c1.SimpleQuery(q); res.err != nil {
				t.Fatalf("server1 %q: %v", q, res.err)
			}
		}
		_ = c1.Close()
		_ = ps1.Close(context.Background())

		// Brand-new Server 2 (fresh empty in-memory tracker) over same durable provider + MetadataStore.
		ps2, err := gateway.StartProtocolServers(ctx, provider, gateway.ProtocolConfig{
			PGAddr:        "127.0.0.1:0",
			MetadataStore: store,
		})
		if err != nil {
			t.Fatalf("StartProtocolServers(2): %v", err)
		}
		defer func() { _ = ps2.Close(context.Background()) }()

		c2 := dialPGTest(t, ps2.PGAddr())
		defer func() { _ = c2.Close() }()

		assertPGWireSQLState(t, c2.SimpleQuery(`ALTER TABLE r_restart_guarded SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`),
			pgwire.SQLStateInvalidParameter, "replicated restart FK/CHECK table without FORCE")
		assertPGWireSQLState(t, c2.SimpleQuery(`ALTER TABLE r_restart_idx SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`),
			pgwire.SQLStateInvalidParameter, "replicated restart unique-index table without FORCE")
		assertPGWireSQLState(t, c2.SimpleQuery(`ALTER TABLE r_unknown_missing SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`),
			pgwire.SQLStateInvalidParameter, "replicated unknown table without FORCE")
		if res := c2.SimpleQuery(`ALTER TABLE r_unknown_missing SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW) FORCE`); res.err != nil {
			t.Fatalf("replicated unknown table with FORCE: %v", res.err)
		}
		if res := c2.SimpleQuery(`ALTER TABLE r_restart_clean SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`); res.err != nil {
			t.Fatalf("replicated restart clean table without FORCE: %v", res.err)
		}
		if res := c2.SimpleQuery(`ALTER TABLE r_restart_idx SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW) FORCE`); res.err != nil {
			t.Fatalf("replicated restart unique-index table with FORCE: %v", res.err)
		}
	})

	t.Run("RangeSQLConnector", func(t *testing.T) {
		_, rr := startSingleRangeProviderAndRouter(t)
		store := seedThreeRegionStore(t)

		ps1, err := gateway.StartRangeProtocolServers(ctx, rr, gateway.ProtocolConfig{
			PGAddr:        "127.0.0.1:0",
			MetadataStore: store,
		})
		if err != nil {
			t.Fatalf("StartRangeProtocolServers(1): %v", err)
		}
		c1 := dialPGTest(t, ps1.PGAddr())
		for _, q := range []string{
			`CREATE TABLE rg_restart_parents (id INT PRIMARY KEY)`,
			`CREATE TABLE rg_restart_guarded (id INT PRIMARY KEY, pid INT REFERENCES rg_restart_parents(id), qty INT CHECK (qty > 0))`,
			`CREATE TABLE rg_restart_idx (id INT PRIMARY KEY, email TEXT)`,
			`CREATE UNIQUE INDEX rg_restart_idx_email ON rg_restart_idx (email)`,
			`CREATE TABLE rg_restart_clean (id INT PRIMARY KEY, payload TEXT)`,
		} {
			if res := c1.SimpleQuery(q); res.err != nil {
				t.Fatalf("range server1 %q: %v", q, res.err)
			}
		}
		_ = c1.Close()
		_ = ps1.Close(context.Background())

		// Brand-new Range Server 2 (fresh empty in-memory tracker) over same durable RangeRouter + MetadataStore.
		ps2, err := gateway.StartRangeProtocolServers(ctx, rr, gateway.ProtocolConfig{
			PGAddr:        "127.0.0.1:0",
			MetadataStore: store,
		})
		if err != nil {
			t.Fatalf("StartRangeProtocolServers(2): %v", err)
		}
		defer func() { _ = ps2.Close(context.Background()) }()

		c2 := dialPGTest(t, ps2.PGAddr())
		defer func() { _ = c2.Close() }()

		assertPGWireSQLState(t, c2.SimpleQuery(`ALTER TABLE rg_restart_guarded SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`),
			pgwire.SQLStateInvalidParameter, "range restart FK/CHECK table without FORCE")
		assertPGWireSQLState(t, c2.SimpleQuery(`ALTER TABLE rg_restart_idx SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`),
			pgwire.SQLStateInvalidParameter, "range restart unique-index table without FORCE")
		assertPGWireSQLState(t, c2.SimpleQuery(`ALTER TABLE rg_unknown_missing SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`),
			pgwire.SQLStateInvalidParameter, "range unknown table without FORCE")
		if res := c2.SimpleQuery(`ALTER TABLE rg_unknown_missing SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW) FORCE`); res.err != nil {
			t.Fatalf("range unknown table with FORCE: %v", res.err)
		}
		if res := c2.SimpleQuery(`ALTER TABLE rg_restart_clean SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`); res.err != nil {
			t.Fatalf("range restart clean table without FORCE: %v", res.err)
		}
		if res := c2.SimpleQuery(`ALTER TABLE rg_restart_idx SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW) FORCE`); res.err != nil {
			t.Fatalf("range restart unique-index table with FORCE: %v", res.err)
		}
	})

	t.Run("DistributedSQLConnector", func(t *testing.T) {
		coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{
			[]byte("sql/m/"),
		})
		store := seedThreeRegionStore(t)

		// Connector 1 creates constrained tables, unique index, and clean table.
		conn1, err := gateway.NewDistributedSQLConnector(coord)
		if err != nil {
			t.Fatalf("NewDistributedSQLConnector(1): %v", err)
		}
		conn1.SetMetadataStore(store)
		db1 := stdsql.OpenDB(conn1)
		for _, q := range []string{
			`CREATE TABLE d_restart_guarded (id TEXT PRIMARY KEY, pid TEXT REFERENCES parents(id), qty INT CHECK (qty > 0))`,
			`CREATE TABLE d_restart_idx (id TEXT PRIMARY KEY, email TEXT)`,
			`CREATE UNIQUE INDEX d_restart_idx_email ON d_restart_idx (email)`,
			`CREATE TABLE d_restart_clean (id TEXT PRIMARY KEY, payload TEXT)`,
		} {
			if _, err := db1.ExecContext(ctx, q); err != nil {
				t.Fatalf("dist conn1 %q: %v", q, err)
			}
		}
		_ = db1.Close()

		// Brand-new Connector 2 (fresh empty in-memory maps) over same durable MVCC coordinator + MetadataStore.
		conn2, err := gateway.NewDistributedSQLConnector(coord)
		if err != nil {
			t.Fatalf("NewDistributedSQLConnector(2): %v", err)
		}
		conn2.SetMetadataStore(store)
		db2 := stdsql.OpenDB(conn2)
		pgSrv2 := pgwire.New(nil, pgwire.Config{DB: db2})
		ln2, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen2: %v", err)
		}
		defer func() {
			_ = pgSrv2.Close()
			_ = ln2.Close()
			_ = db2.Close()
		}()
		go func() { _ = pgSrv2.Serve(ln2) }()

		c2 := dialPGTest(t, ln2.Addr().String())
		defer func() { _ = c2.Close() }()

		assertPGWireSQLState(t, c2.SimpleQuery(`ALTER TABLE d_restart_guarded SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`),
			pgwire.SQLStateInvalidParameter, "distributed restart FK/CHECK table without FORCE")
		_, err = db2.ExecContext(ctx, `ALTER TABLE d_restart_idx SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`)
		assertDriverSQLState(t, err, pgwire.SQLStateInvalidParameter, "distributed restart unique-index table without FORCE")
		if !errors.Is(err, gateway.ErrConflictPolicyGuardrail) {
			t.Fatalf("expected ErrConflictPolicyGuardrail after restart, got %v", err)
		}

		_, err = db2.ExecContext(ctx, `ALTER TABLE d_unknown_missing SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`)
		assertDriverSQLState(t, err, pgwire.SQLStateInvalidParameter, "distributed unknown table without FORCE")
		if !errors.Is(err, gateway.ErrConflictPolicyGuardrail) {
			t.Fatalf("expected ErrConflictPolicyGuardrail for unknown table, got %v", err)
		}
		if res := c2.SimpleQuery(`ALTER TABLE d_unknown_missing SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW) FORCE`); res.err != nil {
			t.Fatalf("distributed unknown table with FORCE: %v", res.err)
		}
		if res := c2.SimpleQuery(`ALTER TABLE d_restart_clean SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`); res.err != nil {
			t.Fatalf("distributed restart clean table without FORCE: %v", res.err)
		}
		if res := c2.SimpleQuery(`ALTER TABLE d_restart_idx SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW) FORCE`); res.err != nil {
			t.Fatalf("distributed restart unique-index table with FORCE: %v", res.err)
		}
	})
}

func TestPGWire_DistributedSQLConnector_UniqueIndexEnforcementAndRestart(t *testing.T) {
	ctx := t.Context()
	coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{
		[]byte("sql/m/"),
		[]byte("sql_uidx/"),
	})
	store := seedThreeRegionStore(t)

	conn1, err := gateway.NewDistributedSQLConnector(coord)
	if err != nil {
		t.Fatalf("NewDistributedSQLConnector(1): %v", err)
	}
	conn1.SetMetadataStore(store)
	db1 := stdsql.OpenDB(conn1)
	pgSrv1 := pgwire.New(nil, pgwire.Config{DB: db1})
	ln1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen1: %v", err)
	}
	go func() { _ = pgSrv1.Serve(ln1) }()

	c1 := dialPGTest(t, ln1.Addr().String())

	// 1. Unknown table (42P01) and unknown column (42703) reject CREATE UNIQUE INDEX.
	assertPGWireSQLState(t, c1.SimpleQuery(`CREATE UNIQUE INDEX idx_no_tbl ON no_such_table (email)`),
		pgwire.SQLStateUndefinedTable, "CREATE UNIQUE INDEX unknown table")
	if res := c1.SimpleQuery(`CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT, tenant TEXT, code TEXT)`); res.err != nil {
		t.Fatalf("CREATE TABLE users: %v", res.err)
	}
	assertPGWireSQLState(t, c1.SimpleQuery(`CREATE UNIQUE INDEX idx_no_col ON users (no_such_col)`),
		"42703", "CREATE UNIQUE INDEX unknown column")

	// 2. Existing duplicate non-NULL rows reject CREATE UNIQUE INDEX with SQLSTATE 23505.
	if res := c1.SimpleQuery(`INSERT INTO users (id, email, tenant, code) VALUES ('u1', 'dup@example.com', 't1', 'c1')`); res.err != nil {
		t.Fatalf("INSERT u1: %v", res.err)
	}
	if res := c1.SimpleQuery(`INSERT INTO users (id, email, tenant, code) VALUES ('u2', 'dup@example.com', 't1', 'c2')`); res.err != nil {
		t.Fatalf("INSERT u2: %v", res.err)
	}
	assertPGWireSQLState(t, c1.SimpleQuery(`CREATE UNIQUE INDEX idx_users_email ON users (email)`),
		pgwire.SQLStateUniqueViolation, "CREATE UNIQUE INDEX with existing duplicates")

	// 3. Remove duplicate, then CREATE UNIQUE INDEX succeeds (and IF NOT EXISTS is idempotent).
	if res := c1.SimpleQuery(`DELETE FROM users WHERE id = 'u2'`); res.err != nil {
		t.Fatalf("DELETE u2: %v", res.err)
	}
	if res := c1.SimpleQuery(`CREATE UNIQUE INDEX idx_users_email ON users (email)`); res.err != nil {
		t.Fatalf("CREATE UNIQUE INDEX idx_users_email: %v", res.err)
	}
	assertPGWireSQLState(t, c1.SimpleQuery(`CREATE UNIQUE INDEX idx_users_email ON users (email)`),
		pgwire.SQLStateDuplicateTable, "duplicate CREATE UNIQUE INDEX without IF NOT EXISTS")
	if res := c1.SimpleQuery(`CREATE UNIQUE INDEX IF NOT EXISTS idx_users_email ON users (email)`); res.err != nil {
		t.Fatalf("CREATE UNIQUE INDEX IF NOT EXISTS: %v", res.err)
	}

	// 4. Composite unique index (tenant, code).
	if res := c1.SimpleQuery(`CREATE UNIQUE INDEX idx_users_tenant_code ON users (tenant, code)`); res.err != nil {
		t.Fatalf("CREATE UNIQUE INDEX composite: %v", res.err)
	}

	// 5. INSERT duplicate email on different PK fails with 23505; NULL emails succeed (SQL NULL distinctness).
	assertPGWireSQLState(t, c1.SimpleQuery(`INSERT INTO users (id, email, tenant, code) VALUES ('u3', 'dup@example.com', 't1', 'c3')`),
		pgwire.SQLStateUniqueViolation, "INSERT duplicate email")
	assertPGWireSQLState(t, c1.SimpleQuery(`INSERT INTO users (id, email, tenant, code) VALUES ('u3', 'other@example.com', 't1', 'c1')`),
		pgwire.SQLStateUniqueViolation, "INSERT duplicate composite (tenant, code)")
	if res := c1.SimpleQuery(`INSERT INTO users (id, email, tenant, code) VALUES ('u_null1', NULL, 't1', NULL)`); res.err != nil {
		t.Fatalf("INSERT u_null1: %v", res.err)
	}
	if res := c1.SimpleQuery(`INSERT INTO users (id, email, tenant, code) VALUES ('u_null2', NULL, 't1', NULL)`); res.err != nil {
		t.Fatalf("INSERT u_null2 (NULL distinctness): %v", res.err)
	}
	if res := c1.SimpleQuery(`INSERT INTO users (id) VALUES ('u_omitted')`); res.err != nil {
		t.Fatalf("INSERT u_omitted (omitted NULL): %v", res.err)
	}

	// 6. UPDATE duplicate fails with 23505; UPDATE to NULL frees old email; DELETE frees email; PK rename keeps index accurate.
	assertPGWireSQLState(t, c1.SimpleQuery(`UPDATE users SET email = 'dup@example.com' WHERE id = 'u_null1'`),
		pgwire.SQLStateUniqueViolation, "UPDATE duplicate email")
	if res := c1.SimpleQuery(`UPDATE users SET email = 'u1_v2@example.com' WHERE id = 'u1'`); res.err != nil {
		t.Fatalf("UPDATE u1 email: %v", res.err)
	}
	if res := c1.SimpleQuery(`UPDATE users SET email = 'dup@example.com' WHERE id = 'u_null1'`); res.err != nil {
		t.Fatalf("UPDATE u_null1 to freed email: %v", res.err)
	}
	if res := c1.SimpleQuery(`UPDATE users SET email = NULL WHERE id = 'u_null1'`); res.err != nil {
		t.Fatalf("UPDATE u_null1 email=NULL: %v", res.err)
	}
	if res := c1.SimpleQuery(`INSERT INTO users (id, email, tenant, code) VALUES ('u_reused', 'dup@example.com', 't2', 'c1')`); res.err != nil {
		t.Fatalf("INSERT u_reused after NULL free: %v", res.err)
	}
	if res := c1.SimpleQuery(`UPDATE users SET id = 'u_reused_pk2' WHERE id = 'u_reused'`); res.err != nil {
		t.Fatalf("UPDATE PK rename: %v", res.err)
	}
	assertPGWireSQLState(t, c1.SimpleQuery(`INSERT INTO users (id, email, tenant, code) VALUES ('u_dup_after_pk_rename', 'dup@example.com', 't3', 'c1')`),
		pgwire.SQLStateUniqueViolation, "INSERT duplicate after PK rename")
	if res := c1.SimpleQuery(`DELETE FROM users WHERE id = 'u_reused_pk2'`); res.err != nil {
		t.Fatalf("DELETE u_reused_pk2: %v", res.err)
	}
	if res := c1.SimpleQuery(`INSERT INTO users (id, email, tenant, code) VALUES ('u_after_del', 'dup@example.com', 't3', 'c1')`); res.err != nil {
		t.Fatalf("INSERT u_after_del after DELETE freed email: %v", res.err)
	}

	_ = c1.Close()
	_ = pgSrv1.Close()
	_ = ln1.Close()
	_ = db1.Close()

	// 7. Restart with brand-new DistributedSQLConnector over same coordinator:
	//    unique index enforcement AND async conflict-policy guardrails survive intact!
	conn2, err := gateway.NewDistributedSQLConnector(coord)
	if err != nil {
		t.Fatalf("NewDistributedSQLConnector(2): %v", err)
	}
	conn2.SetMetadataStore(store)
	db2 := stdsql.OpenDB(conn2)
	pgSrv2 := pgwire.New(nil, pgwire.Config{DB: db2})
	ln2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen2: %v", err)
	}
	defer func() {
		_ = pgSrv2.Close()
		_ = ln2.Close()
		_ = db2.Close()
	}()
	go func() { _ = pgSrv2.Serve(ln2) }()

	c2 := dialPGTest(t, ln2.Addr().String())
	defer func() { _ = c2.Close() }()

	assertPGWireSQLState(t, c2.SimpleQuery(`INSERT INTO users (id, email, tenant, code) VALUES ('u_restart_dup', 'dup@example.com', 't9', 'c9')`),
		pgwire.SQLStateUniqueViolation, "restart INSERT duplicate email")
	assertPGWireSQLState(t, c2.SimpleQuery(`UPDATE users SET email = 'u1_v2@example.com' WHERE id = 'u_null2'`),
		pgwire.SQLStateUniqueViolation, "restart UPDATE duplicate email")
	assertPGWireSQLState(t, c2.SimpleQuery(`ALTER TABLE users SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`),
		pgwire.SQLStateInvalidParameter, "restart guardrail enforcement on users")
	_, grErr := db2.ExecContext(ctx, `ALTER TABLE users SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`)
	assertDriverSQLState(t, grErr, pgwire.SQLStateInvalidParameter, "restart guardrail direct error")
	if !errors.Is(grErr, gateway.ErrConflictPolicyGuardrail) {
		t.Fatalf("expected ErrConflictPolicyGuardrail after restart, got %v", grErr)
	}
}

func TestPGWire_DistributedSQLConnector_RepeatableReadFencedAgainstConcurrentUniqueIndex(t *testing.T) {
	ctx := t.Context()

	runScenario := func(t *testing.T, boundaries [][]byte) {
		t.Helper()
		coord, _ := buildGatewayMultiShardCoordinator(t, boundaries)
		conn, err := gateway.NewDistributedSQLConnector(coord)
		if err != nil {
			t.Fatalf("NewDistributedSQLConnector: %v", err)
		}
		db := stdsql.OpenDB(conn)
		db.SetMaxOpenConns(4)
		pgSrv := pgwire.New(nil, pgwire.Config{DB: db})
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() {
			_ = pgSrv.Close()
			_ = ln.Close()
			_ = db.Close()
		}()
		go func() { _ = pgSrv.Serve(ln) }()

		// 1. Seed users with ('1', 'x').
		if _, err := db.ExecContext(ctx, `CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE users: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO users (id, email) VALUES ('1', 'x')`); err != nil {
			t.Fatalf("INSERT seed row: %v", err)
		}

		// 2. Buffer a duplicate INSERT ('2', 'x') inside REPEATABLE READ (IsolationSnapshot).
		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
		if err != nil {
			t.Fatalf("BeginTx REPEATABLE READ: %v", err)
		}
		if _, err := tx1.ExecContext(ctx, `INSERT INTO users (id, email) VALUES ('2', 'x')`); err != nil {
			_ = tx1.Rollback()
			t.Fatalf("tx1 buffered INSERT: %v", err)
		}

		// 3. Concurrently create unique index on email on another connection (succeeds since only '1' is committed).
		if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_users_email ON users (email)`); err != nil {
			_ = tx1.Rollback()
			t.Fatalf("concurrent CREATE UNIQUE INDEX: %v", err)
		}

		// 4. Committing tx1 MUST abort with SQLSTATE 40001 (serialization failure), never leaving duplicates!
		commitErr := tx1.Commit()
		assertDriverSQLState(t, commitErr, pgwire.SQLStateSerializationFailure, "REPEATABLE READ commit fenced against concurrent CREATE UNIQUE INDEX")

		// 5. Verify users contains ONLY ('1', 'x') and unique index enforces 23505 on subsequent writes.
		rows, err := db.QueryContext(ctx, `SELECT id, email FROM users`)
		if err != nil {
			t.Fatalf("SELECT users: %v", err)
		}
		var got [][2]string
		for rows.Next() {
			var id, email string
			if err := rows.Scan(&id, &email); err != nil {
				_ = rows.Close()
				t.Fatalf("Scan: %v", err)
			}
			got = append(got, [2]string{id, email})
		}
		_ = rows.Close()
		if len(got) != 1 || got[0] != [2]string{"1", "x"} {
			t.Fatalf("users after aborted REPEATABLE READ = %v, want [[1 x]]", got)
		}

		_, dupErr := db.ExecContext(ctx, `INSERT INTO users (id, email) VALUES ('3', 'x')`)
		assertDriverSQLState(t, dupErr, pgwire.SQLStateUniqueViolation, "post-index duplicate INSERT")
		if _, err := db.ExecContext(ctx, `INSERT INTO users (id, email) VALUES ('3', 'y')`); err != nil {
			t.Fatalf("post-index distinct INSERT: %v", err)
		}
		_, dupYErr := db.ExecContext(ctx, `INSERT INTO users (id, email) VALUES ('4', 'y')`)
		assertDriverSQLState(t, dupYErr, pgwire.SQLStateUniqueViolation, "post-index duplicate 'y' INSERT")

		// 6. Real TCP pgwire test: REPEATABLE READ buffered UPDATE fenced against concurrent CREATE UNIQUE INDEX.
		c1 := dialPGTest(t, ln.Addr().String())
		defer func() { _ = c1.Close() }()
		c2 := dialPGTest(t, ln.Addr().String())
		defer func() { _ = c2.Close() }()

		if res := c1.SimpleQuery(`CREATE TABLE profiles (id TEXT PRIMARY KEY, handle TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE profiles: %v", res.err)
		}
		if res := c1.SimpleQuery(`INSERT INTO profiles (id, handle) VALUES ('p1', 'alice')`); res.err != nil {
			t.Fatalf("INSERT p1: %v", res.err)
		}
		if res := c1.SimpleQuery(`INSERT INTO profiles (id, handle) VALUES ('p2', 'bob')`); res.err != nil {
			t.Fatalf("INSERT p2: %v", res.err)
		}
		if res := c1.SimpleQuery(`BEGIN ISOLATION LEVEL REPEATABLE READ`); res.err != nil {
			t.Fatalf("c1 BEGIN REPEATABLE READ: %v", res.err)
		}
		if res := c1.SimpleQuery(`UPDATE profiles SET handle = 'alice' WHERE id = 'p2'`); res.err != nil {
			t.Fatalf("c1 buffered UPDATE: %v", res.err)
		}
		if res := c2.SimpleQuery(`CREATE UNIQUE INDEX idx_profiles_handle ON profiles (handle)`); res.err != nil {
			t.Fatalf("c2 CREATE UNIQUE INDEX: %v", res.err)
		}
		assertPGWireSQLState(t, c1.SimpleQuery(`COMMIT`), pgwire.SQLStateSerializationFailure,
			"pgwire REPEATABLE READ UPDATE fenced against concurrent CREATE UNIQUE INDEX")
		_ = c1.SimpleQuery(`ROLLBACK`)

		// 7. REPEATABLE READ transaction that already read user data before concurrent CREATE UNIQUE INDEX
		//    must abort with 40001 rather than silently advancing its snapshot on fenced catalog read.
		if res := c1.SimpleQuery(`CREATE TABLE items_rr (id TEXT PRIMARY KEY, sku TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE items_rr: %v", res.err)
		}
		if res := c1.SimpleQuery(`INSERT INTO items_rr (id, sku) VALUES ('i1', 's1')`); res.err != nil {
			t.Fatalf("INSERT i1: %v", res.err)
		}
		if res := c1.SimpleQuery(`BEGIN ISOLATION LEVEL REPEATABLE READ`); res.err != nil {
			t.Fatalf("c1 BEGIN REPEATABLE READ (2): %v", res.err)
		}
		if res := c1.SimpleQuery(`SELECT id, sku FROM items_rr WHERE id = 'i1'`); res.err != nil || len(res.rows) != 1 {
			t.Fatalf("c1 SELECT i1: %+v", res)
		}
		if res := c2.SimpleQuery(`CREATE UNIQUE INDEX idx_items_rr_sku ON items_rr (sku)`); res.err != nil {
			t.Fatalf("c2 CREATE UNIQUE INDEX items_rr: %v", res.err)
		}
		insRes := c1.SimpleQuery(`INSERT INTO items_rr (id, sku) VALUES ('i2', 's1')`)
		if insRes.err != nil {
			assertPGWireSQLState(t, insRes, pgwire.SQLStateSerializationFailure,
				"REPEATABLE READ INSERT after prior read + concurrent CREATE UNIQUE INDEX")
			_ = c1.SimpleQuery(`ROLLBACK`)
		} else {
			assertPGWireSQLState(t, c1.SimpleQuery(`COMMIT`), pgwire.SQLStateSerializationFailure,
				"REPEATABLE READ COMMIT after prior read + concurrent CREATE UNIQUE INDEX")
			_ = c1.SimpleQuery(`ROLLBACK`)
		}

		// 8. Symmetric case: CREATE UNIQUE INDEX inside REPEATABLE READ must fence its
		//    backfill scan against concurrent committed INSERTs (both inside and outside
		//    the HLC uncertainty window) so an incomplete backfill never commits!
		{
			tbl := "rr_backfill_in_unc"
			if _, err := db.ExecContext(ctx, `CREATE TABLE `+tbl+` (id TEXT PRIMARY KEY, email TEXT)`); err != nil {
				t.Fatalf("CREATE TABLE %s: %v", tbl, err)
			}
			txIdx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
			if err != nil {
				t.Fatalf("BeginTx REPEATABLE READ (%s): %v", tbl, err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO `+tbl+` (id, email) VALUES ('1', 'x')`); err != nil {
				_ = txIdx.Rollback()
				t.Fatalf("concurrent INSERT (%s): %v", tbl, err)
			}
			_, idxErr := txIdx.ExecContext(ctx, `CREATE UNIQUE INDEX idx_`+tbl+`_email ON `+tbl+` (email)`)
			if idxErr != nil {
				assertDriverSQLState(t, idxErr, pgwire.SQLStateSerializationFailure,
					"REPEATABLE READ CREATE UNIQUE INDEX fenced against concurrent INSERT ("+tbl+")")
				_ = txIdx.Rollback()
			} else {
				commitIdxErr := txIdx.Commit()
				assertDriverSQLState(t, commitIdxErr, pgwire.SQLStateSerializationFailure,
					"REPEATABLE READ CREATE UNIQUE INDEX COMMIT fenced against concurrent INSERT ("+tbl+")")
			}
			if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_`+tbl+`_email ON `+tbl+` (email)`); err != nil {
				t.Fatalf("fresh CREATE UNIQUE INDEX (%s): %v", tbl, err)
			}
			_, postDupErr := db.ExecContext(ctx, `INSERT INTO `+tbl+` (id, email) VALUES ('2', 'x')`)
			assertDriverSQLState(t, postDupErr, pgwire.SQLStateUniqueViolation,
				"post-fresh-index duplicate INSERT ("+tbl+")")
		}

		// 9. Outside HLC uncertainty window: verify ScanFenced records readSpans so
		//    ReadTSCache bump + commit-time span refresh aborts txIdx.Commit() with 40001!
		{
			shortUncCoord, err := txn.NewTxnCoordinator(txn.CoordinatorConfig{
				RPC:            coord.RPC(),
				Clock:          coord.Clock(),
				MaxClockOffset: 5 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("NewTxnCoordinator(shortUnc): %v", err)
			}
			defer shortUncCoord.Close()
			shortConn, err := gateway.NewDistributedSQLConnector(shortUncCoord)
			if err != nil {
				t.Fatalf("NewDistributedSQLConnector(shortUnc): %v", err)
			}
			shortDB := stdsql.OpenDB(shortConn)
			shortDB.SetMaxOpenConns(4)
			defer func() { _ = shortDB.Close() }()

			tbl := "rr_backfill_past_unc"
			if _, err := shortDB.ExecContext(ctx, `CREATE TABLE `+tbl+` (id TEXT PRIMARY KEY, email TEXT)`); err != nil {
				t.Fatalf("CREATE TABLE %s: %v", tbl, err)
			}
			txIdx, err := shortDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
			if err != nil {
				t.Fatalf("BeginTx REPEATABLE READ (%s): %v", tbl, err)
			}
			// Wait past MaxClockOffset (5ms) so concurrent INSERT lands outside txIdx's uncertainty window.
			time.Sleep(15 * time.Millisecond)
			if _, err := shortDB.ExecContext(ctx, `INSERT INTO `+tbl+` (id, email) VALUES ('1', 'x')`); err != nil {
				_ = txIdx.Rollback()
				t.Fatalf("concurrent INSERT (%s): %v", tbl, err)
			}
			if _, err := txIdx.ExecContext(ctx, `CREATE UNIQUE INDEX idx_`+tbl+`_email ON `+tbl+` (email)`); err != nil {
				_ = txIdx.Rollback()
				t.Fatalf("expected ScanFenced past uncertainty window to buffer CREATE UNIQUE INDEX, got %v", err)
			}
			commitIdxErr := txIdx.Commit()
			assertDriverSQLState(t, commitIdxErr, pgwire.SQLStateSerializationFailure,
				"REPEATABLE READ CREATE UNIQUE INDEX COMMIT past uncertainty window must abort with 40001")

			if _, err := shortDB.ExecContext(ctx, `CREATE UNIQUE INDEX idx_`+tbl+`_email ON `+tbl+` (email)`); err != nil {
				t.Fatalf("fresh CREATE UNIQUE INDEX (%s): %v", tbl, err)
			}
			_, postDupErr := shortDB.ExecContext(ctx, `INSERT INTO `+tbl+` (id, email) VALUES ('2', 'x')`)
			assertDriverSQLState(t, postDupErr, pgwire.SQLStateUniqueViolation,
				"post-fresh-index duplicate INSERT ("+tbl+")")
		}
	}

	t.Run("SingleShard", func(t *testing.T) {
		runScenario(t, nil)
	})
	t.Run("MultiShard_RemoteSchemaShard", func(t *testing.T) {
		// Places sql/users/* on shard-0, sql_uidx/* on shard-1, and sys/sql/schema/* on shard-2
		// so hasRemoteReads + CommitTSBumpedError + refreshAllReadSpans are all exercised!
		runScenario(t, [][]byte{
			[]byte("sql_uidx/"),
			[]byte("sys/"),
		})
	})
}

func TestPGWire_DistributedSQLConnector_UniqueIndexSlashQuotedNamesNoCollision(t *testing.T) {
	ctx := t.Context()
	coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{
		[]byte("sql_uidx/"),
		[]byte("sys/"),
	})
	conn, err := gateway.NewDistributedSQLConnector(coord)
	if err != nil {
		t.Fatalf("NewDistributedSQLConnector: %v", err)
	}
	db := stdsql.OpenDB(conn)
	defer func() { _ = db.Close() }()

	// Table "a/b" with index "c" vs table "a" with index "b/c" must occupy
	// completely disjoint MVCC row, schema, and unique-index keyspaces.
	for _, q := range []string{
		`CREATE TABLE "a/b" (id TEXT PRIMARY KEY, email TEXT)`,
		`CREATE UNIQUE INDEX "c" ON "a/b" (email)`,
		`CREATE TABLE "a" (id TEXT PRIMARY KEY, email TEXT)`,
		`CREATE UNIQUE INDEX "b/c" ON "a" (email)`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	// Inserting the same email 'shared@example.com' into BOTH tables must succeed!
	if _, err := db.ExecContext(ctx, `INSERT INTO "a/b" (id, email) VALUES ('1', 'shared@example.com')`); err != nil {
		t.Fatalf(`INSERT "a/b": %v`, err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "a" (id, email) VALUES ('1', 'shared@example.com')`); err != nil {
		t.Fatalf(`INSERT "a": %v`, err)
	}

	// Duplicates within each table still fail with SQLSTATE 23505.
	_, dupAB := db.ExecContext(ctx, `INSERT INTO "a/b" (id, email) VALUES ('2', 'shared@example.com')`)
	assertDriverSQLState(t, dupAB, pgwire.SQLStateUniqueViolation, `duplicate in "a/b"`)
	_, dupA := db.ExecContext(ctx, `INSERT INTO "a" (id, email) VALUES ('2', 'shared@example.com')`)
	assertDriverSQLState(t, dupA, pgwire.SQLStateUniqueViolation, `duplicate in "a"`)

	// Updating or deleting from "a" must NOT erase uniqueness enforcement on "a/b"!
	if _, err := db.ExecContext(ctx, `UPDATE "a" SET email = 'other@example.com' WHERE id = '1'`); err != nil {
		t.Fatalf(`UPDATE "a": %v`, err)
	}
	_, stillDupAB := db.ExecContext(ctx, `INSERT INTO "a/b" (id, email) VALUES ('2', 'shared@example.com')`)
	assertDriverSQLState(t, stillDupAB, pgwire.SQLStateUniqueViolation, `still duplicate in "a/b" after UPDATE on "a"`)

	if _, err := db.ExecContext(ctx, `DELETE FROM "a" WHERE id = '1'`); err != nil {
		t.Fatalf(`DELETE "a": %v`, err)
	}
	_, stillDupAB2 := db.ExecContext(ctx, `INSERT INTO "a/b" (id, email) VALUES ('2', 'shared@example.com')`)
	assertDriverSQLState(t, stillDupAB2, pgwire.SQLStateUniqueViolation, `still duplicate in "a/b" after DELETE on "a"`)

	// Deleting from "a/b" frees 'shared@example.com' for "a/b" cleanly.
	if _, err := db.ExecContext(ctx, `DELETE FROM "a/b" WHERE id = '1'`); err != nil {
		t.Fatalf(`DELETE "a/b": %v`, err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "a/b" (id, email) VALUES ('2', 'shared@example.com')`); err != nil {
		t.Fatalf(`re-INSERT "a/b" after DELETE: %v`, err)
	}
}
