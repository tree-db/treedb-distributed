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
