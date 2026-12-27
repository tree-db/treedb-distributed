package gateway_test

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/protocol/pgwire"
	"treedb.dev/replication"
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
	if res := c.SimpleQuery(`CREATE TABLE accounts (id TEXT PRIMARY KEY)`); res.err != nil {
		t.Fatalf("CREATE TABLE accounts: %v", res.err)
	}
	if res := c.SimpleQuery(`INSERT INTO accounts VALUES ('a1')`); res.err != nil {
		t.Fatalf("INSERT INTO accounts: %v", res.err)
	}
	if res := c.SimpleQuery(`CREATE TABLE guarded_orders (
		id TEXT PRIMARY KEY,
		acct_id TEXT REFERENCES accounts(id),
		code TEXT UNIQUE,
		amount NUMERIC(10, 2) CHECK (amount > 0),
		FOREIGN KEY (acct_id) REFERENCES accounts(id),
		UNIQUE (code, acct_id),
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

	// Whitespace-distinct quoted index names `i` vs `" i "` on different columns
	// of the same table must stay disjoint across backfill, insert, and delete.
	if _, err := db.ExecContext(ctx, `CREATE TABLE ws_idx (id TEXT PRIMARY KEY, col_a TEXT, col_b TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE ws_idx: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ws_idx (id, col_a, col_b) VALUES ('r1', 'v', 'other_b')`); err != nil {
		t.Fatalf("INSERT r1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ws_idx (id, col_a, col_b) VALUES ('r2', 'other_a', 'v')`); err != nil {
		t.Fatalf("INSERT r2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX i ON ws_idx (col_a)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX i: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX " i " ON ws_idx (col_b)`); err != nil {
		t.Fatalf(`CREATE UNIQUE INDEX " i ": %v`, err)
	}
	// Deleting r2 (col_b='v') must NOT erase r1's col_a='v' uniqueness protection!
	if _, err := db.ExecContext(ctx, `DELETE FROM ws_idx WHERE id = 'r2'`); err != nil {
		t.Fatalf("DELETE r2: %v", err)
	}
	_, dupColA := db.ExecContext(ctx, `INSERT INTO ws_idx (id, col_a, col_b) VALUES ('r3', 'v', 'fresh_b')`)
	assertDriverSQLState(t, dupColA, pgwire.SQLStateUniqueViolation, `col_a='v' still unique after deleting row with col_b='v' under " i "`)
	// Meanwhile col_b='v' was freed by deleting r2 and can now be reused cleanly.
	if _, err := db.ExecContext(ctx, `INSERT INTO ws_idx (id, col_a, col_b) VALUES ('r3', 'fresh_a', 'v')`); err != nil {
		t.Fatalf("INSERT r3 reusing freed col_b='v': %v", err)
	}

	// Whitespace-distinct quoted table names `t` vs `" t "` must also stay disjoint.
	for _, q := range []string{
		`CREATE TABLE t (id TEXT PRIMARY KEY, val TEXT)`,
		`CREATE UNIQUE INDEX idx_t ON t (val)`,
		`CREATE TABLE " t " (id TEXT PRIMARY KEY, val TEXT)`,
		`CREATE UNIQUE INDEX idx_ws_t ON " t " (val)`,
		`INSERT INTO t (id, val) VALUES ('1', 'same')`,
		`INSERT INTO " t " (id, val) VALUES ('1', 'same')`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM " t " WHERE id = '1'`); err != nil {
		t.Fatalf(`DELETE FROM " t ": %v`, err)
	}
	_, dupT := db.ExecContext(ctx, `INSERT INTO t (id, val) VALUES ('2', 'same')`)
	assertDriverSQLState(t, dupT, pgwire.SQLStateUniqueViolation, `table t uniqueness unaffected by delete in table " t "`)
}

type blockingMetadataStore struct {
	controlplane.MetadataStore
	mu            sync.Mutex
	blockOnCAS    bool
	enteredCAS    chan struct{}
	releaseCAS    chan struct{}
	enterSignaled bool
}

func (b *blockingMetadataStore) CompareAndSwap(ctx context.Context, expected string, next *controlplane.ClusterState) (string, error) {
	b.mu.Lock()
	shouldBlock := b.blockOnCAS
	rel := b.releaseCAS
	if shouldBlock && !b.enterSignaled {
		b.enterSignaled = true
		close(b.enteredCAS)
	}
	b.mu.Unlock()
	if shouldBlock {
		select {
		case <-rel:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	return b.MetadataStore.CompareAndSwap(ctx, expected, next)
}

func TestPGWire_AsyncConflictPolicyFencedAgainstConcurrentUniqueIndex(t *testing.T) {
	ctx := t.Context()
	coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{
		[]byte("sql_uidx/"),
		[]byte("sys/"),
	})
	baseStore := seedThreeRegionStore(t)
	store := &blockingMetadataStore{
		MetadataStore: baseStore,
		blockOnCAS:    true,
		enteredCAS:    make(chan struct{}),
		releaseCAS:    make(chan struct{}),
	}

	conn, err := gateway.NewDistributedSQLConnector(coord)
	if err != nil {
		t.Fatalf("NewDistributedSQLConnector: %v", err)
	}
	conn.SetMetadataStore(store)
	db := stdsql.OpenDB(conn)
	db.SetMaxOpenConns(4)
	defer func() { _ = db.Close() }()

	if _, err := db.ExecContext(ctx, `CREATE TABLE race_tbl (id TEXT PRIMARY KEY, email TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE race_tbl: %v", err)
	}

	// Goroutine 1 starts non-FORCE async policy write and pauses inside CompareAndSwap
	// while holding the per-table schema/policy fence.
	policyErrCh := make(chan error, 1)
	go func() {
		_, err := db.ExecContext(ctx, `ALTER TABLE race_tbl SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`)
		policyErrCh <- err
	}()

	select {
	case <-store.enteredCAS:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for policy write to enter CompareAndSwap")
	}

	// Goroutine 2 attempts concurrent CREATE UNIQUE INDEX on the same table (using public.race_tbl
	// spelling to prove canonical fence alignment). It MUST block until policy CAS finishes.
	idxErrCh := make(chan error, 1)
	go func() {
		_, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_race_email ON public.race_tbl (email)`)
		idxErrCh <- err
	}()

	select {
	case err := <-idxErrCh:
		t.Fatalf("CREATE UNIQUE INDEX unexpectedly completed while async policy validation/CAS held fence (err=%v)", err)
	case <-time.After(30 * time.Millisecond):
	}

	// Unblock CAS: policy completes cleanly, then CREATE UNIQUE INDEX proceeds cleanly.
	store.mu.Lock()
	store.blockOnCAS = false
	store.mu.Unlock()
	close(store.releaseCAS)

	if err := <-policyErrCh; err != nil {
		t.Fatalf("policy write failed: %v", err)
	}
	if err := <-idxErrCh; err != nil {
		t.Fatalf("CREATE UNIQUE INDEX after fence release failed: %v", err)
	}

	// Subsequent non-FORCE policy update now sees the committed unique index and fails closed.
	_, err = db.ExecContext(ctx, `ALTER TABLE race_tbl SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD)`)
	assertDriverSQLState(t, err, pgwire.SQLStateInvalidParameter, "non-FORCE policy after unique index")
	if !errors.Is(err, gateway.ErrConflictPolicyGuardrail) {
		t.Fatalf("expected ErrConflictPolicyGuardrail, got %v", err)
	}

	// Cross-connector fence: a SECOND independent DistributedSQLConnector over the
	// same TxnCoordinator must share the exact same per-table fence.
	conn2, err := gateway.NewDistributedSQLConnector(coord)
	if err != nil {
		t.Fatalf("NewDistributedSQLConnector(2): %v", err)
	}
	conn2.SetMetadataStore(store)
	db2 := stdsql.OpenDB(conn2)
	defer func() { _ = db2.Close() }()

	if _, err := db.ExecContext(ctx, `CREATE TABLE race_tbl2 (id TEXT PRIMARY KEY, email TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE race_tbl2: %v", err)
	}
	store.mu.Lock()
	store.enteredCAS = make(chan struct{})
	store.releaseCAS = make(chan struct{})
	store.enterSignaled = false
	store.blockOnCAS = true
	store.mu.Unlock()

	policy2ErrCh := make(chan error, 1)
	go func() {
		_, err := db.ExecContext(ctx, `ALTER TABLE race_tbl2 SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`)
		policy2ErrCh <- err
	}()
	select {
	case <-store.enteredCAS:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cross-connector policy write to enter CompareAndSwap")
	}

	idx2ErrCh := make(chan error, 1)
	go func() {
		_, err := db2.ExecContext(ctx, `CREATE UNIQUE INDEX idx_race2_email ON race_tbl2 (email)`)
		idx2ErrCh <- err
	}()
	select {
	case err := <-idx2ErrCh:
		t.Fatalf("cross-connector CREATE UNIQUE INDEX unexpectedly bypassed shared per-table fence (err=%v)", err)
	case <-time.After(30 * time.Millisecond):
	}
	store.mu.Lock()
	store.blockOnCAS = false
	store.mu.Unlock()
	close(store.releaseCAS)
	if err := <-policy2ErrCh; err != nil {
		t.Fatalf("cross-connector policy write failed: %v", err)
	}
	if err := <-idx2ErrCh; err != nil {
		t.Fatalf("cross-connector CREATE UNIQUE INDEX failed after release: %v", err)
	}
}

func TestPGWire_AsyncConflictPolicyCanonicalTableIdentity(t *testing.T) {
	ctx := t.Context()

	t.Run("ReplicatedSQLConnector", func(t *testing.T) {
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

		if res := c.SimpleQuery(`CREATE TABLE orders_canon (id INT PRIMARY KEY, payload TEXT)`); res.err != nil {
			t.Fatalf("CREATE TABLE orders_canon: %v", res.err)
		}
		if res := c.SimpleQuery(`ALTER TABLE public.orders_canon SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`); res.err != nil {
			t.Fatalf("SET LOCALITY ASYNC public.orders_canon: %v", res.err)
		}
		p1, err := gateway.GetSQLAsyncConflictPolicy(ctx, store, "orders_canon")
		if err != nil || p1.Version != 1 || p1.Policy != asyncmm.ConflictPolicyLWWRow || p1.Target != "orders_canon" {
			t.Fatalf("GetSQLAsyncConflictPolicy(orders_canon) v1 = (%+v, %v)", p1, err)
		}
		if res := c.SimpleQuery(`ALTER TABLE orders_canon SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD)`); res.err != nil {
			t.Fatalf("SET LOCALITY ASYNC orders_canon: %v", res.err)
		}
		p2, err := gateway.GetSQLAsyncConflictPolicy(ctx, store, "public.orders_canon")
		if err != nil || p2.Version != 2 || p2.Policy != asyncmm.ConflictPolicyLWWField || p2.Target != "orders_canon" {
			t.Fatalf("GetSQLAsyncConflictPolicy(public.orders_canon) v2 = (%+v, %v)", p2, err)
		}
		p2Upper, err := gateway.GetSQLAsyncConflictPolicy(ctx, store, "PUBLIC.ORDERS_CANON")
		if err != nil || p2Upper.Version != 2 || p2Upper.Policy != asyncmm.ConflictPolicyLWWField || p2Upper.Target != "orders_canon" {
			t.Fatalf("GetSQLAsyncConflictPolicy(PUBLIC.ORDERS_CANON) v2 = (%+v, %v)", p2Upper, err)
		}
	})

	t.Run("DistributedSQLConnector", func(t *testing.T) {
		coord, _ := buildGatewayMultiShardCoordinator(t, nil)
		store := seedThreeRegionStore(t)
		conn, err := gateway.NewDistributedSQLConnector(coord)
		if err != nil {
			t.Fatalf("NewDistributedSQLConnector: %v", err)
		}
		conn.SetMetadataStore(store)
		db := stdsql.OpenDB(conn)
		defer func() { _ = db.Close() }()

		if _, err := db.ExecContext(ctx, `CREATE TABLE dist_canon (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE dist_canon: %v", err)
		}
		if _, err := db.ExecContext(ctx, `ALTER TABLE public.dist_canon SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`); err != nil {
			t.Fatalf("ALTER TABLE public.dist_canon: %v", err)
		}
		p1, err := gateway.GetSQLAsyncConflictPolicy(ctx, store, "dist_canon")
		if err != nil || p1.Version != 1 || p1.Target != "dist_canon" {
			t.Fatalf("p1 = (%+v, %v)", p1, err)
		}
		if _, err := db.ExecContext(ctx, `ALTER TABLE dist_canon SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD)`); err != nil {
			t.Fatalf("ALTER TABLE dist_canon: %v", err)
		}
		p2, err := gateway.GetSQLAsyncConflictPolicy(ctx, store, "public.dist_canon")
		if err != nil || p2.Version != 2 || p2.Policy != asyncmm.ConflictPolicyLWWField || p2.Target != "dist_canon" {
			t.Fatalf("p2 = (%+v, %v)", p2, err)
		}

		// Quoted table with leading/trailing whitespace (" t ") must NOT trim onto table "t".
		if _, err := db.ExecContext(ctx, `CREATE TABLE t (id TEXT PRIMARY KEY, email TEXT UNIQUE)`); err != nil {
			t.Fatalf("CREATE TABLE t: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE TABLE " t " (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE \" t \": %v", err)
		}
		_, wsErr := db.ExecContext(ctx, `ALTER TABLE " t " SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`)
		assertDriverSQLState(t, wsErr, pgwire.SQLStateInvalidParameter, "quoted whitespace table rejected instead of overwriting t")
		if _, err := gateway.GetSQLAsyncConflictPolicy(ctx, store, "t"); !errors.Is(err, controlplane.ErrNotFound) {
			t.Fatalf("GetSQLAsyncConflictPolicy(t) after failed \" t \" policy = %v, want ErrNotFound", err)
		}
		if _, err := gateway.GetSQLAsyncConflictPolicy(ctx, store, " t "); !errors.Is(err, controlplane.ErrNotFound) {
			t.Fatalf("GetSQLAsyncConflictPolicy(\" t \") = %v, want ErrNotFound", err)
		}
		if _, err := gateway.GetSQLAsyncConflictPolicy(ctx, store, `" t "`); !errors.Is(err, controlplane.ErrNotFound) {
			t.Fatalf(`GetSQLAsyncConflictPolicy("\" t \"") = %v, want ErrNotFound`, err)
		}

		// ApplyAsyncConflictPolicyDDL and SQL connector share canonical target for public.alias_tbl <-> alias_tbl.
		if _, err := db.ExecContext(ctx, `CREATE TABLE alias_tbl (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE alias_tbl: %v", err)
		}
		if _, err := gateway.ApplyAsyncConflictPolicyDDL(ctx, store, &gateway.TableSchemaConstraints{TableName: "alias_tbl"},
			`ALTER TABLE public.alias_tbl SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`); err != nil {
			t.Fatalf("ApplyAsyncConflictPolicyDDL(public.alias_tbl): %v", err)
		}
		if _, err := db.ExecContext(ctx, `ALTER TABLE alias_tbl SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD)`); err != nil {
			t.Fatalf("SQL ALTER TABLE alias_tbl: %v", err)
		}
		for _, lookup := range []string{"alias_tbl", "public.alias_tbl", "PUBLIC.ALIAS_TBL"} {
			got, gerr := gateway.GetSQLAsyncConflictPolicy(ctx, store, lookup)
			if gerr != nil || got.Version != 2 || got.Policy != asyncmm.ConflictPolicyLWWField || got.Target != "alias_tbl" {
				t.Fatalf("GetSQLAsyncConflictPolicy(%q) = (%+v, %v), want v2 LWW_FIELD alias_tbl", lookup, got, gerr)
			}
			active, aerr := gateway.IsSQLAsyncActiveActive(ctx, store, lookup)
			if aerr != nil || !active {
				t.Fatalf("IsSQLAsyncActiveActive(%q) = (%v, %v), want true", lookup, active, aerr)
			}
		}

		// Legacy-only `asyncmm:public.legacy_tbl` record is readable via either spelling,
		// and once updated via canonical SQL write, BOTH spellings read the canonical update.
		st, tok, err := store.Load(ctx)
		if err != nil {
			t.Fatalf("store.Load: %v", err)
		}
		next := st.Clone()
		if next.PlacementPolicies == nil {
			next.PlacementPolicies = make(map[string]*controlplane.PlacementPolicy)
		}
		next.PlacementPolicies["asyncmm:public.legacy_tbl"] = &controlplane.PlacementPolicy{
			Target:          "asyncmm:public.legacy_tbl",
			Mode:            controlplane.PlacementModeGlobal,
			SurvivalGoal:    controlplane.SurvivalGoalZone,
			ReadConsistency: "async_active_active:lww_row",
			Version:         1,
		}
		if _, err := store.CompareAndSwap(ctx, tok, next); err != nil {
			t.Fatalf("seed legacy public.legacy_tbl policy: %v", err)
		}
		for _, lookup := range []string{"legacy_tbl", "public.legacy_tbl"} {
			got, gerr := gateway.GetSQLAsyncConflictPolicy(ctx, store, lookup)
			if gerr != nil || got.Policy != asyncmm.ConflictPolicyLWWRow {
				t.Fatalf("legacy GetSQLAsyncConflictPolicy(%q) = (%+v, %v)", lookup, got, gerr)
			}
		}
		if _, err := db.ExecContext(ctx, `CREATE TABLE legacy_tbl (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE legacy_tbl: %v", err)
		}
		if _, err := db.ExecContext(ctx, `ALTER TABLE public.legacy_tbl SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD)`); err != nil {
			t.Fatalf("SQL update legacy_tbl: %v", err)
		}
		for _, lookup := range []string{"legacy_tbl", "public.legacy_tbl"} {
			got, gerr := gateway.GetSQLAsyncConflictPolicy(ctx, store, lookup)
			if gerr != nil || got.Policy != asyncmm.ConflictPolicyLWWField || got.Target != "legacy_tbl" {
				t.Fatalf("post-update GetSQLAsyncConflictPolicy(%q) = (%+v, %v), want LWW_FIELD legacy_tbl", lookup, got, gerr)
			}
		}
	})

	t.Run("CollectionCaseSensitivity", func(t *testing.T) {
		store := seedThreeRegionStore(t)

		// Configure only lowercase "app.orders" via MongoDB/NativeWire collection API.
		if _, err := gateway.ApplyCollectionConflictPolicy(ctx, store, gateway.CollectionConflictPolicyOptions{
			Database:   "app",
			Collection: "orders",
			Policy:     "lww_row",
		}); err != nil {
			t.Fatalf("ApplyCollectionConflictPolicy(app.orders): %v", err)
		}

		// Exact GetAsyncConflictPolicy / IsAsyncActiveActive must NOT fold "app.Orders" onto "app.orders".
		if active, err := gateway.IsAsyncActiveActive(ctx, store, "app.orders"); err != nil || !active {
			t.Fatalf("IsAsyncActiveActive(app.orders) = (%v, %v), want true", active, err)
		}
		if active, err := gateway.IsAsyncActiveActive(ctx, store, "app.Orders"); err != nil || active {
			t.Fatalf("IsAsyncActiveActive(app.Orders) = (%v, %v), want false", active, err)
		}
		if _, err := gateway.GetAsyncConflictPolicy(ctx, store, "app.Orders"); !errors.Is(err, controlplane.ErrNotFound) {
			t.Fatalf("GetAsyncConflictPolicy(app.Orders) = %v, want ErrNotFound", err)
		}

		// Mismatched schema casing for collection target must fail closed.
		if _, err := gateway.ApplyCollectionConflictPolicy(ctx, store, gateway.CollectionConflictPolicyOptions{
			Database:   "app",
			Collection: "Orders",
			Policy:     "crdt",
			Schema:     &gateway.TableSchemaConstraints{TableName: "app.orders"},
		}); !errors.Is(err, gateway.ErrInvalidConflictPolicy) {
			t.Fatalf("expected ErrInvalidConflictPolicy on mismatched collection schema case, got %v", err)
		}

		// Configuring a distinct policy on "app.Orders" keeps both collections independent.
		if _, err := gateway.ApplyCollectionConflictPolicy(ctx, store, gateway.CollectionConflictPolicyOptions{
			Database:   "app",
			Collection: "Orders",
			Policy:     "crdt",
		}); err != nil {
			t.Fatalf("ApplyCollectionConflictPolicy(app.Orders): %v", err)
		}
		lowerPol, err := gateway.GetAsyncConflictPolicy(ctx, store, "app.orders")
		if err != nil || lowerPol.Policy != asyncmm.ConflictPolicyLWWRow || lowerPol.Target != "app.orders" {
			t.Fatalf("GetAsyncConflictPolicy(app.orders) = (%+v, %v), want LWW_ROW app.orders", lowerPol, err)
		}
		upperPol, err := gateway.GetAsyncConflictPolicy(ctx, store, "app.Orders")
		if err != nil || upperPol.Policy != asyncmm.ConflictPolicyCRDT || upperPol.Target != "app.Orders" {
			t.Fatalf("GetAsyncConflictPolicy(app.Orders) = (%+v, %v), want CRDT app.Orders", upperPol, err)
		}

		// Collection in database "public" must NOT be aliased by exact GetAsyncConflictPolicy("coll_pub").
		if _, err := gateway.ApplyCollectionConflictPolicy(ctx, store, gateway.CollectionConflictPolicyOptions{
			Database:   "public",
			Collection: "coll_pub",
			Policy:     "lww_field",
		}); err != nil {
			t.Fatalf("ApplyCollectionConflictPolicy(public.coll_pub): %v", err)
		}
		if active, err := gateway.IsAsyncActiveActive(ctx, store, "coll_pub"); err != nil || active {
			t.Fatalf("IsAsyncActiveActive(coll_pub) = (%v, %v), want false", active, err)
		}
		if got, err := gateway.GetAsyncConflictPolicy(ctx, store, "public.coll_pub"); err != nil || got.Policy != asyncmm.ConflictPolicyLWWField || got.Target != "public.coll_pub" {
			t.Fatalf("GetAsyncConflictPolicy(public.coll_pub) = (%+v, %v), want LWW_FIELD public.coll_pub", got, err)
		}
	})
}

func TestPGWire_RangeSQLConnector_ReadsDurableSchemaFromOwningRangeDB(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Default provider holds Range 1 ["", "m") on its default SharedDB.
	provider := newRangeGatewayHostProvider(t)
	defer provider.CloseAll()

	dir, err := rangedir.NewDirectory(controlplane.NewMemoryStore())
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	initDesc, _, err := dir.BootstrapInitialRange(ctx, rangedir.RangeDescriptor{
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
	leftDesc, rightDesc, _, err := dir.CommitSplitDescriptors(ctx, initDesc.RangeID, initDesc.RangeEpoch, []byte("m"), 2)
	if err != nil {
		t.Fatalf("CommitSplitDescriptors: %v", err)
	}
	if _, err := provider.mountRange(ctx, leftDesc); err != nil {
		t.Fatalf("mountRange(left): %v", err)
	}

	// Mount Range 2 ["m", +inf) on a SEPARATE dedicated *treedb.DB (NOT provider.db / provider.mgr!)
	// and create a constrained table `z_orders` ONLY inside Range 2's dedicated DB.
	r2Dir := filepath.Join(t.TempDir(), "range2-dedicated-db")
	r2DB, err := treedb.Open(treedb.Options{Dir: r2Dir, MemtableMode: "cow_btree"})
	if err != nil {
		t.Fatalf("treedb.Open(r2): %v", err)
	}
	defer func() { _ = r2DB.Close() }()
	r2Backend, err := r2DB.NativeSemanticBackend()
	if err != nil {
		if cpErr := r2DB.Checkpoint(); cpErr == nil {
			r2Backend, err = r2DB.NativeSemanticBackend()
		}
	}
	if err != nil {
		t.Fatalf("r2 NativeSemanticBackend: %v", err)
	}
	r2Mgr := collections.NewCollectionManager(r2Backend)
	r2SQL := tdbsql.OpenDB(r2Mgr)
	if _, err := r2SQL.ExecContext(ctx, `CREATE TABLE z_orders (id INT PRIMARY KEY, code TEXT UNIQUE)`); err != nil {
		t.Fatalf("r2 CREATE TABLE z_orders: %v", err)
	}
	if _, err := r2SQL.ExecContext(ctx, `CREATE TABLE z_clean (id INT PRIMARY KEY, payload TEXT)`); err != nil {
		t.Fatalf("r2 CREATE TABLE z_clean: %v", err)
	}
	_ = r2SQL.Close()
	_ = r2Mgr.Close()

	var r2Applied atomic.Int64
	r2Bounds := replication.RangeBounds{StartKey: rightDesc.StartKey, EndKey: rightDesc.EndKey}
	r2Loglet := newGWMemLoglet(rightDesc.PartitionID(), 1)
	r2Host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID: rightDesc.PartitionID(),
		OwnerID:     "gw-node-1",
		SharedDB:    r2DB,
		RangeBounds: &r2Bounds,
		RangeEpoch:  rightDesc.RangeEpoch,
		Loglet:      r2Loglet,
		ApplyFunc: func(_ treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
			r2Applied.Add(1)
			return []byte(`{}`), nil
		},
	})
	if err != nil {
		t.Fatalf("OpenPartitionHost(r2): %v", err)
	}
	provider.mu.Lock()
	provider.hosts[rightDesc.PartitionID()] = r2Host
	provider.byID[rightDesc.RangeID] = r2Host
	provider.loglets[rightDesc.RangeID] = r2Loglet
	provider.mu.Unlock()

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

	// `z_orders` exists ONLY on Range 2's dedicated DB (not Range 1 / provider.CollectionManager).
	// Non-FORCE async policy MUST inspect Range 2's DB, detect `code TEXT UNIQUE`, and cite the
	// secondary UNIQUE constraint (NOT unknown schema) for both `z_orders` and `public.z_orders`.
	for _, ddl := range []string{
		`ALTER TABLE z_orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`,
		`ALTER TABLE public.z_orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`,
	} {
		res := c.SimpleQuery(ddl)
		assertPGWireSQLState(t, res, pgwire.SQLStateInvalidParameter, "non-default range DB guardrail reject without FORCE: "+ddl)
		if res.err == nil || !strings.Contains(res.err.Error(), "secondary UNIQUE") || strings.Contains(res.err.Error(), "unknown") {
			t.Fatalf("expected guardrail message citing secondary UNIQUE (not unknown schema) for %q, got %v", ddl, res.err)
		}
	}
	if res := c.SimpleQuery(`ALTER TABLE z_orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW) FORCE`); res.err != nil {
		t.Fatalf("non-default range DB FORCE override: %v", res.err)
	}

	// `z_clean` is an unconstrained table that ALSO exists ONLY on Range 2's dedicated DB.
	// Its non-FORCE policy MUST succeed (proving Range 2's durable catalog was read).
	if res := c.SimpleQuery(`ALTER TABLE z_clean SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW)`); res.err != nil {
		t.Fatalf("unconstrained Range 2 table z_clean non-FORCE policy failed: %v", res.err)
	}
	if res := c.SimpleQuery(`ALTER TABLE public.z_clean SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_FIELD)`); res.err != nil {
		t.Fatalf("unconstrained Range 2 table public.z_clean non-FORCE policy failed: %v", res.err)
	}
	if got, err := gateway.GetAsyncConflictPolicy(ctx, store, "z_clean"); err != nil || got.Version != 2 || got.Policy != asyncmm.ConflictPolicyLWWField {
		t.Fatalf("GetAsyncConflictPolicy(z_clean) = (%+v, %v), want v2 LWW_FIELD", got, err)
	}

	// Qualified `CREATE UNIQUE INDEX ... ON public.z_clean` MUST route to Range 2 (same owning range as `z_clean`).
	beforeApplied := r2Applied.Load()
	if res := c.SimpleQuery(`CREATE UNIQUE INDEX idx_z_clean_payload ON public.z_clean (payload)`); res.err != nil {
		t.Fatalf("CREATE UNIQUE INDEX ON public.z_clean: %v", res.err)
	}
	if r2Applied.Load() <= beforeApplied {
		t.Fatalf("expected CREATE UNIQUE INDEX ON public.z_clean to route to Range 2 (applied=%d -> %d)", beforeApplied, r2Applied.Load())
	}
}

func TestPGWire_DistributedSQLConnector_NullWhereCompositePKTypedUniqueAndSchemaNamespace(t *testing.T) {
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

	// 1. Composite PRIMARY KEY must be rejected fail-closed with SQLSTATE 0A000.
	_, cpkErr := db.ExecContext(ctx, `CREATE TABLE bad_cpk (a TEXT, b TEXT, PRIMARY KEY (a, b))`)
	assertDriverSQLState(t, cpkErr, pgwire.SQLStateFeatureNotSupported, "composite PRIMARY KEY")
	_, cpkNamedErr := db.ExecContext(ctx, `CREATE TABLE bad_cpk2 (a TEXT, b TEXT, CONSTRAINT pk_ab PRIMARY KEY (a, b))`)
	assertDriverSQLState(t, cpkNamedErr, pgwire.SQLStateFeatureNotSupported, "named composite PRIMARY KEY")

	// 2. WHERE col = NULL (literal NULL or bound nil parameter) must NOT match '' rows.
	if _, err := db.ExecContext(ctx, `CREATE TABLE null_where (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE null_where: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO null_where (id, val) VALUES ('1', '')`); err != nil {
		t.Fatalf("INSERT empty val: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO null_where (id, val) VALUES ('2', NULL)`); err != nil {
		t.Fatalf("INSERT null val: %v", err)
	}
	checkRowCount := func(q string, args ...any) int {
		t.Helper()
		rows, err := db.QueryContext(ctx, q, args...)
		if err != nil {
			t.Fatalf("Query %q: %v", q, err)
		}
		defer func() { _ = rows.Close() }()
		n := 0
		for rows.Next() {
			n++
		}
		return n
	}
	if got := checkRowCount(`SELECT id FROM null_where WHERE val = NULL`); got != 0 {
		t.Fatalf("SELECT WHERE val = NULL returned %d rows, want 0", got)
	}
	if got := checkRowCount(`SELECT id FROM null_where WHERE val = $1`, nil); got != 0 {
		t.Fatalf("SELECT WHERE val = $1(nil) returned %d rows, want 0", got)
	}
	if got := checkRowCount(`SELECT id FROM null_where WHERE id = NULL`); got != 0 {
		t.Fatalf("SELECT WHERE id = NULL returned %d rows, want 0", got)
	}
	if got := checkRowCount(`SELECT id FROM null_where WHERE val = ''`); got != 1 {
		t.Fatalf("SELECT WHERE val = '' returned %d rows, want 1", got)
	}
	if res, err := db.ExecContext(ctx, `UPDATE null_where SET val = 'mut' WHERE id = NULL`); err != nil {
		t.Fatalf("UPDATE WHERE id = NULL: %v", err)
	} else if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("UPDATE WHERE id = NULL affected %d rows, want 0", n)
	}
	if res, err := db.ExecContext(ctx, `DELETE FROM null_where WHERE id = $1`, nil); err != nil {
		t.Fatalf("DELETE WHERE id = $1(nil): %v", err)
	} else if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("DELETE WHERE id = $1(nil) affected %d rows, want 0", n)
	}

	// 3. SQL typed equality on unique indexes:
	// INT (1 == 01), unparameterized NUMERIC (1.0 == 01.00), BOOL (true == t),
	// UUID (hyphenated == unhyphenated == braced == urn:uuid:), CHAR(n) trailing spaces,
	// REAL / FLOAT(24) single precision (1.0 == 1.00000001) vs DOUBLE PRECISION (distinct),
	// and fail-closed 0A000 for JSONB and scaled NUMERIC(10, 2).
	if _, err := db.ExecContext(ctx, `CREATE TABLE typed_u (
		id TEXT PRIMARY KEY,
		n INT,
		amt NUMERIC,
		amt_scaled NUMERIC(10, 2),
		flag BOOLEAN,
		uid UUID,
		code CHAR(5),
		vcode VARCHAR(10),
		r REAL,
		f24 FLOAT(24),
		f64 DOUBLE PRECISION,
		doc JSONB
	)`); err != nil {
		t.Fatalf("CREATE TABLE typed_u: %v", err)
	}
	for _, ddl := range []string{
		`CREATE UNIQUE INDEX idx_typed_n ON typed_u (n)`,
		`CREATE UNIQUE INDEX idx_typed_amt ON typed_u (amt)`,
		`CREATE UNIQUE INDEX idx_typed_flag ON typed_u (flag)`,
		`CREATE UNIQUE INDEX idx_typed_uid ON typed_u (uid)`,
		`CREATE UNIQUE INDEX idx_typed_code ON typed_u (code)`,
		`CREATE UNIQUE INDEX idx_typed_vcode ON typed_u (vcode)`,
		`CREATE UNIQUE INDEX idx_typed_r ON typed_u (r)`,
		`CREATE UNIQUE INDEX idx_typed_f24 ON typed_u (f24)`,
		`CREATE UNIQUE INDEX idx_typed_f64 ON typed_u (f64)`,
	} {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}
	_, badTypeIdxErr := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_typed_doc ON typed_u (doc)`)
	assertDriverSQLState(t, badTypeIdxErr, pgwire.SQLStateFeatureNotSupported, "CREATE UNIQUE INDEX on unsupported JSONB column")
	_, scaledNumIdxErr := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_typed_amt_scaled ON typed_u (amt_scaled)`)
	assertDriverSQLState(t, scaledNumIdxErr, pgwire.SQLStateFeatureNotSupported, "CREATE UNIQUE INDEX on scaled NUMERIC(10, 2)")

	if _, err := db.ExecContext(ctx,
		`INSERT INTO typed_u (id, n, amt, flag, uid, code, vcode, r, f24, f64) VALUES ('1', '1', '1.0', 'true', '550e8400-e29b-41d4-a716-446655440000', 'x', 'x', '1.0', '1.0', '1.0')`); err != nil {
		t.Fatalf("INSERT typed_u 1: %v", err)
	}
	_, dupIntErr := db.ExecContext(ctx, `INSERT INTO typed_u (id, n, amt, flag) VALUES ('2', '01', '2.0', 'false')`)
	assertDriverSQLState(t, dupIntErr, pgwire.SQLStateUniqueViolation, "INT unique equality 1 vs 01")
	_, dupNumErr := db.ExecContext(ctx, `INSERT INTO typed_u (id, n, amt, flag) VALUES ('2', '2', '01.00', 'false')`)
	assertDriverSQLState(t, dupNumErr, pgwire.SQLStateUniqueViolation, "NUMERIC unique equality 1.0 vs 01.00")
	_, dupBoolErr := db.ExecContext(ctx, `INSERT INTO typed_u (id, n, amt, flag) VALUES ('2', '2', '2.0', 't')`)
	assertDriverSQLState(t, dupBoolErr, pgwire.SQLStateUniqueViolation, "BOOL unique equality true vs t")
	_, badIntErr := db.ExecContext(ctx, `INSERT INTO typed_u (id, n, amt, flag) VALUES ('2', 'not_int', '2.0', 'false')`)
	assertDriverSQLState(t, badIntErr, pgwire.SQLStateInvalidTextRepr, "invalid INT literal on unique index")

	// UUID canonical forms all collide; invalid UUID fails with 22P02.
	for _, dupUUID := range []string{
		"550E8400E29B41D4A716446655440000",
		"{550e8400-e29b-41d4-a716-446655440000}",
		"urn:uuid:550e8400-e29b-41d4-a716-446655440000",
	} {
		_, uerr := db.ExecContext(ctx, `INSERT INTO typed_u (id, uid) VALUES ('u2', $1)`, dupUUID)
		assertDriverSQLState(t, uerr, pgwire.SQLStateUniqueViolation, "UUID canonical equality "+dupUUID)
	}
	_, badUUIDErr := db.ExecContext(ctx, `INSERT INTO typed_u (id, uid) VALUES ('u_bad', 'not-a-uuid')`)
	assertDriverSQLState(t, badUUIDErr, pgwire.SQLStateInvalidTextRepr, "invalid UUID literal")

	// CHAR(5) trailing spaces collide; VARCHAR(10) trailing spaces remain distinct.
	_, dupCharErr := db.ExecContext(ctx, `INSERT INTO typed_u (id, code) VALUES ('c2', 'x   ')`)
	assertDriverSQLState(t, dupCharErr, pgwire.SQLStateUniqueViolation, "CHAR(5) trailing-space equality")
	if _, err := db.ExecContext(ctx, `INSERT INTO typed_u (id, vcode) VALUES ('v2', 'x ')`); err != nil {
		t.Fatalf("VARCHAR(10) trailing space should remain distinct from 'x': %v", err)
	}

	// REAL and FLOAT(24) collapse single-precision indistinguishable values; DOUBLE PRECISION keeps them distinct.
	_, dupRealErr := db.ExecContext(ctx, `INSERT INTO typed_u (id, r) VALUES ('r2', '1.00000001')`)
	assertDriverSQLState(t, dupRealErr, pgwire.SQLStateUniqueViolation, "REAL single-precision equality 1.0 vs 1.00000001")
	_, dupF24Err := db.ExecContext(ctx, `INSERT INTO typed_u (id, f24) VALUES ('f2', '1.00000001')`)
	assertDriverSQLState(t, dupF24Err, pgwire.SQLStateUniqueViolation, "FLOAT(24) single-precision equality 1.0 vs 1.00000001")
	if _, err := db.ExecContext(ctx, `INSERT INTO typed_u (id, f64) VALUES ('f64_2', '1.00000001')`); err != nil {
		t.Fatalf("DOUBLE PRECISION 1.00000001 should remain distinct from 1.0: %v", err)
	}

	// Quoted type name with comma must not hang parseDeclaredColumnTypeFamily.
	if _, err := db.ExecContext(ctx, `CREATE TABLE quoted_type_tbl (id "a,b")`); err != nil {
		t.Fatalf("CREATE TABLE with quoted type name: %v", err)
	}
	_, qtIdxErr := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_qt_id ON quoted_type_tbl (id)`)
	assertDriverSQLState(t, qtIdxErr, pgwire.SQLStateFeatureNotSupported, "unique index on custom quoted type")

	// Quoted parentheses in CREATE UNIQUE INDEX index name and column name.
	if _, err := db.ExecContext(ctx, `CREATE TABLE paren_tbl (id TEXT PRIMARY KEY, "email(work)" TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE paren_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX "i(x)" ON paren_tbl ("email(work)")`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX with quoted parens: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO paren_tbl (id, "email(work)") VALUES ('1', 'a@b.com')`); err != nil {
		t.Fatalf("INSERT paren_tbl 1: %v", err)
	}
	_, dupParenErr := db.ExecContext(ctx, `INSERT INTO paren_tbl (id, "email(work)") VALUES ('2', 'a@b.com')`)
	assertDriverSQLState(t, dupParenErr, pgwire.SQLStateUniqueViolation, "unique index with quoted parens")
	_, exprIdxErr := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_expr_paren ON paren_tbl (lower("email(work)"))`)
	assertDriverSQLState(t, exprIdxErr, pgwire.SQLStateFeatureNotSupported, "expression index still rejected")

	// Repeated `public.` prefixes in a single transaction must NOT deadlock lockTables.
	txDeadlock, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelSerializable})
	if err != nil {
		t.Fatalf("BeginTx repeated public.: %v", err)
	}
	if _, err := txDeadlock.ExecContext(ctx, `CREATE TABLE "public.public.public.foo" (id TEXT PRIMARY KEY)`); err != nil {
		_ = txDeadlock.Rollback()
		t.Fatalf("CREATE TABLE public.public.public.foo: %v", err)
	}
	if _, err := txDeadlock.ExecContext(ctx, `CREATE TABLE "public.public.foo" (id TEXT PRIMARY KEY)`); err != nil {
		_ = txDeadlock.Rollback()
		t.Fatalf("CREATE TABLE public.public.foo: %v", err)
	}
	if _, err := txDeadlock.ExecContext(ctx, `CREATE TABLE "public.foo" (id TEXT PRIMARY KEY)`); err != nil {
		_ = txDeadlock.Rollback()
		t.Fatalf("CREATE TABLE public.foo: %v", err)
	}
	if err := txDeadlock.Commit(); err != nil {
		t.Fatalf("Commit repeated public. tables: %v", err)
	}

	// 4. Schema relation namespace reservation across tables.
	if _, err := db.ExecContext(ctx, `CREATE TABLE ns_a (id TEXT PRIMARY KEY, email TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE ns_a: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ns_b (id TEXT PRIMARY KEY, email TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE ns_b: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_ns_shared ON ns_a (email)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX idx_ns_shared on ns_a: %v", err)
	}
	// Same index name on another table in the same schema fails with 42P07.
	_, dupRelErr := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_ns_shared ON ns_b (email)`)
	assertDriverSQLState(t, dupRelErr, pgwire.SQLStateDuplicateTable, "duplicate index name across tables in same schema")
	// IF NOT EXISTS skips cleanly without error.
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX IF NOT EXISTS idx_ns_shared ON ns_b (email)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX IF NOT EXISTS across tables: %v", err)
	}
	// Index name colliding with an existing table name in the same schema fails with 42P07.
	_, tblCollideErr := db.ExecContext(ctx, `CREATE UNIQUE INDEX ns_a ON ns_b (email)`)
	assertDriverSQLState(t, tblCollideErr, pgwire.SQLStateDuplicateTable, "index name colliding with table name in same schema")
	// Different schema allows the same index name cleanly.
	if _, err := db.ExecContext(ctx, `CREATE TABLE other_schema.ns_c (id TEXT PRIMARY KEY, email TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE other_schema.ns_c: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_ns_shared ON other_schema.ns_c (email)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX in different schema: %v", err)
	}

	// 5. Escaped double-quote identifiers (`"a""b"`) decode identically across
	// CREATE TABLE, CREATE UNIQUE INDEX, INSERT, UPDATE, DELETE, and SELECT.
	if _, err := db.ExecContext(ctx, `CREATE TABLE esc_col_t (id TEXT PRIMARY KEY, "a""b" TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE esc_col_t: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_esc_ab ON esc_col_t ("a""b")`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX idx_esc_ab: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO esc_col_t (id, "a""b") VALUES ('1', 'x')`); err != nil {
		t.Fatalf("INSERT esc_col_t 1: %v", err)
	}
	_, dupEscErr := db.ExecContext(ctx, `INSERT INTO esc_col_t (id, "a""b") VALUES ('2', 'x')`)
	assertDriverSQLState(t, dupEscErr, pgwire.SQLStateUniqueViolation, `duplicate INSERT on escaped column "a""b"`)

	var gotID, gotVal string
	if err := db.QueryRowContext(ctx, `SELECT id, "a""b" FROM esc_col_t WHERE "a""b" = 'x'`).Scan(&gotID, &gotVal); err != nil {
		t.Fatalf("SELECT explicit escaped column: %v", err)
	}
	if gotID != "1" || gotVal != "x" {
		t.Fatalf("SELECT explicit escaped column = (%q, %q), want (1, x)", gotID, gotVal)
	}
	if _, err := db.ExecContext(ctx, `UPDATE esc_col_t SET "a""b" = 'y' WHERE id = '1'`); err != nil {
		t.Fatalf("UPDATE esc_col_t: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT id, "a""b" FROM esc_col_t WHERE "a""b" = 'y'`).Scan(&gotID, &gotVal); err != nil {
		t.Fatalf("SELECT after UPDATE: %v", err)
	}
	if gotID != "1" || gotVal != "y" {
		t.Fatalf("SELECT after UPDATE = (%q, %q), want (1, y)", gotID, gotVal)
	}
	if err := db.QueryRowContext(ctx, `SELECT * FROM esc_col_t`).Scan(&gotID, &gotVal); err != nil {
		t.Fatalf("SELECT * from esc_col_t: %v", err)
	}
	if gotID != "1" || gotVal != "y" {
		t.Fatalf("SELECT * from esc_col_t = (%q, %q), want (1, y)", gotID, gotVal)
	}
	// Old index value 'x' was cleared on UPDATE; new value 'y' is enforced.
	if _, err := db.ExecContext(ctx, `INSERT INTO esc_col_t (id, "a""b") VALUES ('2', 'x')`); err != nil {
		t.Fatalf("INSERT freed 'x' after UPDATE: %v", err)
	}
	_, dupUpdatedEscErr := db.ExecContext(ctx, `INSERT INTO esc_col_t (id, "a""b") VALUES ('3', 'y')`)
	assertDriverSQLState(t, dupUpdatedEscErr, pgwire.SQLStateUniqueViolation, `duplicate INSERT on updated "a""b"='y'`)

	// Escaped double-quote column as primary key (UPDATE/DELETE WHERE "a""b" = ...).
	if _, err := db.ExecContext(ctx, `CREATE TABLE esc_pk_t ("a""b" TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE esc_pk_t: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO esc_pk_t ("a""b", val) VALUES ('k1', 'v1')`); err != nil {
		t.Fatalf("INSERT esc_pk_t: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE esc_pk_t SET val = 'v2' WHERE "a""b" = 'k1'`); err != nil {
		t.Fatalf("UPDATE esc_pk_t by escaped PK: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT "a""b", val FROM esc_pk_t WHERE "a""b" = 'k1'`).Scan(&gotID, &gotVal); err != nil {
		t.Fatalf("SELECT esc_pk_t: %v", err)
	}
	if gotID != "k1" || gotVal != "v2" {
		t.Fatalf("SELECT esc_pk_t = (%q, %q), want (k1, v2)", gotID, gotVal)
	}
	if res, err := db.ExecContext(ctx, `DELETE FROM esc_pk_t WHERE "a""b" = 'k1'`); err != nil {
		t.Fatalf("DELETE esc_pk_t: %v", err)
	} else if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("DELETE esc_pk_t affected %d rows, want 1", n)
	}
}

func TestPGWire_DistributedSQLConnector_OrderByTypedColumns(t *testing.T) {
	ctx := t.Context()
	coord, _ := buildGatewayMultiShardCoordinator(t, [][]byte{
		[]byte("sql/"),
		[]byte("sys/"),
	})
	conn, err := gateway.NewDistributedSQLConnector(coord)
	if err != nil {
		t.Fatalf("NewDistributedSQLConnector: %v", err)
	}
	db := stdsql.OpenDB(conn)
	defer func() { _ = db.Close() }()

	if _, err := db.ExecContext(ctx, `CREATE TABLE sort_items (
		id INT PRIMARY KEY,
		score INT,
		price NUMERIC(10, 2),
		ratio DOUBLE PRECISION,
		flag BOOLEAN,
		code CHAR(4),
		label TEXT
	)`); err != nil {
		t.Fatalf("CREATE TABLE sort_items: %v", err)
	}

	inserts := []string{
		`INSERT INTO sort_items (id, score, price, ratio, flag, code, label) VALUES (10, -2, '10.25', 10.5, true, 'b   ', 'item10')`,
		`INSERT INTO sort_items (id, score, price, ratio, flag, code, label) VALUES (2, 10, '2.05', -1.25, false, 'a ', 'item2')`,
		`INSERT INTO sort_items (id, score, price, ratio, flag, code, label) VALUES (1, -10, '-10.50', 2.5, true, 'c', 'item1')`,
		`INSERT INTO sort_items (id, score, price, ratio, flag, code, label) VALUES (-5, NULL, NULL, NULL, NULL, NULL, NULL)`,
	}
	for _, q := range inserts {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("seed %q: %v", q, err)
		}
	}

	queryIDs := func(q string) []string {
		t.Helper()
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("Query %q: %v", q, err)
		}
		defer func() { _ = rows.Close() }()
		var got []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("Scan %q: %v", q, err)
			}
			got = append(got, id)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("Rows.Err %q: %v", q, err)
		}
		return got
	}

	assertSlice := func(label string, got, want []string) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: got %v, want %v", label, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: got %v, want %v", label, got, want)
			}
		}
	}

	// INT primary key: numeric ordering (-5, 1, 2, 10), not lexicographic (-5, 1, 10, 2).
	assertSlice("INT id ASC", queryIDs(`SELECT id FROM sort_items ORDER BY id ASC`), []string{"-5", "1", "2", "10"})
	assertSlice("INT id DESC", queryIDs(`SELECT id FROM sort_items ORDER BY id DESC`), []string{"10", "2", "1", "-5"})

	// Nullable INT with negatives: ASC NULLS LAST, DESC NULLS FIRST.
	assertSlice("INT score ASC", queryIDs(`SELECT id FROM sort_items ORDER BY score ASC`), []string{"1", "10", "2", "-5"})
	assertSlice("INT score DESC", queryIDs(`SELECT id FROM sort_items ORDER BY score DESC`), []string{"-5", "2", "10", "1"})

	// Scaled NUMERIC(10, 2) with negatives & NULLs.
	assertSlice("NUMERIC price ASC", queryIDs(`SELECT id FROM sort_items ORDER BY price ASC`), []string{"1", "2", "10", "-5"})
	assertSlice("NUMERIC price DESC", queryIDs(`SELECT id FROM sort_items ORDER BY price DESC`), []string{"-5", "10", "2", "1"})

	// DOUBLE PRECISION float with negatives & NULLs.
	assertSlice("FLOAT ratio ASC", queryIDs(`SELECT id FROM sort_items ORDER BY ratio ASC`), []string{"2", "1", "10", "-5"})
	assertSlice("FLOAT ratio DESC", queryIDs(`SELECT id FROM sort_items ORDER BY ratio DESC`), []string{"-5", "10", "1", "2"})

	// CHAR(4) ignoring trailing spaces & NULLs.
	assertSlice("CHAR code ASC", queryIDs(`SELECT id FROM sort_items ORDER BY code ASC`), []string{"2", "10", "1", "-5"})
	assertSlice("CHAR code DESC", queryIDs(`SELECT id FROM sort_items ORDER BY code DESC`), []string{"-5", "1", "10", "2"})

	// Quoted string literal containing "ORDER BY" must NOT truncate WHERE clause.
	if _, err := db.ExecContext(ctx, `INSERT INTO sort_items (id, score, label) VALUES (42, 7, 'ship ORDER BY id DESC')`); err != nil {
		t.Fatalf("INSERT quoted ORDER BY literal: %v", err)
	}
	assertSlice("WHERE literal containing ORDER BY",
		queryIDs(`SELECT id FROM sort_items WHERE label = 'ship ORDER BY id DESC'`),
		[]string{"42"})
	assertSlice("WHERE literal containing ORDER BY + real ORDER BY",
		queryIDs(`SELECT id FROM sort_items WHERE label = 'ship ORDER BY id DESC' ORDER BY id ASC`),
		[]string{"42"})

	// Multi-column ORDER BY tie-breakers with typed comparisons and NULLs.
	if _, err := db.ExecContext(ctx, `CREATE TABLE sort_multi (id INT PRIMARY KEY, grp TEXT, score INT)`); err != nil {
		t.Fatalf("CREATE TABLE sort_multi: %v", err)
	}
	for _, q := range []string{
		`INSERT INTO sort_multi (id, grp, score) VALUES (1, 'a', 2)`,
		`INSERT INTO sort_multi (id, grp, score) VALUES (2, 'a', 10)`,
		`INSERT INTO sort_multi (id, grp, score) VALUES (3, 'a', -1)`,
		`INSERT INTO sort_multi (id, grp, score) VALUES (4, 'b', 5)`,
		`INSERT INTO sort_multi (id, grp, score) VALUES (5, 'b', 20)`,
		`INSERT INTO sort_multi (id, grp, score) VALUES (6, 'b', NULL)`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("seed sort_multi %q: %v", q, err)
		}
	}
	assertSlice("multi-col grp ASC, score DESC",
		queryIDs(`SELECT id FROM sort_multi ORDER BY grp ASC, score DESC`),
		[]string{"2", "1", "3", "6", "5", "4"})
	assertSlice("multi-col grp DESC, score ASC",
		queryIDs(`SELECT id FROM sort_multi ORDER BY grp DESC, score ASC`),
		[]string{"4", "5", "6", "3", "1", "2"})

	// Unsupported trailing clauses after ORDER BY must fail closed (never silently discarded).
	for _, badOrder := range []string{
		`SELECT id FROM sort_multi ORDER BY id LIMIT 1`,
		`SELECT id FROM sort_multi ORDER BY id ASC LIMIT 1`,
		`SELECT id FROM sort_multi ORDER BY id NULLS FIRST`,
	} {
		_, qerr := db.QueryContext(ctx, badOrder)
		assertDriverSQLState(t, qerr, pgwire.SQLStateSyntaxError, "unsupported trailing clause: "+badOrder)
	}

	// CLONE DATABASE must be rejected inside a read-write transaction block with SQLSTATE 25001.
	rwTx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelSerializable})
	if err != nil {
		t.Fatalf("BeginTx RW for CLONE DATABASE check: %v", err)
	}
	_, cloneExecErr := rwTx.ExecContext(ctx, `CLONE DATABASE prod TO staging AS OF SYSTEM TIME '2026-01-01T00:00:00Z'`)
	assertDriverSQLState(t, cloneExecErr, "25001", "CLONE DATABASE inside RW tx (Exec)")
	_, cloneQueryErr := rwTx.QueryContext(ctx, `CLONE DATABASE prod TO staging AS OF SYSTEM TIME '2026-01-01T00:00:00Z'`)
	assertDriverSQLState(t, cloneQueryErr, "25001", "CLONE DATABASE inside RW tx (Query)")
	_ = rwTx.Rollback()
}
