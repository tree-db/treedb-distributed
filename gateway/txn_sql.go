package gateway

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"treedb.dev/protocol/pgwire"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/txn"
)

type sqlUniqueIndexDef struct {
	Name    string   `json:"name"`
	Columns []string `json:"columns"`
}

type sqlCheckConstraint struct {
	Name   string `json:"name,omitempty"`
	Column string `json:"column"`
	Op     string `json:"op"`
	Value  string `json:"value"`
	IsNull bool   `json:"is_null,omitempty"`
}

type sqlForeignKeyDef struct {
	Name       string   `json:"name,omitempty"`
	Columns    []string `json:"columns"`
	RefTable   string   `json:"ref_table"`
	RefColumns []string `json:"ref_columns,omitempty"`
}

type sqlNumericSpec struct {
	Precision int `json:"precision"`
	Scale     int `json:"scale"`
}

type sqlColumnDefault struct {
	Value  string `json:"value"`
	IsNull bool   `json:"is_null,omitempty"`
}

type sqlTableDef struct {
	Name          string                      `json:"name"`
	Columns       []string                    `json:"columns"`
	ColumnTypes   map[string]string           `json:"column_types,omitempty"`
	NumericSpecs  map[string]sqlNumericSpec   `json:"numeric_specs,omitempty"`
	NotNullCols   map[string]bool             `json:"not_null_cols,omitempty"`
	Defaults      map[string]sqlColumnDefault `json:"defaults,omitempty"`
	Checks        []sqlCheckConstraint        `json:"checks,omitempty"`
	ForeignKeys   []sqlForeignKeyDef          `json:"foreign_keys,omitempty"`
	PKCol         string                      `json:"pk_col"`
	Constraints   TableSchemaConstraints      `json:"constraints"`
	UniqueIndexes []sqlUniqueIndexDef         `json:"unique_indexes,omitempty"`
}

func (d *sqlTableDef) clone() *sqlTableDef {
	if d == nil {
		return nil
	}
	var colTypes map[string]string
	if len(d.ColumnTypes) > 0 {
		colTypes = make(map[string]string, len(d.ColumnTypes))
		for k, v := range d.ColumnTypes {
			colTypes[k] = v
		}
	}
	var numericSpecs map[string]sqlNumericSpec
	if len(d.NumericSpecs) > 0 {
		numericSpecs = make(map[string]sqlNumericSpec, len(d.NumericSpecs))
		for k, v := range d.NumericSpecs {
			numericSpecs[k] = v
		}
	}
	var notNullCols map[string]bool
	if len(d.NotNullCols) > 0 {
		notNullCols = make(map[string]bool, len(d.NotNullCols))
		for k, v := range d.NotNullCols {
			if v {
				notNullCols[k] = true
			}
		}
	}
	var defaults map[string]sqlColumnDefault
	if len(d.Defaults) > 0 {
		defaults = make(map[string]sqlColumnDefault, len(d.Defaults))
		for k, v := range d.Defaults {
			defaults[k] = v
		}
	}
	var fks []sqlForeignKeyDef
	if len(d.ForeignKeys) > 0 {
		fks = make([]sqlForeignKeyDef, len(d.ForeignKeys))
		for i, fk := range d.ForeignKeys {
			fks[i] = sqlForeignKeyDef{
				Name:       fk.Name,
				Columns:    append([]string(nil), fk.Columns...),
				RefTable:   fk.RefTable,
				RefColumns: append([]string(nil), fk.RefColumns...),
			}
		}
	}
	cp := &sqlTableDef{
		Name:         d.Name,
		Columns:      append([]string(nil), d.Columns...),
		ColumnTypes:  colTypes,
		NumericSpecs: numericSpecs,
		NotNullCols:  notNullCols,
		Defaults:     defaults,
		Checks:       append([]sqlCheckConstraint(nil), d.Checks...),
		ForeignKeys:  fks,
		PKCol:        d.PKCol,
		Constraints: TableSchemaConstraints{
			TableName:              d.Constraints.TableName,
			ForeignKeys:            append([]string(nil), d.Constraints.ForeignKeys...),
			UniqueSecondaryIndexes: append([]string(nil), d.Constraints.UniqueSecondaryIndexes...),
			StrictCheckConstraints: append([]string(nil), d.Constraints.StrictCheckConstraints...),
		},
	}
	if len(d.UniqueIndexes) > 0 {
		cp.UniqueIndexes = make([]sqlUniqueIndexDef, len(d.UniqueIndexes))
		for i, u := range d.UniqueIndexes {
			cp.UniqueIndexes[i] = sqlUniqueIndexDef{
				Name:    u.Name,
				Columns: append([]string(nil), u.Columns...),
			}
		}
	}
	return cp
}

func (d *sqlTableDef) schemaConstraintsSnapshot(target string) *TableSchemaConstraints {
	name := strings.ToLower(target)
	if name == "" && d != nil {
		name = strings.ToLower(d.Name)
	}
	out := &TableSchemaConstraints{TableName: name}
	if d == nil {
		return out
	}
	out.ForeignKeys = appendUniqueStrings(out.ForeignKeys, d.Constraints.ForeignKeys...)
	out.UniqueSecondaryIndexes = appendUniqueStrings(out.UniqueSecondaryIndexes, d.Constraints.UniqueSecondaryIndexes...)
	out.StrictCheckConstraints = appendUniqueStrings(out.StrictCheckConstraints, d.Constraints.StrictCheckConstraints...)
	for _, u := range d.UniqueIndexes {
		out.UniqueSecondaryIndexes = appendUniqueStrings(out.UniqueSecondaryIndexes, u.Name)
	}
	return out
}

// DistributedSQLDriver implements database/sql/driver.Driver over TxnCoordinator.
type DistributedSQLDriver struct{}

func (d *DistributedSQLDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("gateway: use sql.OpenDB with NewDistributedSQLConnector")
}

// DistributedSQLConnector backs pgwire.Server with multi-shard SSI / SI
// transactions via txn.TxnCoordinator.
type DistributedSQLConnector struct {
	coord         *txn.TxnCoordinator
	mu            sync.RWMutex
	tables        map[string]*sqlTableDef
	metadataStore controlplane.MetadataStore
	branchMgr     *controlplane.PITRBranchManager
	schemaTracker *schemaConstraintTracker
}

// NewDistributedSQLConnector creates a database/sql/driver.Connector wired onto
// coord for multi-shard SERIALIZABLE (SSI) and REPEATABLE READ (SI) SQL transactions.
func NewDistributedSQLConnector(coord *txn.TxnCoordinator) (*DistributedSQLConnector, error) {
	if coord == nil {
		return nil, fmt.Errorf("%w: nil TxnCoordinator", txn.ErrInvalidConfig)
	}
	return &DistributedSQLConnector{
		coord:         coord,
		tables:        make(map[string]*sqlTableDef),
		schemaTracker: sharedSchemaConstraintTracker(coord),
	}, nil
}

// SetMetadataStore configures the control-plane MetadataStore used by
// declarative SQL SET LOCALITY, ALTER DATABASE ... SURVIVE, and ASYNC
// ACTIVE_ACTIVE CONFLICT POLICY DDL statements.
func (c *DistributedSQLConnector) SetMetadataStore(store controlplane.MetadataStore) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.metadataStore = store
	c.mu.Unlock()
}

func (c *DistributedSQLConnector) getMetadataStore() controlplane.MetadataStore {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	st := c.metadataStore
	c.mu.RUnlock()
	return st
}

// SetBranchManager configures the optional PITRBranchManager used by
// zero-copy SQL CLONE DATABASE DDL statements over pgwire.
func (c *DistributedSQLConnector) SetBranchManager(bm *controlplane.PITRBranchManager) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.branchMgr = bm
	c.mu.Unlock()
}

func (c *DistributedSQLConnector) getBranchManager() *controlplane.PITRBranchManager {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	bm := c.branchMgr
	c.mu.RUnlock()
	return bm
}

// NewDistributedPGServer mounts a real PostgreSQL wire v3 server (pgwire.Server)
// backed by coord supporting BEGIN [ISOLATION LEVEL SERIALIZABLE | REPEATABLE READ],
// SELECT ... FOR UPDATE, AS OF SYSTEM TIME, COMMIT, ROLLBACK, and SQLSTATE 40001.
func NewDistributedPGServer(coord *txn.TxnCoordinator) (*pgwire.Server, *stdsql.DB, error) {
	conn, err := NewDistributedSQLConnector(coord)
	if err != nil {
		return nil, nil, err
	}
	db := stdsql.OpenDB(conn)
	srv := pgwire.New(nil, pgwire.Config{DB: db})
	return srv, db, nil
}

func (c *DistributedSQLConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return &distributedSQLConn{connector: c}, nil
}

func (c *DistributedSQLConnector) Driver() driver.Driver { return &DistributedSQLDriver{} }

func (c *DistributedSQLConnector) registerTable(def *sqlTableDef) {
	if def == nil {
		return
	}
	c.mu.Lock()
	c.tables[strings.ToLower(def.Name)] = def.clone()
	c.mu.Unlock()
}

func (c *DistributedSQLConnector) lookupTableCached(name string) (*sqlTableDef, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, key := range normalizeSchemaLookupNames(name) {
		if def, ok := c.tables[key]; ok {
			return def.clone(), true
		}
	}
	return nil, false
}

func normalizeSchemaLookupNames(name string) []string {
	norm := strings.ToLower(name)
	if norm == "" {
		return nil
	}
	if !strings.Contains(norm, ".") {
		return []string{norm, "public." + norm}
	}
	if short, ok := strings.CutPrefix(norm, "public."); ok {
		return []string{norm, short}
	}
	return []string{norm}
}

func (c *DistributedSQLConnector) loadTableDefInTx(ctx context.Context, tx *txn.CoordinatorTx, name string) (*sqlTableDef, bool, error) {
	for _, key := range normalizeSchemaLookupNames(name) {
		var (
			raw   []byte
			found bool
			err   error
		)
		if tx.ReadOnly() {
			raw, found, err = tx.Get(ctx, sqlSchemaKey(key))
		} else {
			raw, found, err = tx.GetFenced(ctx, sqlSchemaKey(key))
		}
		if err != nil {
			return nil, false, err
		}
		if !found {
			continue
		}
		var def sqlTableDef
		if uerr := json.Unmarshal(raw, &def); uerr != nil {
			return nil, false, uerr
		}
		return &def, true, nil
	}
	return nil, false, nil
}

func (c *DistributedSQLConnector) loadTableDefDurable(ctx context.Context, name string) (*sqlTableDef, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tx := c.coord.BeginReadOnly(txn.IsolationSerializable)
	defer func() { _ = tx.Abort(ctx) }()
	for _, key := range normalizeSchemaLookupNames(name) {
		raw, found, err := tx.Get(ctx, sqlSchemaKey(key))
		if err != nil {
			return nil, false, err
		}
		if !found {
			continue
		}
		var def sqlTableDef
		if uerr := json.Unmarshal(raw, &def); uerr != nil {
			return nil, false, uerr
		}
		c.registerTable(&def)
		return &def, true, nil
	}
	return nil, false, nil
}

func (c *DistributedSQLConnector) lookupTable(ctx context.Context, name string) (*sqlTableDef, bool, error) {
	def, found, err := c.loadTableDefDurable(ctx, name)
	if err != nil || found {
		return def, found, err
	}
	cached, ok := c.lookupTableCached(name)
	return cached, ok, nil
}

// DistributedSQLTx wraps an active multi-shard txn.CoordinatorTx for a pgwire
// SQL session, mapping conflict errors to PostgreSQL SQLSTATE 40001.
type DistributedSQLTx struct {
	conn         *distributedSQLConn
	tx           *txn.CoordinatorTx
	readOnly     bool
	fencedTables []string
}

func (t *DistributedSQLTx) Isolation() txn.IsolationLevel { return t.tx.Isolation() }
func (t *DistributedSQLTx) ReadTS() hlc.Timestamp         { return t.tx.ReadTS() }
func (t *DistributedSQLTx) CommitTS() hlc.Timestamp       { return t.tx.CommitTS() }

func (t *DistributedSQLTx) recordFencedTable(tableName string) {
	if t == nil || tableName == "" {
		return
	}
	t.fencedTables = appendUniqueStrings(t.fencedTables, canonicalPolicyTarget(tableName))
}

func (t *DistributedSQLTx) Commit() error {
	if t == nil || t.tx == nil {
		return nil
	}
	c := t.conn
	tx := t.tx
	fenced := t.fencedTables
	t.fencedTables = nil
	if c != nil {
		c.activeTx = nil
	}
	if c != nil && c.connector != nil && len(fenced) > 0 {
		unlock := c.connector.schemaTracker.lockTables(fenced)
		defer unlock()
	}
	if err := tx.Commit(context.Background()); err != nil {
		return mapTxnErrToSQLState(err)
	}
	return nil
}

func (t *DistributedSQLTx) Rollback() error {
	if t == nil || t.tx == nil {
		return nil
	}
	c := t.conn
	tx := t.tx
	t.fencedTables = nil
	if c != nil {
		c.activeTx = nil
	}
	return mapTxnErrToSQLState(tx.Abort(context.Background()))
}

type distributedSQLConn struct {
	connector *DistributedSQLConnector
	activeTx  *DistributedSQLTx
}

var (
	_ driver.Conn               = (*distributedSQLConn)(nil)
	_ driver.ConnBeginTx        = (*distributedSQLConn)(nil)
	_ driver.ExecerContext      = (*distributedSQLConn)(nil)
	_ driver.QueryerContext     = (*distributedSQLConn)(nil)
	_ driver.Pinger             = (*distributedSQLConn)(nil)
	_ driver.ConnPrepareContext = (*distributedSQLConn)(nil)
)

func (c *distributedSQLConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *distributedSQLConn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	return &distributedSQLStmt{conn: c, query: query}, nil
}

func (c *distributedSQLConn) Close() error {
	if c.activeTx != nil {
		_ = c.activeTx.Rollback()
	}
	return nil
}

func (c *distributedSQLConn) Ping(ctx context.Context) error {
	if ctx != nil {
		return ctx.Err()
	}
	return nil
}

func (c *distributedSQLConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *distributedSQLConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	iso := sqlIsolationToTxn(stdsql.IsolationLevel(opts.Isolation))
	var coordTx *txn.CoordinatorTx
	if opts.ReadOnly {
		coordTx = c.connector.coord.BeginReadOnly(iso)
	} else {
		coordTx = c.connector.coord.Begin(iso)
	}
	dtx := &DistributedSQLTx{
		conn:     c,
		tx:       coordTx,
		readOnly: opts.ReadOnly,
	}
	c.activeTx = dtx
	return dtx, nil
}

func sqlIsolationToTxn(level stdsql.IsolationLevel) txn.IsolationLevel {
	switch level {
	case stdsql.LevelSnapshot, stdsql.LevelRepeatableRead:
		return txn.IsolationSnapshot
	default:
		// ADR 09 default is SERIALIZABLE (SSI).
		return txn.IsolationSerializable
	}
}

func mapTxnErrToSQLState(err error) error {
	if err == nil {
		return nil
	}
	if txn.IsRetryableConflict(err) {
		return &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateSerializationFailure,
			Message: err.Error(),
		}
	}
	return err
}

func (c *distributedSQLConn) resolveDurableSchema(ctx context.Context, target, _ string) (*TableSchemaConstraints, bool, error) {
	def, found, err := c.connector.loadTableDefDurable(ctx, target)
	if err != nil {
		return nil, false, err
	}
	if !found {
		return nil, false, nil
	}
	return def.schemaConstraintsSnapshot(canonicalPolicyTarget(def.Name)), true, nil
}

func (c *distributedSQLConn) execCloneDatabaseDDL(ctx context.Context, query string, args []driver.NamedValue) error {
	if c.activeTx != nil {
		if c.activeTx.readOnly {
			return tdbsql.ErrReadOnlyTransaction
		}
		return &tdbsql.SQLStateError{
			Code:    sqlStateActiveSQLTransaction,
			Message: "CLONE DATABASE cannot run inside a transaction block",
		}
	}
	if len(args) > 0 {
		return &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: "parameterized CLONE DATABASE DDL is not supported",
		}
	}
	_, err := ExecuteCloneDatabaseDDL(ctx, c.connector.getBranchManager(), query, time.Now().UTC())
	return err
}

func (c *distributedSQLConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if IsCloneDatabaseDDL(query) {
		if err := c.execCloneDatabaseDDL(ctx, query, args); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil
	}
	inReadOnlyTx := c.activeTx != nil && c.activeTx.readOnly
	inActiveTx := c.activeTx != nil
	if handled, err := tryExecClusterPolicyDDL(ctx, c.connector.getMetadataStore(), c.connector.schemaTracker, c.resolveDurableSchema, inReadOnlyTx, inActiveTx, query, args); handled {
		if err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil
	}

	q := strings.TrimSpace(strings.TrimSuffix(stripLeadingLocalityCommentsAndSpace(query), ";"))
	if q == "" {
		return driver.RowsAffected(0), nil
	}
	upper := strings.ToUpper(q)
	leadTokens := scanLeadingDDLTokens(q, 3)

	switch {
	case len(leadTokens) >= 2 && strings.EqualFold(leadTokens[0], "CREATE") && strings.EqualFold(leadTokens[1], "TABLE"):
		if inReadOnlyTx {
			return nil, tdbsql.ErrReadOnlyTransaction
		}
		defPreview, _, perr := parseCreateTable(q)
		if perr != nil {
			return nil, perr
		}
		if c.activeTx == nil {
			unlock := c.connector.schemaTracker.lockTable(defPreview.Name)
			defer unlock()
		} else {
			c.activeTx.recordFencedTable(defPreview.Name)
		}
		return c.execInTx(ctx, func(tx *txn.CoordinatorTx) (int64, error) {
			return c.execCreateTable(ctx, tx, q, query)
		})

	case len(leadTokens) >= 3 && strings.EqualFold(leadTokens[0], "CREATE") && strings.EqualFold(leadTokens[1], "UNIQUE") && strings.EqualFold(leadTokens[2], "INDEX"):
		if inReadOnlyTx {
			return nil, tdbsql.ErrReadOnlyTransaction
		}
		parsedPreview, perr := parseCreateUniqueIndexSQL(query)
		if perr != nil {
			return nil, perr
		}
		if c.activeTx == nil {
			unlock := c.connector.schemaTracker.lockTable(parsedPreview.TableName)
			defer unlock()
		} else {
			c.activeTx.recordFencedTable(parsedPreview.TableName)
		}
		return c.execInTx(ctx, func(tx *txn.CoordinatorTx) (int64, error) {
			return c.execCreateUniqueIndex(ctx, tx, query)
		})

	case strings.HasPrefix(upper, "INSERT INTO"):
		if c.activeTx != nil && c.activeTx.readOnly {
			return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateReadOnlySQLTransaction, Message: "cannot execute INSERT in a read-only transaction"}
		}
		return c.execInTx(ctx, func(tx *txn.CoordinatorTx) (int64, error) {
			return c.execInsert(ctx, tx, q, args)
		})

	case strings.HasPrefix(upper, "UPDATE ") || upper == "UPDATE":
		if c.activeTx != nil && c.activeTx.readOnly {
			return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateReadOnlySQLTransaction, Message: "cannot execute UPDATE in a read-only transaction"}
		}
		return c.execInTx(ctx, func(tx *txn.CoordinatorTx) (int64, error) {
			return c.execUpdate(ctx, tx, q, args)
		})

	case strings.HasPrefix(upper, "DELETE FROM"):
		if c.activeTx != nil && c.activeTx.readOnly {
			return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateReadOnlySQLTransaction, Message: "cannot execute DELETE in a read-only transaction"}
		}
		return c.execInTx(ctx, func(tx *txn.CoordinatorTx) (int64, error) {
			return c.execDelete(ctx, tx, q, args)
		})

	case strings.HasPrefix(upper, "SET "), strings.HasPrefix(upper, "RESET "):
		return driver.RowsAffected(0), nil

	default:
		return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateFeatureNotSupported, Message: "unsupported distributed SQL statement: " + q}
	}
}

func (c *distributedSQLConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if IsCloneDatabaseDDL(query) {
		if err := c.execCloneDatabaseDDL(ctx, query, args); err != nil {
			return nil, err
		}
		return &distributedSQLRows{}, nil
	}
	inReadOnlyTx := c.activeTx != nil && c.activeTx.readOnly
	inActiveTx := c.activeTx != nil
	if handled, err := tryExecClusterPolicyDDL(ctx, c.connector.getMetadataStore(), c.connector.schemaTracker, c.resolveDurableSchema, inReadOnlyTx, inActiveTx, query, args); handled {
		if err != nil {
			return nil, err
		}
		return &distributedSQLRows{}, nil
	}

	q := strings.TrimSpace(strings.TrimSuffix(stripLeadingLocalityCommentsAndSpace(query), ";"))
	upper := strings.ToUpper(q)
	if !strings.HasPrefix(upper, "SELECT ") {
		return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateFeatureNotSupported, Message: "unsupported distributed SQL query: " + q}
	}
	sel, err := parseSelectQuery(q, args)
	if err != nil {
		return nil, err
	}
	if sel.table == "" {
		// Simple constant query like `SELECT 1`
		return &distributedSQLRows{cols: []string{"?column?"}, rows: [][]driver.Value{{sel.cols[0]}}}, nil
	}

	if sel.forUpdate && c.activeTx != nil && c.activeTx.readOnly {
		return nil, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateReadOnlySQLTransaction,
			Message: "cannot execute SELECT FOR UPDATE in a read-only transaction",
		}
	}

	var (
		tx         *txn.CoordinatorTx
		autocommit bool
		def        *sqlTableDef
		ok         bool
	)
	if sel.hasAsOf {
		def, ok, err = c.connector.lookupTable(ctx, sel.table)
		if err != nil {
			return nil, mapTxnErrToSQLState(err)
		}
		if !ok {
			return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateUndefinedTable, Message: fmt.Sprintf("relation %q does not exist", sel.table)}
		}
		tx = c.connector.coord.BeginReadOnlyAt(sel.asOfTS)
		autocommit = true
	} else if c.activeTx != nil {
		tx = c.activeTx.tx
		def, ok, err = c.connector.loadTableDefInTx(ctx, tx, sel.table)
		if err != nil {
			return nil, mapTxnErrToSQLState(err)
		}
		if !ok {
			return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateUndefinedTable, Message: fmt.Sprintf("relation %q does not exist", sel.table)}
		}
	} else {
		tx = c.connector.coord.Begin(txn.IsolationSerializable)
		autocommit = true
		def, ok, err = c.connector.loadTableDefInTx(ctx, tx, sel.table)
		if err != nil {
			_ = tx.Abort(ctx)
			return nil, mapTxnErrToSQLState(err)
		}
		if !ok {
			_ = tx.Abort(ctx)
			return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateUndefinedTable, Message: fmt.Sprintf("relation %q does not exist", sel.table)}
		}
	}
	if autocommit {
		defer func() { _ = tx.Abort(ctx) }()
	}

	outCols := sel.cols
	if len(outCols) == 1 && outCols[0] == "*" {
		outCols = def.Columns
	} else {
		for _, proj := range outCols {
			if !slices.ContainsFunc(def.Columns, func(col string) bool {
				return strings.EqualFold(col, proj)
			}) {
				return nil, &tdbsql.SQLStateError{
					Code:    pgwire.SQLStateFeatureNotSupported,
					Message: fmt.Sprintf("unsupported SELECT projection %q on table %q", proj, def.Name),
				}
			}
		}
	}
	for _, term := range sel.orderBy {
		if err := requireTableColumn(def, term.col); err != nil {
			return nil, err
		}
	}
	if sel.whereCol != "" {
		if err := requireTableColumn(def, sel.whereCol); err != nil {
			return nil, err
		}
	}

	var matched []map[string]*string
	if sel.whereCol != "" && sel.whereIsNull {
		// In SQL three-valued logic, `col = NULL` evaluates to UNKNOWN (never matches any row).
	} else if sel.whereCol != "" && strings.EqualFold(sel.whereCol, def.PKCol) {
		normPK, nerr := normalizeTypedPKValue(def, sel.whereVal)
		if nerr != nil {
			return nil, nerr
		}
		key := sqlRowKey(def.Name, normPK)
		var (
			raw   []byte
			found bool
			gerr  error
		)
		if sel.forUpdate {
			raw, found, gerr = tx.GetForUpdate(ctx, key)
		} else {
			raw, found, gerr = tx.Get(ctx, key)
		}
		if gerr != nil {
			return nil, mapTxnErrToSQLState(gerr)
		}
		if found {
			var row map[string]*string
			if uerr := json.Unmarshal(raw, &row); uerr != nil {
				return nil, uerr
			}
			matched = append(matched, row)
		}
	} else {
		whereColLower := strings.ToLower(sel.whereCol)
		whereColType := sqlColType(def, whereColLower)
		if sel.whereCol != "" {
			if whereColType == "int" {
				if _, cerr := canonicalizeUniqueIndexValue(whereColLower, "int", sel.whereVal); cerr != nil {
					if _, rank := parseNumericRank(sel.whereVal); rank == 0 {
						whereColType = "numeric"
					}
				}
			}
			if _, verr := validateColumnValue(whereColLower, whereColType, sel.whereVal); verr != nil {
				return nil, mapTxnErrToSQLState(verr)
			}
		}
		prefix := sqlTablePrefix(def.Name)
		entries, serr := tx.Scan(ctx, prefix, sqlPrefixUpper(prefix))
		if serr != nil {
			return nil, mapTxnErrToSQLState(serr)
		}
		for _, e := range entries {
			var row map[string]*string
			if uerr := json.Unmarshal(e.Value, &row); uerr != nil {
				return nil, uerr
			}
			if sel.whereCol != "" {
				ptr, present := row[whereColLower]
				if !present || ptr == nil {
					continue
				}
				eq, eqErr := sqlValuesEqualTyped(whereColLower, whereColType, *ptr, sel.whereVal)
				if eqErr != nil {
					return nil, mapTxnErrToSQLState(eqErr)
				}
				if !eq {
					continue
				}
			}
			if sel.forUpdate {
				if _, _, ferr := tx.GetForUpdate(ctx, e.Key); ferr != nil {
					return nil, mapTxnErrToSQLState(ferr)
				}
			}
			matched = append(matched, row)
		}
	}

	if len(sel.orderBy) > 0 && len(matched) > 1 {
		slices.SortStableFunc(matched, func(a, b map[string]*string) int {
			for _, term := range sel.orderBy {
				colType := ""
				if def != nil && def.ColumnTypes != nil {
					colType = def.ColumnTypes[term.col]
				}
				ap, aok := a[term.col]
				bp, bok := b[term.col]
				aNull := !aok || ap == nil
				bNull := !bok || bp == nil
				if aNull && bNull {
					continue
				}
				if aNull {
					if term.desc {
						return -1
					}
					return 1
				}
				if bNull {
					if term.desc {
						return 1
					}
					return -1
				}
				cmp := compareSQLOrderByValues(colType, *ap, *bp)
				if cmp == 0 {
					continue
				}
				if term.desc {
					return -cmp
				}
				return cmp
			}
			return 0
		})
	}

	rows := make([][]driver.Value, 0, len(matched))
	for _, r := range matched {
		vals := make([]driver.Value, len(outCols))
		for i, col := range outCols {
			if ptr := r[strings.ToLower(col)]; ptr != nil {
				vals[i] = *ptr
			}
		}
		rows = append(rows, vals)
	}
	if autocommit {
		if cerr := tx.Commit(ctx); cerr != nil {
			return nil, mapTxnErrToSQLState(cerr)
		}
	}
	return &distributedSQLRows{cols: outCols, rows: rows}, nil
}

func (c *distributedSQLConn) execInTx(ctx context.Context, fn func(tx *txn.CoordinatorTx) (int64, error)) (driver.Result, error) {
	if c.activeTx != nil {
		n, err := fn(c.activeTx.tx)
		if err != nil {
			return nil, mapTxnErrToSQLState(err)
		}
		return driver.RowsAffected(n), nil
	}
	var affected int64
	err := c.connector.coord.RunInTxn(ctx, txn.IsolationSerializable, func(_ context.Context, tx *txn.CoordinatorTx) error {
		n, ferr := fn(tx)
		if ferr != nil {
			return ferr
		}
		affected = n
		return nil
	})
	if err != nil {
		return nil, mapTxnErrToSQLState(err)
	}
	return driver.RowsAffected(affected), nil
}

func (c *distributedSQLConn) execCreateTable(ctx context.Context, tx *txn.CoordinatorTx, q, rawQuery string) (int64, error) {
	def, ifNotExists, err := parseCreateTable(q)
	if err != nil {
		return 0, err
	}
	schemaName, relName := sqlTableSchemaAndRel(def.Name)
	relKey := sqlRelationNameKey(schemaName, relName)
	if _, relExists, rerr := tx.GetFenced(ctx, relKey); rerr != nil {
		return 0, rerr
	} else if relExists {
		if ifNotExists {
			return 0, nil
		}
		return 0, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateDuplicateTable,
			Message: fmt.Sprintf("relation %q already exists", def.Name),
		}
	}
	if _, exists, lerr := c.connector.loadTableDefInTx(ctx, tx, def.Name); lerr != nil {
		return 0, lerr
	} else if exists {
		if ifNotExists {
			return 0, nil
		}
		return 0, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateDuplicateTable,
			Message: fmt.Sprintf("relation %q already exists", def.Name),
		}
	}
	def.Constraints = ExtractTableConstraintsFromCreateSQL(rawQuery)
	if def.Constraints.TableName == "" {
		def.Constraints.TableName = def.Name
	}
	rawDef, err := json.Marshal(def)
	if err != nil {
		return 0, err
	}
	if err := tx.Put(relKey, []byte("table:"+def.Name)); err != nil {
		return 0, err
	}
	if err := tx.Put(sqlSchemaKey(def.Name), rawDef); err != nil {
		return 0, err
	}
	return 0, nil
}

func (c *distributedSQLConn) execCreateUniqueIndex(ctx context.Context, tx *txn.CoordinatorTx, rawQuery string) (int64, error) {
	parsed, err := parseCreateUniqueIndexSQL(rawQuery)
	if err != nil {
		return 0, err
	}
	def, ok, err := c.connector.loadTableDefInTx(ctx, tx, parsed.TableName)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateUndefinedTable,
			Message: fmt.Sprintf("relation %q does not exist", parsed.TableName),
		}
	}
	schemaName, _ := sqlTableSchemaAndRel(def.Name)
	relKey := sqlRelationNameKey(schemaName, parsed.IndexName)
	if _, relExists, rerr := tx.GetFenced(ctx, relKey); rerr != nil {
		return 0, rerr
	} else if relExists {
		if parsed.IfNotExists {
			return 0, nil
		}
		return 0, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateDuplicateTable,
			Message: fmt.Sprintf("relation %q already exists", parsed.IndexName),
		}
	}
	for _, existing := range def.UniqueIndexes {
		if strings.EqualFold(existing.Name, parsed.IndexName) {
			if parsed.IfNotExists {
				return 0, nil
			}
			return 0, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateDuplicateTable,
				Message: fmt.Sprintf("relation %q already exists", parsed.IndexName),
			}
		}
	}
	for _, col := range parsed.Columns {
		if !slices.Contains(def.Columns, col) {
			return 0, &tdbsql.SQLStateError{
				Code:    "42703",
				Message: fmt.Sprintf("column %q of relation %q does not exist", col, def.Name),
			}
		}
		colType := def.ColumnTypes[col]
		if !isSupportedUniqueIndexType(colType) {
			return 0, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateFeatureNotSupported,
				Message: fmt.Sprintf("CREATE UNIQUE INDEX on column %q of type %q is not supported", col, colType),
			}
		}
	}

	// Validate existing rows transactionally (fenced even under REPEATABLE READ)
	// and backfill secondary unique index entries.
	prefix := sqlTablePrefix(def.Name)
	entries, err := tx.ScanFenced(ctx, prefix, sqlPrefixUpper(prefix))
	if err != nil {
		return 0, err
	}
	pkLower := strings.ToLower(def.PKCol)
	seen := make(map[string]string, len(entries))
	type idxEntry struct {
		key []byte
		pk  string
	}
	var backfill []idxEntry
	for _, e := range entries {
		var row map[string]*string
		if uerr := json.Unmarshal(e.Value, &row); uerr != nil {
			return 0, uerr
		}
		uKey, hasNull, kerr := sqlUniqueIndexKey(def, parsed.IndexName, parsed.Columns, row)
		if kerr != nil {
			return 0, kerr
		}
		if hasNull {
			continue
		}
		rowPK := ""
		if ptr := row[pkLower]; ptr != nil {
			rowPK = *ptr
		}
		if prevPK, dup := seen[string(uKey)]; dup {
			return 0, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateUniqueViolation,
				Message: fmt.Sprintf("could not create unique index %q: duplicate key value violates unique constraint (pks %s, %s)", parsed.IndexName, prevPK, rowPK),
			}
		}
		seen[string(uKey)] = rowPK
		backfill = append(backfill, idxEntry{key: uKey, pk: rowPK})
	}
	for _, b := range backfill {
		if err := tx.Put(b.key, []byte(b.pk)); err != nil {
			return 0, err
		}
	}

	def.UniqueIndexes = append(def.UniqueIndexes, sqlUniqueIndexDef{
		Name:    parsed.IndexName,
		Columns: append([]string(nil), parsed.Columns...),
	})
	def.Constraints.TableName = def.Name
	def.Constraints.UniqueSecondaryIndexes = appendUniqueStrings(def.Constraints.UniqueSecondaryIndexes, parsed.IndexName)
	rawDef, err := json.Marshal(def)
	if err != nil {
		return 0, err
	}
	if err := tx.Put(relKey, []byte("index:"+def.Name)); err != nil {
		return 0, err
	}
	if err := tx.Put(sqlSchemaKey(def.Name), rawDef); err != nil {
		return 0, err
	}
	return 0, nil
}

func (c *distributedSQLConn) execInsert(ctx context.Context, tx *txn.CoordinatorTx, q string, args []driver.NamedValue) (int64, error) {
	table, cols, vals, err := parseInsert(q, args)
	if err != nil {
		return 0, err
	}
	def, ok, err := c.connector.loadTableDefInTx(ctx, tx, table)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateUndefinedTable, Message: fmt.Sprintf("relation %q does not exist", table)}
	}
	if len(cols) == 0 {
		cols = def.Columns
	}
	if len(cols) != len(vals) {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "INSERT column/value count mismatch"}
	}
	for _, col := range cols {
		if err := requireTableColumn(def, col); err != nil {
			return 0, err
		}
	}
	pkLower := strings.ToLower(def.PKCol)
	row := make(map[string]*string, len(cols))
	for i, col := range cols {
		colLower := strings.ToLower(col)
		if vals[i].isNull {
			row[colLower] = nil
		} else {
			v := vals[i].val
			if colLower != pkLower {
				var verr error
				v, verr = validateColumnValueWithDef(def, colLower, v)
				if verr != nil {
					return 0, verr
				}
			}
			row[colLower] = &v
		}
	}
	for colLower, dflt := range def.Defaults {
		if _, present := row[colLower]; present {
			continue
		}
		if dflt.IsNull {
			row[colLower] = nil
			continue
		}
		v := dflt.Value
		if colLower != pkLower {
			var verr error
			v, verr = validateColumnValueWithDef(def, colLower, v)
			if verr != nil {
				return 0, verr
			}
		}
		row[colLower] = &v
	}
	pkPtr, ok := row[pkLower]
	if !ok || pkPtr == nil || *pkPtr == "" {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateNotNullViolation, Message: "missing primary key value"}
	}
	for _, col := range def.Columns {
		colLower := strings.ToLower(col)
		if !def.NotNullCols[colLower] {
			continue
		}
		if ptr, present := row[colLower]; !present || ptr == nil {
			return 0, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateNotNullViolation,
				Message: fmt.Sprintf("null value in column %q of relation %q violates not-null constraint", colLower, def.Name),
			}
		}
	}
	pkRaw := *pkPtr
	pkKey, nerr := normalizeTypedPKValue(def, pkRaw)
	if nerr != nil {
		return 0, nerr
	}
	pkStored := storedTypedPKValue(def, pkRaw, pkKey)
	row[pkLower] = &pkStored
	if err := enforceTableChecks(def, row); err != nil {
		return 0, err
	}
	if err := c.enforceForeignKeysOnWrite(ctx, tx, def, row); err != nil {
		return 0, err
	}
	key := sqlRowKey(def.Name, pkKey)
	if _, exists, gerr := tx.Get(ctx, key); gerr != nil {
		return 0, gerr
	} else if exists {
		return 0, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateUniqueViolation,
			Message: fmt.Sprintf("duplicate key value violates unique constraint %q (%s=%s)", def.Name, def.PKCol, pkStored),
		}
	}
	var uniqueKeys [][]byte
	for _, idx := range def.UniqueIndexes {
		uKey, hasNull, kerr := sqlUniqueIndexKey(def, idx.Name, idx.Columns, row)
		if kerr != nil {
			return 0, kerr
		}
		if hasNull {
			continue
		}
		if owner, exists, gerr := tx.Get(ctx, uKey); gerr != nil {
			return 0, gerr
		} else if exists {
			return 0, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateUniqueViolation,
				Message: fmt.Sprintf("duplicate key value violates unique constraint %q (existing pk=%s)", idx.Name, string(owner)),
			}
		}
		uniqueKeys = append(uniqueKeys, uKey)
	}
	raw, err := json.Marshal(row)
	if err != nil {
		return 0, err
	}
	if err := tx.Put(key, raw); err != nil {
		return 0, err
	}
	for _, uKey := range uniqueKeys {
		if err := tx.Put(uKey, []byte(pkKey)); err != nil {
			return 0, err
		}
	}
	return 1, nil
}

func (c *distributedSQLConn) execUpdate(ctx context.Context, tx *txn.CoordinatorTx, q string, args []driver.NamedValue) (int64, error) {
	table, sets, whereCol, whereVal, whereIsNull, err := parseUpdate(q, args)
	if err != nil {
		return 0, err
	}
	def, ok, err := c.connector.loadTableDefInTx(ctx, tx, table)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateUndefinedTable, Message: fmt.Sprintf("relation %q does not exist", table)}
	}
	if whereCol != "" {
		if err := requireTableColumn(def, whereCol); err != nil {
			return 0, err
		}
	}
	for k := range sets {
		if err := requireTableColumn(def, k); err != nil {
			return 0, err
		}
	}
	if whereCol == "" || !strings.EqualFold(whereCol, def.PKCol) {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateFeatureNotSupported, Message: "UPDATE requires WHERE <pk> = <val>"}
	}
	if whereIsNull {
		return 0, nil
	}
	normWherePK, nerr := normalizeTypedPKValue(def, whereVal)
	if nerr != nil {
		return 0, nerr
	}
	whereVal = normWherePK
	oldKey := sqlRowKey(def.Name, whereVal)
	raw, found, err := tx.Get(ctx, oldKey)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, nil
	}
	var oldRow map[string]*string
	if err := json.Unmarshal(raw, &oldRow); err != nil {
		return 0, err
	}
	pkLower := strings.ToLower(def.PKCol)
	newRow := make(map[string]*string, len(oldRow)+len(sets))
	for k, v := range oldRow {
		newRow[k] = v
	}
	for k, v := range sets {
		colLower := strings.ToLower(k)
		if v.isNull {
			newRow[colLower] = nil
		} else {
			val := v.val
			if colLower != pkLower {
				var verr error
				val, verr = validateColumnValueWithDef(def, colLower, val)
				if verr != nil {
					return 0, verr
				}
			}
			newRow[colLower] = &val
		}
	}
	newPK := whereVal
	if pkSet, updatesPK := sets[pkLower]; updatesPK {
		if pkSet.isNull || pkSet.val == "" {
			return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateNotNullViolation, Message: "primary key cannot be empty"}
		}
		normNewPK, nerr := normalizeTypedPKValue(def, pkSet.val)
		if nerr != nil {
			return 0, nerr
		}
		newPK = normNewPK
		storedNewPK := storedTypedPKValue(def, pkSet.val, normNewPK)
		newRow[pkLower] = &storedNewPK
	}
	if err := enforceTableChecks(def, newRow); err != nil {
		return 0, err
	}
	if err := c.enforceForeignKeysOnWrite(ctx, tx, def, newRow); err != nil {
		return 0, err
	}
	if err := c.enforceNoReferencingChildren(ctx, tx, def, oldKey, oldRow, newRow, false); err != nil {
		return 0, err
	}
	for _, col := range def.Columns {
		colLower := strings.ToLower(col)
		if !def.NotNullCols[colLower] {
			continue
		}
		if ptr, present := newRow[colLower]; !present || ptr == nil {
			return 0, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateNotNullViolation,
				Message: fmt.Sprintf("null value in column %q of relation %q violates not-null constraint", colLower, def.Name),
			}
		}
	}
	if newPK != whereVal {
		newKey := sqlRowKey(def.Name, newPK)
		if _, dup, gerr := tx.Get(ctx, newKey); gerr != nil {
			return 0, gerr
		} else if dup {
			return 0, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateUniqueViolation,
				Message: fmt.Sprintf("duplicate key value violates unique constraint %q (%s=%s)", def.Name, def.PKCol, newPK),
			}
		}
	}

	type idxUpdate struct {
		delKey []byte
		putKey []byte
	}
	var idxUpdates []idxUpdate
	for _, idx := range def.UniqueIndexes {
		oldUKey, oldNull, kerr := sqlUniqueIndexKey(def, idx.Name, idx.Columns, oldRow)
		if kerr != nil {
			return 0, kerr
		}
		newUKey, newNull, kerr := sqlUniqueIndexKey(def, idx.Name, idx.Columns, newRow)
		if kerr != nil {
			return 0, kerr
		}
		sameKey := !oldNull && !newNull && bytes.Equal(oldUKey, newUKey)
		if !newNull && !sameKey {
			if owner, exists, gerr := tx.Get(ctx, newUKey); gerr != nil {
				return 0, gerr
			} else if exists && string(owner) != whereVal {
				return 0, &tdbsql.SQLStateError{
					Code:    pgwire.SQLStateUniqueViolation,
					Message: fmt.Sprintf("duplicate key value violates unique constraint %q (existing pk=%s)", idx.Name, string(owner)),
				}
			}
		}
		var u idxUpdate
		if !oldNull && !sameKey {
			u.delKey = oldUKey
		}
		if !newNull && (!sameKey || newPK != whereVal) {
			u.putKey = newUKey
		}
		if u.delKey != nil || u.putKey != nil {
			idxUpdates = append(idxUpdates, u)
		}
	}

	updated, err := json.Marshal(newRow)
	if err != nil {
		return 0, err
	}
	if newPK != whereVal {
		if err := tx.Delete(oldKey); err != nil {
			return 0, err
		}
		if err := tx.Put(sqlRowKey(def.Name, newPK), updated); err != nil {
			return 0, err
		}
	} else {
		if err := tx.Put(oldKey, updated); err != nil {
			return 0, err
		}
	}
	for _, u := range idxUpdates {
		if u.delKey != nil {
			if err := tx.Delete(u.delKey); err != nil {
				return 0, err
			}
		}
		if u.putKey != nil {
			if err := tx.Put(u.putKey, []byte(newPK)); err != nil {
				return 0, err
			}
		}
	}
	return 1, nil
}

func (c *distributedSQLConn) execDelete(ctx context.Context, tx *txn.CoordinatorTx, q string, args []driver.NamedValue) (int64, error) {
	table, whereCol, whereVal, whereIsNull, err := parseDelete(q, args)
	if err != nil {
		return 0, err
	}
	def, ok, err := c.connector.loadTableDefInTx(ctx, tx, table)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateUndefinedTable, Message: fmt.Sprintf("relation %q does not exist", table)}
	}
	if whereCol != "" {
		if err := requireTableColumn(def, whereCol); err != nil {
			return 0, err
		}
	}
	if whereCol == "" || !strings.EqualFold(whereCol, def.PKCol) {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateFeatureNotSupported, Message: "DELETE requires WHERE <pk> = <val>"}
	}
	if whereIsNull {
		return 0, nil
	}
	normWherePK, nerr := normalizeTypedPKValue(def, whereVal)
	if nerr != nil {
		return 0, nerr
	}
	key := sqlRowKey(def.Name, normWherePK)
	raw, exists, gerr := tx.Get(ctx, key)
	if gerr != nil {
		return 0, gerr
	}
	if !exists {
		return 0, nil
	}
	var oldRow map[string]*string
	if uerr := json.Unmarshal(raw, &oldRow); uerr != nil {
		return 0, uerr
	}
	if err := c.enforceNoReferencingChildren(ctx, tx, def, key, oldRow, nil, true); err != nil {
		return 0, err
	}
	if err := tx.Delete(key); err != nil {
		return 0, err
	}
	for _, idx := range def.UniqueIndexes {
		uKey, hasNull, kerr := sqlUniqueIndexKey(def, idx.Name, idx.Columns, oldRow)
		if kerr != nil {
			return 0, kerr
		}
		if !hasNull {
			if err := tx.Delete(uKey); err != nil {
				return 0, err
			}
		}
	}
	return 1, nil
}

type distributedSQLStmt struct {
	conn  *distributedSQLConn
	query string
}

func (s *distributedSQLStmt) Close() error  { return nil }
func (s *distributedSQLStmt) NumInput() int { return -1 }
func (s *distributedSQLStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.conn.ExecContext(context.Background(), s.query, valuesToNamed(args))
}
func (s *distributedSQLStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}
func (s *distributedSQLStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.conn.QueryContext(context.Background(), s.query, valuesToNamed(args))
}
func (s *distributedSQLStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

type distributedSQLRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (r *distributedSQLRows) Columns() []string { return r.cols }
func (r *distributedSQLRows) Close() error      { return nil }
func (r *distributedSQLRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	row := r.rows[r.idx]
	r.idx++
	for i := 0; i < len(dest) && i < len(row); i++ {
		dest[i] = row[i]
	}
	return nil
}

// --- Lightweight SQL Helpers & Key Encoding ---

func encodeSQLKeyIdent(ident string) string {
	return url.PathEscape(strings.ToLower(ident))
}

func sqlTableSchemaAndRel(tableName string) (schema, rel string) {
	lower := strings.ToLower(tableName)
	if idx := strings.IndexByte(lower, '.'); idx > 0 && idx+1 < len(lower) {
		return lower[:idx], lower[idx+1:]
	}
	return "public", lower
}

func sqlRelationNameKey(schemaName, relName string) []byte {
	return []byte("sys/sql/rel/" + encodeSQLKeyIdent(schemaName) + "/" + encodeSQLKeyIdent(relName))
}

func sqlSchemaKey(table string) []byte {
	return []byte("sys/sql/schema/" + encodeSQLKeyIdent(table))
}

func isSupportedUniqueIndexType(colType string) bool {
	switch colType {
	case "", "text", "char", "int", "bool", "real", "float", "numeric", "uuid":
		return true
	default:
		return false
	}
}

func lowerHexByte(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c, true
	case c >= 'a' && c <= 'f':
		return c, true
	case c >= 'A' && c <= 'F':
		return c + ('a' - 'A'), true
	default:
		return 0, false
	}
}

// parseCanonicalUUID parses standard RFC 4122 / PostgreSQL UUID spellings
// (hyphenated 36-char, unhyphenated 32-char, braced `{...}`, and `urn:uuid:...`)
// and returns the canonical 36-character lowercase hyphenated representation.
func parseCanonicalUUID(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if len(s) >= 9 && strings.EqualFold(s[:9], "urn:uuid:") {
		s = s[9:]
	} else if len(s) >= 2 && s[0] == '{' && s[len(s)-1] == '}' {
		s = s[1 : len(s)-1]
	}
	var hexBuf [32]byte
	switch len(s) {
	case 32:
		for i := 0; i < 32; i++ {
			c, ok := lowerHexByte(s[i])
			if !ok {
				return "", false
			}
			hexBuf[i] = c
		}
	case 36:
		if s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
			return "", false
		}
		j := 0
		for i := 0; i < 36; i++ {
			if i == 8 || i == 13 || i == 18 || i == 23 {
				continue
			}
			c, ok := lowerHexByte(s[i])
			if !ok {
				return "", false
			}
			hexBuf[j] = c
			j++
		}
	default:
		return "", false
	}
	var out [36]byte
	copy(out[0:8], hexBuf[0:8])
	out[8] = '-'
	copy(out[9:13], hexBuf[8:12])
	out[13] = '-'
	copy(out[14:18], hexBuf[12:16])
	out[18] = '-'
	copy(out[19:23], hexBuf[16:20])
	out[23] = '-'
	copy(out[24:36], hexBuf[20:32])
	return string(out[:]), true
}

func parseSQLBool(raw string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "true", "t", "1", "yes", "y", "on":
		return true, true
	case "false", "f", "0", "no", "n", "off":
		return false, true
	default:
		return false, false
	}
}

func compareSQLOrderByValues(colType, a, b string) int {
	switch colType {
	case "int":
		ai, aerr := strconv.ParseInt(strings.TrimSpace(a), 10, 64)
		bi, berr := strconv.ParseInt(strings.TrimSpace(b), 10, 64)
		if aerr == nil && berr == nil {
			switch {
			case ai < bi:
				return -1
			case ai > bi:
				return 1
			default:
				return 0
			}
		}
	case "real", "float":
		bits := 64
		if colType == "real" {
			bits = 32
		}
		af, aerr := strconv.ParseFloat(strings.TrimSpace(a), bits)
		bf, berr := strconv.ParseFloat(strings.TrimSpace(b), bits)
		if aerr == nil && berr == nil {
			aNaN, bNaN := math.IsNaN(af), math.IsNaN(bf)
			if aNaN || bNaN {
				switch {
				case aNaN && bNaN:
					return 0
				case aNaN:
					return 1
				default:
					return -1
				}
			}
			switch {
			case af < bf:
				return -1
			case af > bf:
				return 1
			default:
				return 0
			}
		}
	case "numeric", "numeric_scaled":
		ar, aRank := parseNumericRank(a)
		br, bRank := parseNumericRank(b)
		if aRank < 3 && bRank < 3 {
			if aRank != bRank {
				if aRank < bRank {
					return -1
				}
				return 1
			}
			if aRank == 0 {
				return ar.Cmp(br)
			}
			return 0
		}
	case "bool":
		ab, aok := parseSQLBool(a)
		bb, bok := parseSQLBool(b)
		if aok && bok {
			switch {
			case !ab && bb:
				return -1
			case ab && !bb:
				return 1
			default:
				return 0
			}
		}
	case "char":
		return strings.Compare(strings.TrimRight(a, " "), strings.TrimRight(b, " "))
	case "uuid":
		au, aok := parseCanonicalUUID(a)
		bu, bok := parseCanonicalUUID(b)
		if aok && bok {
			return strings.Compare(au, bu)
		}
	}
	return strings.Compare(a, b)
}

func canonicalizeUniqueIndexValue(colName, colType, raw string) (string, error) {
	switch colType {
	case "", "text":
		return raw, nil
	case "char":
		// PostgreSQL BPCHAR/CHAR(n) equality ignores trailing ASCII spaces.
		return strings.TrimRight(raw, " "), nil
	case "uuid":
		canon, ok := parseCanonicalUUID(raw)
		if !ok {
			return "", &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type uuid on column %q: %q", colName, raw),
			}
		}
		return canon, nil
	case "int":
		n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
		if err != nil {
			return "", &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for integer column %q: %q", colName, raw),
			}
		}
		return strconv.FormatInt(n, 10), nil
	case "bool":
		switch strings.ToLower(strings.TrimSpace(raw)) {
		case "true", "t", "1", "yes", "y", "on":
			return "true", nil
		case "false", "f", "0", "no", "n", "off":
			return "false", nil
		default:
			return "", &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for boolean column %q: %q", colName, raw),
			}
		}
	case "real":
		f, err := strconv.ParseFloat(strings.TrimSpace(raw), 32)
		if err != nil {
			return "", &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for real column %q: %q", colName, raw),
			}
		}
		f32 := float32(f)
		if f32 == 0 {
			f32 = 0 // normalize -0.0 to 0.0
		}
		return strconv.FormatFloat(float64(f32), 'g', -1, 32), nil
	case "float":
		f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
		if err != nil {
			return "", &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for floating-point column %q: %q", colName, raw),
			}
		}
		if f == 0 {
			f = 0 // normalize -0.0 to 0.0
		}
		return strconv.FormatFloat(f, 'g', -1, 64), nil
	case "numeric":
		rat, ok := new(big.Rat).SetString(strings.TrimSpace(raw))
		if !ok {
			return "", &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for numeric column %q: %q", colName, raw),
			}
		}
		return rat.RatString(), nil
	default:
		return "", &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("unique index equality for column %q of type %q is not supported", colName, colType),
		}
	}
}

func parseNumericRank(raw string) (*big.Rat, int) {
	s := strings.TrimSpace(raw)
	switch strings.ToLower(s) {
	case "-inf", "-infinity":
		return nil, -1
	case "inf", "+inf", "infinity", "+infinity":
		return nil, 1
	case "nan":
		return nil, 2
	}
	if r, ok := new(big.Rat).SetString(s); ok {
		return r, 0
	}
	return nil, 3
}

func requireTableColumn(def *sqlTableDef, col string) error {
	if def != nil && slices.ContainsFunc(def.Columns, func(c string) bool {
		return strings.EqualFold(c, col)
	}) {
		return nil
	}
	return &tdbsql.SQLStateError{
		Code:    "42703",
		Message: fmt.Sprintf("column %q of relation %q does not exist", col, def.Name),
	}
}

func sqlColType(def *sqlTableDef, colLower string) string {
	if def == nil || def.ColumnTypes == nil {
		return ""
	}
	return def.ColumnTypes[colLower]
}

func validateNumericWithSpec(colName string, spec sqlNumericSpec, raw string) (string, error) {
	s := strings.TrimSpace(raw)
	r, rank := parseNumericRank(s)
	if rank >= 3 {
		return "", &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateInvalidTextRepr,
			Message: fmt.Sprintf("invalid input syntax for numeric column %q: %q", colName, raw),
		}
	}
	if rank == 2 {
		return "NaN", nil
	}
	if rank != 0 {
		return "", &tdbsql.SQLStateError{
			Code:    "22003",
			Message: fmt.Sprintf("numeric field overflow for column %q NUMERIC(%d, %d)", colName, spec.Precision, spec.Scale),
		}
	}
	scaleFactor := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(spec.Scale)), nil)
	scaled := new(big.Rat).Mul(r, new(big.Rat).SetInt(scaleFactor))
	neg := scaled.Sign() < 0
	num := new(big.Int).Abs(scaled.Num())
	den := new(big.Int).Set(scaled.Denom())
	q, rem := new(big.Int).QuoRem(num, den, new(big.Int))
	// Round half away from zero.
	if new(big.Int).Lsh(rem, 1).Cmp(den) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	limit := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(spec.Precision)), nil)
	if q.Cmp(limit) >= 0 {
		return "", &tdbsql.SQLStateError{
			Code:    "22003",
			Message: fmt.Sprintf("numeric field overflow for column %q NUMERIC(%d, %d)", colName, spec.Precision, spec.Scale),
		}
	}
	if neg && q.Sign() != 0 {
		q.Neg(q)
	}
	rounded := new(big.Rat).SetFrac(q, scaleFactor)
	return rounded.FloatString(spec.Scale), nil
}

func validateColumnValueWithDef(def *sqlTableDef, colLower, raw string) (string, error) {
	colType := sqlColType(def, colLower)
	if colType == "numeric_scaled" && def != nil && def.NumericSpecs != nil {
		if spec, ok := def.NumericSpecs[colLower]; ok {
			return validateNumericWithSpec(colLower, spec, raw)
		}
	}
	return validateColumnValue(colLower, colType, raw)
}

func validateColumnValue(colName, colType, raw string) (string, error) {
	switch colType {
	case "", "text":
		return raw, nil
	case "numeric", "numeric_scaled":
		s := strings.TrimSpace(raw)
		if _, rank := parseNumericRank(s); rank >= 3 {
			return "", &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for numeric column %q: %q", colName, raw),
			}
		}
		return s, nil
	case "int", "bool", "uuid", "real", "float", "char":
		return canonicalizeUniqueIndexValue(colName, colType, raw)
	default:
		return raw, nil
	}
}

func sqlValuesEqualTyped(colName, colType, a, b string) (bool, error) {
	switch colType {
	case "", "text":
		return a == b, nil
	case "numeric", "numeric_scaled":
		ar, aRank := parseNumericRank(a)
		br, bRank := parseNumericRank(b)
		if aRank >= 3 || bRank >= 3 {
			return false, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for numeric column %q", colName),
			}
		}
		if aRank != bRank {
			return false, nil
		}
		if aRank == 0 {
			return ar.Cmp(br) == 0, nil
		}
		return true, nil
	default:
		ca, err := canonicalizeUniqueIndexValue(colName, colType, a)
		if err != nil {
			return false, err
		}
		cb, err := canonicalizeUniqueIndexValue(colName, colType, b)
		if err != nil {
			return false, err
		}
		return ca == cb, nil
	}
}

func (c *distributedSQLConn) enforceForeignKeysOnWrite(ctx context.Context, tx *txn.CoordinatorTx, def *sqlTableDef, row map[string]*string) error {
	for _, fk := range def.ForeignKeys {
		localVals := make([]string, len(fk.Columns))
		hasNull := false
		for i, col := range fk.Columns {
			colLower := strings.ToLower(col)
			ptr, present := row[colLower]
			if !present || ptr == nil {
				hasNull = true
				break
			}
			localVals[i] = *ptr
		}
		if hasNull {
			continue
		}
		parentDef, ok, err := c.connector.loadTableDefInTx(ctx, tx, fk.RefTable)
		if err != nil {
			return err
		}
		if !ok {
			return &tdbsql.SQLStateError{
				Code:    "23503",
				Message: fmt.Sprintf("insert or update on table %q violates foreign key constraint %q: referenced relation %q does not exist", def.Name, fk.Name, fk.RefTable),
			}
		}
		refCols := fk.RefColumns
		if len(refCols) == 0 {
			if len(fk.Columns) != 1 {
				return &tdbsql.SQLStateError{
					Code:    "23503",
					Message: fmt.Sprintf("foreign key constraint %q on table %q missing referenced columns", fk.Name, def.Name),
				}
			}
			refCols = []string{parentDef.PKCol}
		}
		if len(refCols) != len(fk.Columns) {
			return &tdbsql.SQLStateError{
				Code:    "23503",
				Message: fmt.Sprintf("foreign key constraint %q column count mismatch", fk.Name),
			}
		}
		// Self-referencing FK: allow a prospective row to satisfy its own reference.
		selfRef := false
		defNames := normalizeSchemaLookupNames(def.Name)
		for _, pName := range normalizeSchemaLookupNames(parentDef.Name) {
			if slices.Contains(defNames, pName) {
				selfRef = true
				break
			}
		}
		if selfRef {
			selfMatch := true
			for i, rc := range refCols {
				rcLower := strings.ToLower(rc)
				selfPtr, present := row[rcLower]
				if !present || selfPtr == nil {
					selfMatch = false
					break
				}
				eq, eqErr := sqlValuesEqualTyped(rcLower, sqlColType(def, rcLower), *selfPtr, localVals[i])
				if eqErr != nil {
					return eqErr
				}
				if !eq {
					selfMatch = false
					break
				}
			}
			if selfMatch {
				continue
			}
		}
		if len(refCols) == 1 && strings.EqualFold(refCols[0], parentDef.PKCol) {
			parentPK, nerr := normalizeTypedPKValue(parentDef, localVals[0])
			if nerr != nil {
				return nerr
			}
			_, found, gerr := tx.GetFenced(ctx, sqlRowKey(parentDef.Name, parentPK))
			if gerr != nil {
				return gerr
			}
			if !found {
				return &tdbsql.SQLStateError{
					Code:    "23503",
					Message: fmt.Sprintf("insert or update on table %q violates foreign key constraint %q: key (%s)=(%s) is not present in table %q", def.Name, fk.Name, strings.Join(fk.Columns, ","), strings.Join(localVals, ","), parentDef.Name),
				}
			}
			continue
		}
		prefix := sqlTablePrefix(parentDef.Name)
		entries, serr := tx.ScanFenced(ctx, prefix, sqlPrefixUpper(prefix))
		if serr != nil {
			return serr
		}
		foundParent := false
		for _, e := range entries {
			var pRow map[string]*string
			if uerr := json.Unmarshal(e.Value, &pRow); uerr != nil {
				return uerr
			}
			match := true
			for i, rc := range refCols {
				rcLower := strings.ToLower(rc)
				pPtr, present := pRow[rcLower]
				if !present || pPtr == nil {
					match = false
					break
				}
				eq, eqErr := sqlValuesEqualTyped(rcLower, sqlColType(parentDef, rcLower), *pPtr, localVals[i])
				if eqErr != nil {
					return eqErr
				}
				if !eq {
					match = false
					break
				}
			}
			if match {
				foundParent = true
				break
			}
		}
		if !foundParent {
			return &tdbsql.SQLStateError{
				Code:    "23503",
				Message: fmt.Sprintf("insert or update on table %q violates foreign key constraint %q: key (%s)=(%s) is not present in table %q", def.Name, fk.Name, strings.Join(fk.Columns, ","), strings.Join(localVals, ","), parentDef.Name),
			}
		}
	}
	return nil
}

func (c *distributedSQLConn) enforceNoReferencingChildren(ctx context.Context, tx *txn.CoordinatorTx, parentDef *sqlTableDef, selfRowKey []byte, oldRow, newRow map[string]*string, isDelete bool) error {
	parentNames := normalizeSchemaLookupNames(parentDef.Name)
	schemaPrefix := []byte("sys/sql/schema/")
	schemaEntries, serr := tx.ScanFenced(ctx, schemaPrefix, sqlPrefixUpper(schemaPrefix))
	if serr != nil {
		return serr
	}
	for _, se := range schemaEntries {
		var childDef sqlTableDef
		if uerr := json.Unmarshal(se.Value, &childDef); uerr != nil {
			continue
		}
		isSelfTable := false
		for _, childCandidate := range normalizeSchemaLookupNames(childDef.Name) {
			if slices.Contains(parentNames, childCandidate) {
				isSelfTable = true
				break
			}
		}
		for _, fk := range childDef.ForeignKeys {
			matchesParent := false
			for _, refCandidate := range normalizeSchemaLookupNames(fk.RefTable) {
				if slices.Contains(parentNames, refCandidate) {
					matchesParent = true
					break
				}
			}
			if !matchesParent {
				continue
			}
			refCols := fk.RefColumns
			if len(refCols) == 0 {
				if len(fk.Columns) != 1 {
					continue
				}
				refCols = []string{parentDef.PKCol}
			}
			if len(refCols) != len(fk.Columns) {
				continue
			}
			oldVals := make([]string, len(refCols))
			hasNull := false
			changed := isDelete
			for i, rc := range refCols {
				rcLower := strings.ToLower(rc)
				oPtr, present := oldRow[rcLower]
				if !present || oPtr == nil {
					hasNull = true
					break
				}
				oldVals[i] = *oPtr
				if !isDelete {
					nPtr, nPresent := newRow[rcLower]
					if !nPresent || nPtr == nil {
						changed = true
					} else {
						eq, eqErr := sqlValuesEqualTyped(rcLower, sqlColType(parentDef, rcLower), *oPtr, *nPtr)
						if eqErr != nil {
							return eqErr
						}
						if !eq {
							changed = true
						}
					}
				}
			}
			if hasNull || !changed {
				continue
			}
			childPrefix := sqlTablePrefix(childDef.Name)
			childRows, cerr := tx.ScanFenced(ctx, childPrefix, sqlPrefixUpper(childPrefix))
			if cerr != nil {
				return cerr
			}
			for _, ce := range childRows {
				var cRow map[string]*string
				if isSelfTable && len(selfRowKey) > 0 && bytes.Equal(ce.Key, selfRowKey) {
					if isDelete || newRow == nil {
						continue
					}
					cRow = newRow
				} else if uerr := json.Unmarshal(ce.Value, &cRow); uerr != nil {
					return uerr
				}
				match := true
				for i, cc := range fk.Columns {
					ccLower := strings.ToLower(cc)
					cPtr, present := cRow[ccLower]
					if !present || cPtr == nil {
						match = false
						break
					}
					rcLower := strings.ToLower(refCols[i])
					eq, eqErr := sqlValuesEqualTyped(rcLower, sqlColType(parentDef, rcLower), *cPtr, oldVals[i])
					if eqErr != nil {
						return eqErr
					}
					if !eq {
						match = false
						break
					}
				}
				if match {
					return &tdbsql.SQLStateError{
						Code:    "23503",
						Message: fmt.Sprintf("update or delete on table %q violates foreign key constraint %q on table %q", parentDef.Name, fk.Name, childDef.Name),
					}
				}
			}
		}
	}
	return nil
}

func checkUnsupportedFKAction(tokens []string) error {
	for i := 0; i+2 < len(tokens); i++ {
		if tokens[i] == "ON" && (tokens[i+1] == "DELETE" || tokens[i+1] == "UPDATE") {
			act := tokens[i+2]
			if act == "RESTRICT" {
				continue
			}
			if act == "NO" && i+3 < len(tokens) && tokens[i+3] == "ACTION" {
				continue
			}
			return &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateFeatureNotSupported,
				Message: fmt.Sprintf("unsupported foreign key action ON %s %s", tokens[i+1], act),
			}
		}
	}
	return nil
}

func parseReferencesTarget(afterRefs string) (string, []string, error) {
	refTable, tail := extractLeadingColumnIdentAndRest(afterRefs)
	if refTable == "" {
		return "", nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "REFERENCES missing target table"}
	}
	var refCols []string
	tail = strings.TrimSpace(tail)
	if strings.HasPrefix(tail, "(") {
		closePos, ok := extractBalancedParens(tail, 0)
		if !ok {
			return "", nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "unclosed '(' in REFERENCES clause"}
		}
		for _, p := range splitTopLevelCommas(tail[1:closePos]) {
			rc, _ := extractLeadingColumnIdentAndRest(p)
			if rc == "" {
				return "", nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "empty column in REFERENCES clause"}
			}
			refCols = append(refCols, rc)
		}
	}
	return refTable, refCols, nil
}

func extractInlineForeignKeysFromClause(clause, inlineCol string) ([]sqlForeignKeyDef, error) {
	var out []sqlForeignKeyDef
	remaining := clause
	for len(remaining) > 0 {
		refIdx := indexFoldASCII(remaining, "REFERENCES")
		if refIdx < 0 {
			break
		}
		// Ensure word boundaries outside quotes (re-check cleanly).
		beforeOK := refIdx == 0 || isSQLWordBoundary(remaining[refIdx-1])
		afterStart := refIdx + len("REFERENCES")
		afterOK := afterStart == len(remaining) || isSQLWordBoundary(remaining[afterStart])
		if !beforeOK || !afterOK {
			remaining = remaining[afterStart:]
			continue
		}
		after := strings.TrimSpace(remaining[afterStart:])
		refTable, refCols, err := parseReferencesTarget(after)
		if err != nil {
			return nil, err
		}
		if len(refCols) > 0 && len(refCols) != 1 {
			return nil, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateSyntaxError,
				Message: "FOREIGN KEY column count must match REFERENCES column count",
			}
		}
		// Slice up to the next REFERENCES keyword to check ON DELETE/UPDATE actions for this FK.
		nextIdx := indexFoldASCII(after, "REFERENCES")
		seg := after
		if nextIdx >= 0 {
			seg = after[:nextIdx]
			remaining = after[nextIdx:]
		} else {
			remaining = ""
		}
		if err := checkUnsupportedFKAction(sqlUpperWordTokens(seg)); err != nil {
			return nil, err
		}
		out = append(out, sqlForeignKeyDef{
			Columns:    []string{inlineCol},
			RefTable:   refTable,
			RefColumns: refCols,
		})
	}
	return out, nil
}

func extractForeignKeyFromClause(clause string, inlineCol string) (sqlForeignKeyDef, bool, error) {
	tokens := sqlUpperWordTokens(clause)
	if !hasTokenSeq(tokens, "REFERENCES") {
		return sqlForeignKeyDef{}, false, nil
	}
	if err := checkUnsupportedFKAction(tokens); err != nil {
		return sqlForeignKeyDef{}, false, err
	}
	var fkName string
	if inlineCol == "" && strings.EqualFold(leadingIdentWord(clause), "CONSTRAINT") {
		rest := strings.TrimSpace(clause[len("CONSTRAINT"):])
		fkName, _ = extractLeadingColumnIdentAndRest(rest)
	}
	var localCols []string
	if inlineCol != "" {
		localCols = []string{inlineCol}
	} else {
		fkIdx := indexFoldASCII(clause, "FOREIGN")
		if fkIdx < 0 {
			return sqlForeignKeyDef{}, false, nil
		}
		afterFK := clause[fkIdx:]
		openPos := strings.IndexByte(afterFK, '(')
		if openPos < 0 {
			return sqlForeignKeyDef{}, false, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed FOREIGN KEY constraint"}
		}
		closePos, ok := extractBalancedParens(afterFK, openPos)
		if !ok {
			return sqlForeignKeyDef{}, false, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "unclosed '(' in FOREIGN KEY constraint"}
		}
		for _, p := range splitTopLevelCommas(afterFK[openPos+1 : closePos]) {
			col, _ := extractLeadingColumnIdentAndRest(p)
			if col == "" {
				return sqlForeignKeyDef{}, false, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "empty column in FOREIGN KEY constraint"}
			}
			localCols = append(localCols, col)
		}
	}
	refIdx := indexFoldASCII(clause, "REFERENCES")
	if refIdx < 0 {
		return sqlForeignKeyDef{}, false, nil
	}
	refTable, refCols, err := parseReferencesTarget(strings.TrimSpace(clause[refIdx+len("REFERENCES"):]))
	if err != nil {
		return sqlForeignKeyDef{}, false, err
	}
	if len(refCols) > 0 && len(refCols) != len(localCols) {
		return sqlForeignKeyDef{}, false, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateSyntaxError,
			Message: "FOREIGN KEY column count must match REFERENCES column count",
		}
	}
	return sqlForeignKeyDef{
		Name:       fkName,
		Columns:    localCols,
		RefTable:   refTable,
		RefColumns: refCols,
	}, true, nil
}

func storedTypedPKValue(def *sqlTableDef, raw, canonicalKey string) string {
	if def != nil && def.ColumnTypes != nil {
		colType := def.ColumnTypes[strings.ToLower(def.PKCol)]
		if colType == "numeric" || colType == "numeric_scaled" {
			return strings.TrimSpace(raw)
		}
	}
	return canonicalKey
}

func normalizeTypedPKValue(def *sqlTableDef, raw string) (string, error) {
	if def == nil {
		return raw, nil
	}
	pkLower := strings.ToLower(def.PKCol)
	colType := ""
	if def.ColumnTypes != nil {
		colType = def.ColumnTypes[pkLower]
	}
	switch colType {
	case "int", "bool", "uuid", "real", "float", "numeric", "char":
		return canonicalizeUniqueIndexValue(pkLower, colType, raw)
	default:
		return raw, nil
	}
}

func sqlUniqueIndexKey(def *sqlTableDef, indexName string, cols []string, row map[string]*string) ([]byte, bool, error) {
	var b strings.Builder
	b.WriteString("sql_uidx/")
	b.WriteString(encodeSQLKeyIdent(def.Name))
	b.WriteByte('/')
	b.WriteString(encodeSQLKeyIdent(indexName))
	b.WriteByte('/')
	for _, col := range cols {
		colLower := strings.ToLower(col)
		ptr, ok := row[colLower]
		if !ok || ptr == nil {
			return nil, true, nil
		}
		colType := ""
		if def != nil && def.ColumnTypes != nil {
			colType = def.ColumnTypes[colLower]
		}
		val, err := canonicalizeUniqueIndexValue(colLower, colType, *ptr)
		if err != nil {
			return nil, false, err
		}
		b.WriteString(strconv.Itoa(len(val)))
		b.WriteByte(':')
		b.WriteString(val)
		b.WriteByte(';')
	}
	return []byte(b.String()), false, nil
}

func sqlTablePrefix(table string) []byte {
	return []byte("sql/" + encodeSQLKeyIdent(table) + "/")
}

func sqlRowKey(table, pk string) []byte {
	return []byte("sql/" + encodeSQLKeyIdent(table) + "/" + pk)
}

func sqlPrefixUpper(prefix []byte) []byte {
	out := append([]byte(nil), prefix...)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] < 0xff {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

type sqlScalarValue struct {
	val    string
	isNull bool
}

// resolveSQLScalarExpr binds PostgreSQL $N positional parameters strictly as
// data (preserving nil as SQL NULL) and unquotes SQL scalar literals (treating
// unquoted NULL case-insensitively as SQL NULL).
func resolveSQLScalarExpr(raw string, args []driver.NamedValue) (sqlScalarValue, error) {
	s := strings.TrimSpace(raw)
	if len(s) >= 2 && s[0] == '$' {
		if idx, err := strconv.Atoi(s[1:]); err == nil && idx >= 1 {
			for _, a := range args {
				if a.Ordinal == idx {
					if a.Value == nil {
						return sqlScalarValue{isNull: true}, nil
					}
					return sqlScalarValue{val: formatDriverArgValue(a.Value)}, nil
				}
			}
			if idx <= len(args) {
				if args[idx-1].Value == nil {
					return sqlScalarValue{isNull: true}, nil
				}
				return sqlScalarValue{val: formatDriverArgValue(args[idx-1].Value)}, nil
			}
			return sqlScalarValue{}, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateInvalidParameter,
				Message: fmt.Sprintf("missing parameter %s", s),
			}
		}
	}
	if strings.EqualFold(s, "NULL") {
		return sqlScalarValue{isNull: true}, nil
	}
	return sqlScalarValue{val: unquoteSQLScalar(s)}, nil
}

// resolveSQLValueExpr binds PostgreSQL $N positional parameters strictly as
// data (never rewriting SQL query text) and unquotes SQL scalar literals.
func resolveSQLValueExpr(raw string, args []driver.NamedValue) (string, error) {
	sv, err := resolveSQLScalarExpr(raw, args)
	if err != nil {
		return "", err
	}
	return sv.val, nil
}

func formatDriverArgValue(v driver.Value) string {
	switch x := v.(type) {
	case nil:
		return ""
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(x)
	}
}

func unquoteSQLIdentifier(s string) string {
	return unquoteDDLIdent(s)
}

func unquoteSQLScalar(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		return strings.ReplaceAll(s[1:len(s)-1], "''", "'")
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return strings.ReplaceAll(s[1:len(s)-1], `""`, `"`)
	}
	return s
}

func indexUnquotedByte(s string, target byte) int {
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == quote {
				if i+1 < len(s) && s[i+1] == quote {
					i++
					continue
				}
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' {
			quote = c
			continue
		}
		if c == target {
			return i
		}
	}
	return -1
}

func stripSQLCommentsKeepLiterals(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		switch {
		case s[i] == '-' && i+1 < len(s) && s[i+1] == '-':
			b.WriteByte(' ')
			i += 2
			for i < len(s) && s[i] != '\n' {
				i++
			}
		case s[i] == '/' && i+1 < len(s) && s[i+1] == '*':
			b.WriteByte(' ')
			i += 2
			depth := 1
			for i < len(s) && depth > 0 {
				if s[i] == '/' && i+1 < len(s) && s[i+1] == '*' {
					depth++
					i += 2
				} else if s[i] == '*' && i+1 < len(s) && s[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
		case s[i] == '\'', s[i] == '"':
			q := s[i]
			b.WriteByte(q)
			i++
			for i < len(s) {
				c := s[i]
				b.WriteByte(c)
				i++
				if c == q {
					if i < len(s) && s[i] == q {
						b.WriteByte(q)
						i++
						continue
					}
					break
				}
			}
		default:
			b.WriteByte(s[i])
			i++
		}
	}
	return b.String()
}

func extractBalancedParens(s string, openPos int) (int, bool) {
	depth := 0
	var quote byte
	for i := openPos; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == quote {
				if i+1 < len(s) && s[i+1] == quote {
					i++
					continue
				}
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' {
			quote = c
			continue
		}
		if c == '(' {
			depth++
		} else if c == ')' {
			depth--
			if depth == 0 {
				return i, true
			}
		}
	}
	return -1, false
}

func parseSimpleCheckExpr(expr, name string) (sqlCheckConstraint, error) {
	s := strings.TrimSpace(expr)
	for strings.HasPrefix(s, "(") {
		if closePos, ok := extractBalancedParens(s, 0); ok && closePos == len(s)-1 {
			s = strings.TrimSpace(s[1:closePos])
			continue
		}
		break
	}
	opIdx := -1
	op := ""
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == quote {
				if i+1 < len(s) && s[i+1] == quote {
					i++
					continue
				}
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' {
			quote = c
			continue
		}
		if i+1 < len(s) {
			two := s[i : i+2]
			if two == ">=" || two == "<=" || two == "!=" || two == "<>" {
				opIdx, op = i, two
				break
			}
		}
		if c == '>' || c == '<' || c == '=' {
			opIdx, op = i, s[i:i+1]
			break
		}
	}
	if opIdx < 0 {
		return sqlCheckConstraint{}, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("unsupported CHECK constraint %q: only simple column <op> literal is supported", strings.TrimSpace(expr)),
		}
	}
	lhs := strings.TrimSpace(s[:opIdx])
	rhs := strings.TrimSpace(s[opIdx+len(op):])
	if !isSimpleSQLColumnIdent(lhs) || !isSupportedSQLScalarLiteral(rhs) {
		return sqlCheckConstraint{}, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("unsupported CHECK constraint %q: only simple column <op> literal is supported", strings.TrimSpace(expr)),
		}
	}
	val, err := resolveSQLScalarExpr(rhs, nil)
	if err != nil {
		return sqlCheckConstraint{}, err
	}
	col := strings.ToLower(unquoteSQLIdentifier(lhs))
	if name == "" {
		name = fmt.Sprintf("check_%s", col)
	}
	return sqlCheckConstraint{
		Name:   name,
		Column: col,
		Op:     op,
		Value:  val.val,
		IsNull: val.isNull,
	}, nil
}

func extractCheckConstraintsFromClause(rawClause string, fallbackCol string) ([]sqlCheckConstraint, error) {
	var out []sqlCheckConstraint
	remaining := rawClause
	for len(remaining) > 0 {
		if !hasUnquotedKeywordASCII(remaining, "CHECK") {
			break
		}
		var quote byte
		checkStart := -1
		pos := -1
		for i := 0; i < len(remaining); i++ {
			c := remaining[i]
			if quote != 0 {
				if c == quote {
					if i+1 < len(remaining) && remaining[i+1] == quote {
						i++
						continue
					}
					quote = 0
				}
				continue
			}
			if c == '\'' || c == '"' {
				quote = c
				continue
			}
			if hasPrefixFoldASCII(remaining[i:], "CHECK") {
				beforeOK := i == 0 || isSQLWordBoundary(remaining[i-1])
				afterIdx := i + len("CHECK")
				afterOK := afterIdx == len(remaining) || isSQLWordBoundary(remaining[afterIdx])
				if beforeOK && afterOK {
					checkStart = i
					pos = afterIdx
					break
				}
			}
		}
		if pos < 0 {
			break
		}
		var cName string
		prefixTokens := sqlWordPositions(remaining[:checkStart])
		if len(prefixTokens) >= 2 && strings.EqualFold(prefixTokens[len(prefixTokens)-2], "CONSTRAINT") {
			cName = strings.ToLower(unquoteDDLIdent(prefixTokens[len(prefixTokens)-1]))
		}
		after := strings.TrimSpace(remaining[pos:])
		if !strings.HasPrefix(after, "(") {
			return nil, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateSyntaxError,
				Message: "malformed CHECK constraint",
			}
		}
		closePos, ok := extractBalancedParens(after, 0)
		if !ok {
			return nil, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateSyntaxError,
				Message: "unclosed '(' in CHECK constraint",
			}
		}
		chk, err := parseSimpleCheckExpr(after[1:closePos], cName)
		if err != nil {
			return nil, err
		}
		if fallbackCol != "" && chk.Name == "check_"+chk.Column {
			chk.Name = fmt.Sprintf("check_%s", fallbackCol)
		}
		out = append(out, chk)
		remaining = after[closePos+1:]
	}
	return out, nil
}

func sqlWordPositions(s string) []string {
	var words []string
	i := 0
	for i < len(s) {
		for i < len(s) && isSQLWordBoundary(s[i]) {
			i++
		}
		if i >= len(s) {
			break
		}
		if s[i] == '"' {
			start := i
			i++
			for i < len(s) {
				if s[i] == '"' {
					if i+1 < len(s) && s[i+1] == '"' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			words = append(words, s[start:i])
			continue
		}
		start := i
		for i < len(s) && !isSQLWordBoundary(s[i]) {
			i++
		}
		words = append(words, s[start:i])
	}
	return words
}

func enforceTableChecks(def *sqlTableDef, row map[string]*string) error {
	for _, chk := range def.Checks {
		colLower := strings.ToLower(chk.Column)
		ptr, present := row[colLower]
		if !present || ptr == nil || chk.IsNull {
			continue
		}
		colType := ""
		if def.ColumnTypes != nil {
			colType = def.ColumnTypes[colLower]
		}
		var (
			cmp int
			ok  bool
		)
		switch colType {
		case "int":
			ai, aerr := strconv.ParseInt(strings.TrimSpace(*ptr), 10, 64)
			if aerr != nil {
				return &tdbsql.SQLStateError{
					Code:    pgwire.SQLStateInvalidTextRepr,
					Message: fmt.Sprintf("invalid input syntax for integer column %q", colLower),
				}
			}
			if bi, berr := strconv.ParseInt(strings.TrimSpace(chk.Value), 10, 64); berr == nil {
				switch {
				case ai < bi:
					cmp = -1
				case ai > bi:
					cmp = 1
				}
			} else {
				br, bRank := parseNumericRank(chk.Value)
				if bRank >= 3 {
					return &tdbsql.SQLStateError{
						Code:    pgwire.SQLStateInvalidTextRepr,
						Message: fmt.Sprintf("invalid input syntax for integer column %q", colLower),
					}
				}
				switch {
				case bRank < 0:
					cmp = 1
				case bRank > 0:
					cmp = -1
				default:
					cmp = new(big.Rat).SetInt64(ai).Cmp(br)
				}
			}
		case "real", "float":
			bits := 64
			if colType == "real" {
				bits = 32
			}
			af, aerr := strconv.ParseFloat(strings.TrimSpace(*ptr), bits)
			bf, berr := strconv.ParseFloat(strings.TrimSpace(chk.Value), bits)
			if aerr != nil || berr != nil {
				return &tdbsql.SQLStateError{
					Code:    pgwire.SQLStateInvalidTextRepr,
					Message: fmt.Sprintf("invalid input syntax for floating-point column %q", colLower),
				}
			}
			aNaN, bNaN := math.IsNaN(af), math.IsNaN(bf)
			if aNaN || bNaN {
				switch {
				case aNaN && bNaN:
					cmp = 0
				case aNaN:
					cmp = 1
				default:
					cmp = -1
				}
			} else {
				switch {
				case af < bf:
					cmp = -1
				case af > bf:
					cmp = 1
				}
			}
		case "numeric", "numeric_scaled":
			ar, aRank := parseNumericRank(*ptr)
			br, bRank := parseNumericRank(chk.Value)
			if aRank >= 3 || bRank >= 3 {
				return &tdbsql.SQLStateError{
					Code:    pgwire.SQLStateInvalidTextRepr,
					Message: fmt.Sprintf("invalid input syntax for numeric column %q", colLower),
				}
			}
			switch {
			case aRank < bRank:
				cmp = -1
			case aRank > bRank:
				cmp = 1
			case aRank == 0:
				cmp = ar.Cmp(br)
			}
		case "bool":
			ab, aok := parseSQLBool(*ptr)
			bb, bok := parseSQLBool(chk.Value)
			if !aok || !bok {
				return &tdbsql.SQLStateError{
					Code:    pgwire.SQLStateInvalidTextRepr,
					Message: fmt.Sprintf("invalid input syntax for boolean column %q", colLower),
				}
			}
			if ab != bb {
				if !ab {
					cmp = -1
				} else {
					cmp = 1
				}
			}
		default:
			cmp = compareSQLOrderByValues(colType, *ptr, chk.Value)
		}
		switch chk.Op {
		case ">":
			ok = cmp > 0
		case ">=":
			ok = cmp >= 0
		case "<":
			ok = cmp < 0
		case "<=":
			ok = cmp <= 0
		case "=":
			ok = cmp == 0
		case "!=", "<>":
			ok = cmp != 0
		}
		if !ok {
			return &tdbsql.SQLStateError{
				Code:    "23514",
				Message: fmt.Sprintf("new row for relation %q violates check constraint %q", def.Name, chk.Name),
			}
		}
	}
	return nil
}

func parseCreateTable(q string) (*sqlTableDef, bool, error) {
	sanitized := stripSQLCommentsAndLiterals(q)
	commentStripped := stripSQLCommentsKeepLiterals(q)
	openIdx, closeIdx, name := findCreateTableBody(sanitized)
	if openIdx < 0 || closeIdx <= openIdx || name == "" {
		return nil, false, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed CREATE TABLE"}
	}
	rawOpenIdx, rawCloseIdx, _ := findCreateTableBody(commentStripped)
	if rawOpenIdx < 0 || rawCloseIdx <= rawOpenIdx {
		return nil, false, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed CREATE TABLE"}
	}
	ifNotExists := hasTokenSeq(sqlUpperWordTokens(sanitized[:openIdx]), "IF", "NOT", "EXISTS")
	body := sanitized[openIdx+1 : closeIdx]
	sanitizedParts := splitTopLevelCommas(body)
	rawParts := splitTopLevelCommas(commentStripped[rawOpenIdx+1 : rawCloseIdx])
	if len(rawParts) != len(sanitizedParts) {
		return nil, false, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed CREATE TABLE"}
	}
	var cols []string
	colTypes := make(map[string]string)
	var numericSpecs map[string]sqlNumericSpec
	var notNullCols map[string]bool
	var defaults map[string]sqlColumnDefault
	var rawUniques []sqlUniqueIndexDef
	var checks []sqlCheckConstraint
	var fks []sqlForeignKeyDef
	var pk string
	for partIdx, part := range sanitizedParts {
		clean := strings.TrimSpace(part)
		if clean == "" {
			continue
		}
		rawClean := strings.TrimSpace(rawParts[partIdx])
		if clean[0] != '"' {
			lead := strings.ToUpper(leadingIdentWord(clean))
			switch lead {
			case "CONSTRAINT", "PRIMARY", "FOREIGN", "UNIQUE", "CHECK":
				tablePK, pkErr := extractTablePrimaryKeyCol(clean)
				if pkErr != nil {
					return nil, false, pkErr
				}
				if tablePK != "" {
					if pk != "" {
						return nil, false, &tdbsql.SQLStateError{
							Code:    pgwire.SQLStateFeatureNotSupported,
							Message: "multiple PRIMARY KEY constraints are not supported in distributed SQL",
						}
					}
					pk = tablePK
				}
				uName, uCols, uErr := extractTableUniqueCols(clean)
				if uErr != nil {
					return nil, false, uErr
				}
				if len(uCols) > 0 {
					rawUniques = append(rawUniques, sqlUniqueIndexDef{Name: uName, Columns: uCols})
				}
				if hasTokenSeq(sqlUpperWordTokens(clean), "CHECK") {
					parsedChecks, cErr := extractCheckConstraintsFromClause(rawClean, "")
					if cErr != nil {
						return nil, false, cErr
					}
					checks = append(checks, parsedChecks...)
				}
				if fk, hasFK, fkErr := extractForeignKeyFromClause(clean, ""); fkErr != nil {
					return nil, false, fkErr
				} else if hasFK {
					fks = append(fks, fk)
				}
				continue
			}
		}
		colName, rest := extractLeadingColumnIdentAndRest(clean)
		if colName == "" {
			continue
		}
		cols = append(cols, colName)
		colType, numSpec, typeErr := parseDeclaredColumnTypeFamilyAndSpec(rest)
		if typeErr != nil {
			return nil, false, typeErr
		}
		colTypes[colName] = colType
		if numSpec != nil {
			if numericSpecs == nil {
				numericSpecs = make(map[string]sqlNumericSpec)
			}
			numericSpecs[colName] = *numSpec
		}
		restTokens := sqlUpperWordTokens(rest)
		for i := 0; i+1 < len(restTokens); i++ {
			if restTokens[i] == "NOT" && restTokens[i+1] == "NULL" && (i == 0 || restTokens[i-1] != "IS") {
				if notNullCols == nil {
					notNullCols = make(map[string]bool)
				}
				notNullCols[colName] = true
				break
			}
		}
		if hasTokenSeq(restTokens, "PRIMARY", "KEY") {
			if pk != "" {
				return nil, false, &tdbsql.SQLStateError{
					Code:    pgwire.SQLStateFeatureNotSupported,
					Message: "multiple PRIMARY KEY constraints are not supported in distributed SQL",
				}
			}
			pk = colName
		}
		if hasTokenSeq(restTokens, "UNIQUE") {
			rawUniques = append(rawUniques, sqlUniqueIndexDef{Columns: []string{colName}})
		}
		if hasTokenSeq(restTokens, "DEFAULT") {
			_, rawRest := extractLeadingColumnIdentAndRest(rawClean)
			dflt, hasDflt, dErr := extractDefaultFromColumnClause(rawRest, colName, colTypes[colName], numSpec)
			if dErr != nil {
				return nil, false, dErr
			}
			if hasDflt {
				if defaults == nil {
					defaults = make(map[string]sqlColumnDefault)
				}
				defaults[colName] = dflt
			}
		}
		if hasTokenSeq(restTokens, "CHECK") {
			_, rawRest := extractLeadingColumnIdentAndRest(rawClean)
			parsedChecks, cErr := extractCheckConstraintsFromClause(rawRest, colName)
			if cErr != nil {
				return nil, false, cErr
			}
			checks = append(checks, parsedChecks...)
		}
		if hasTokenSeq(restTokens, "REFERENCES") {
			parsedFKs, fkErr := extractInlineForeignKeysFromClause(rest, colName)
			if fkErr != nil {
				return nil, false, fkErr
			}
			fks = append(fks, parsedFKs...)
		}
	}
	if len(cols) == 0 {
		return nil, false, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "CREATE TABLE requires >= 1 column"}
	}
	if pk == "" {
		pk = cols[0]
	}
	if colTypes[pk] == "numeric_scaled" {
		return nil, false, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("PRIMARY KEY column %q of scaled numeric type is not supported in distributed SQL", pk),
		}
	}
	for _, chk := range checks {
		if !slices.Contains(cols, chk.Column) {
			return nil, false, &tdbsql.SQLStateError{
				Code:    "42703",
				Message: fmt.Sprintf("column %q referenced in CHECK constraint does not exist", chk.Column),
			}
		}
	}
	for i := range fks {
		for _, fc := range fks[i].Columns {
			if !slices.Contains(cols, fc) {
				return nil, false, &tdbsql.SQLStateError{
					Code:    "42703",
					Message: fmt.Sprintf("column %q referenced in FOREIGN KEY constraint does not exist", fc),
				}
			}
		}
		if fks[i].Name == "" {
			fks[i].Name = fmt.Sprintf("%s_%s_fkey", name, strings.Join(fks[i].Columns, "_"))
		}
	}
	var uniqueIndexes []sqlUniqueIndexDef
	if len(rawUniques) > 0 {
		usedNames := make(map[string]bool, len(rawUniques))
		for _, u := range rawUniques {
			// Skip redundant single-column UNIQUE on the primary key column.
			if len(u.Columns) == 1 && u.Columns[0] == pk {
				continue
			}
			for _, uCol := range u.Columns {
				if !slices.Contains(cols, uCol) {
					return nil, false, &tdbsql.SQLStateError{
						Code:    "42703",
						Message: fmt.Sprintf("column %q referenced in UNIQUE constraint does not exist", uCol),
					}
				}
			}
			idxName := u.Name
			if idxName == "" {
				idxName = fmt.Sprintf("%s_%s_key", name, strings.Join(u.Columns, "_"))
			}
			baseName := idxName
			for suffix := 1; usedNames[idxName]; suffix++ {
				idxName = fmt.Sprintf("%s_%d", baseName, suffix)
			}
			usedNames[idxName] = true
			uniqueIndexes = append(uniqueIndexes, sqlUniqueIndexDef{
				Name:    idxName,
				Columns: u.Columns,
			})
		}
	}
	return &sqlTableDef{Name: name, Columns: cols, ColumnTypes: colTypes, NumericSpecs: numericSpecs, NotNullCols: notNullCols, Defaults: defaults, Checks: checks, ForeignKeys: fks, PKCol: pk, UniqueIndexes: uniqueIndexes}, ifNotExists, nil
}

func extractDefaultFromColumnClause(rawRest, colName, colType string, numSpec *sqlNumericSpec) (sqlColumnDefault, bool, error) {
	var quote byte
	pos := -1
	for i := 0; i < len(rawRest); i++ {
		c := rawRest[i]
		if quote != 0 {
			if c == quote {
				if i+1 < len(rawRest) && rawRest[i+1] == quote {
					i++
					continue
				}
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' {
			quote = c
			continue
		}
		if hasPrefixFoldASCII(rawRest[i:], "DEFAULT") {
			beforeOK := i == 0 || isSQLWordBoundary(rawRest[i-1])
			afterIdx := i + len("DEFAULT")
			afterOK := afterIdx == len(rawRest) || isSQLWordBoundary(rawRest[afterIdx])
			if beforeOK && afterOK {
				pos = afterIdx
				break
			}
		}
	}
	if pos < 0 {
		return sqlColumnDefault{}, false, nil
	}
	after := strings.TrimSpace(rawRest[pos:])
	if after == "" {
		return sqlColumnDefault{}, false, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateSyntaxError,
			Message: fmt.Sprintf("column %q DEFAULT missing expression", colName),
		}
	}
	expr := ""
	endIdx := 0
	switch after[0] {
	case '\'':
		end := -1
		for i := 1; i < len(after); i++ {
			if after[i] == '\'' {
				if i+1 < len(after) && after[i+1] == '\'' {
					i++
					continue
				}
				end = i + 1
				break
			}
		}
		if end < 0 {
			return sqlColumnDefault{}, false, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateSyntaxError,
				Message: fmt.Sprintf("unterminated string literal in DEFAULT for column %q", colName),
			}
		}
		expr = after[:end]
		endIdx = end
	case '(':
		closePos, ok := extractBalancedParens(after, 0)
		if !ok {
			return sqlColumnDefault{}, false, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateSyntaxError,
				Message: fmt.Sprintf("unclosed '(' in DEFAULT for column %q", colName),
			}
		}
		expr = after[:closePos+1]
		endIdx = closePos + 1
	default:
		end := 0
		for end < len(after) && !isSQLWordBoundary(after[end]) {
			end++
		}
		if end < len(after) && after[end] == '(' {
			if closePos, ok := extractBalancedParens(after, end); ok {
				end = closePos + 1
			}
		}
		expr = strings.TrimSpace(after[:end])
		endIdx = end
	}
	if trailing := strings.TrimSpace(after[endIdx:]); trailing != "" {
		lead := strings.ToUpper(leadingIdentWord(trailing))
		switch lead {
		case "NOT", "NULL", "UNIQUE", "CHECK", "REFERENCES", "PRIMARY", "CONSTRAINT", "GENERATED", "COLLATE", "DEFAULT", "DEFERRABLE", "INITIALLY", "AS":
			// Valid subsequent column constraint keyword.
		default:
			return sqlColumnDefault{}, false, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateFeatureNotSupported,
				Message: fmt.Sprintf("unsupported DEFAULT expression %q on column %q: only scalar literals are supported", strings.TrimSpace(after), colName),
			}
		}
	}
	if !isSupportedSQLScalarLiteral(expr) {
		return sqlColumnDefault{}, false, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("unsupported DEFAULT expression %q on column %q: only scalar literals are supported", expr, colName),
		}
	}
	sv, err := resolveSQLScalarExpr(expr, nil)
	if err != nil {
		return sqlColumnDefault{}, false, err
	}
	if !sv.isNull {
		var (
			v    string
			verr error
		)
		if colType == "numeric_scaled" && numSpec != nil {
			v, verr = validateNumericWithSpec(colName, *numSpec, sv.val)
		} else {
			v, verr = validateColumnValue(colName, colType, sv.val)
		}
		if verr != nil {
			return sqlColumnDefault{}, false, verr
		}
		sv.val = v
	}
	return sqlColumnDefault{Value: sv.val, IsNull: sv.isNull}, true, nil
}

func leadingIdentWord(s string) string {
	i := 0
	for i < len(s) && isSQLIdentPart(s[i]) {
		i++
	}
	return s[:i]
}

func extractLeadingColumnIdentAndRest(s string) (string, string) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", ""
	}
	if s[0] == '"' {
		i := 1
		for i < len(s) {
			if s[i] == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i += 2
					continue
				}
				return strings.ToLower(strings.ReplaceAll(s[1:i], `""`, `"`)), strings.TrimSpace(s[i+1:])
			}
			i++
		}
		return "", ""
	}
	i := 0
	for i < len(s) && s[i] != ' ' && s[i] != '\t' && s[i] != '\n' && s[i] != '\r' && s[i] != '(' && s[i] != ',' {
		i++
	}
	return strings.ToLower(unquoteDDLIdent(s[:i])), strings.TrimSpace(s[i:])
}

func parseNumericTypeSpec(mod string) (sqlNumericSpec, error) {
	parts := strings.Split(mod, ",")
	if len(parts) < 1 || len(parts) > 2 {
		return sqlNumericSpec{}, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateInvalidParameter,
			Message: fmt.Sprintf("invalid NUMERIC type modifier (%s)", mod),
		}
	}
	const maxNumericPrecision = 1000
	p, perr := strconv.Atoi(strings.TrimSpace(parts[0]))
	if perr != nil || p < 1 || p > maxNumericPrecision {
		return sqlNumericSpec{}, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateInvalidParameter,
			Message: fmt.Sprintf("NUMERIC precision %q must be between 1 and %d", strings.TrimSpace(parts[0]), maxNumericPrecision),
		}
	}
	s := 0
	if len(parts) == 2 {
		var serr error
		s, serr = strconv.Atoi(strings.TrimSpace(parts[1]))
		if serr != nil || s < 0 || s > p {
			return sqlNumericSpec{}, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateInvalidParameter,
				Message: fmt.Sprintf("NUMERIC scale %q must be between 0 and precision %d", strings.TrimSpace(parts[1]), p),
			}
		}
	}
	return sqlNumericSpec{Precision: p, Scale: s}, nil
}

func parseDeclaredColumnTypeFamily(rest string) string {
	t, _, _ := parseDeclaredColumnTypeFamilyAndSpec(rest)
	return t
}

func parseDeclaredColumnTypeFamilyAndSpec(rest string) (string, *sqlNumericSpec, error) {
	rest = strings.TrimSpace(rest)
	if rest == "" {
		return "text", nil, nil
	}
	// Scan declared type words and optional parenthesized type modifiers (e.g.
	// FLOAT(24), NUMERIC(10, 2), VARCHAR(64)), stopping before column constraint
	// keywords or unexpected delimiters. Every branch strictly advances i.
	var typeWords []string
	var (
		hasModifier  bool
		lastModifier string
	)
	i := 0
	for i < len(rest) {
		for i < len(rest) && (rest[i] == ' ' || rest[i] == '\t' || rest[i] == '\n' || rest[i] == '\r') {
			i++
		}
		if i >= len(rest) {
			break
		}
		if rest[i] == ',' {
			break
		}
		if rest[i] == '"' {
			start := i
			i++
			for i < len(rest) {
				if rest[i] == '"' {
					if i+1 < len(rest) && rest[i+1] == '"' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			typeWords = append(typeWords, strings.ToUpper(rest[start:i]))
			continue
		}
		if rest[i] == '(' {
			depth := 1
			i++
			modStart := i
			inQuote := false
			for i < len(rest) && depth > 0 {
				c := rest[i]
				if c == '"' {
					if inQuote && i+1 < len(rest) && rest[i+1] == '"' {
						i += 2
						continue
					}
					inQuote = !inQuote
					i++
					continue
				}
				if !inQuote {
					if c == '(' {
						depth++
					} else if c == ')' {
						depth--
					}
				}
				i++
			}
			modEnd := i
			if depth == 0 && modEnd > modStart {
				modEnd-- // exclude closing ')'
			}
			hasModifier = true
			lastModifier = strings.TrimSpace(rest[modStart:modEnd])
			continue
		}
		start := i
		for i < len(rest) && rest[i] != ' ' && rest[i] != '\t' && rest[i] != '\n' && rest[i] != '\r' && rest[i] != '(' && rest[i] != ',' && rest[i] != '"' {
			i++
		}
		if i == start {
			i++
			continue
		}
		word := strings.ToUpper(rest[start:i])
		switch word {
		case "PRIMARY", "NOT", "NULL", "UNIQUE", "CHECK", "REFERENCES", "DEFAULT", "CONSTRAINT", "GENERATED", "COLLATE", "AS":
			i = len(rest)
		default:
			typeWords = append(typeWords, word)
		}
	}
	if len(typeWords) == 0 {
		return "text", nil, nil
	}
	joined := strings.Join(typeWords, " ")
	if strings.Contains(joined, "[") || strings.HasSuffix(joined, " ARRAY") || joined == "ARRAY" {
		return joined, nil, nil
	}
	switch joined {
	case "INT", "INT2", "INT4", "INT8", "INTEGER", "SMALLINT", "BIGINT", "SERIAL", "BIGSERIAL", "SMALLSERIAL":
		return "int", nil, nil
	case "BOOL", "BOOLEAN":
		return "bool", nil, nil
	case "REAL", "FLOAT4":
		return "real", nil, nil
	case "FLOAT":
		if hasModifier {
			p, err := strconv.Atoi(lastModifier)
			if err != nil || p < 1 || p > 53 {
				return "float_invalid", nil, nil
			}
			if p <= 24 {
				return "real", nil, nil
			}
		}
		return "float", nil, nil
	case "FLOAT8", "DOUBLE", "DOUBLE PRECISION":
		return "float", nil, nil
	case "NUMERIC", "DECIMAL", "DEC":
		if hasModifier {
			spec, err := parseNumericTypeSpec(lastModifier)
			if err != nil {
				return "", nil, err
			}
			return "numeric_scaled", &spec, nil
		}
		return "numeric", nil, nil
	case "CHAR", "CHARACTER", "BPCHAR":
		return "char", nil, nil
	case "TEXT", "VARCHAR", "CHARACTER VARYING", "STRING", "NAME":
		return "text", nil, nil
	case "UUID":
		return "uuid", nil, nil
	default:
		return joined, nil, nil
	}
}

func extractTableUniqueCols(clause string) (string, []string, error) {
	tokens := sqlUpperWordTokens(clause)
	if !hasTokenSeq(tokens, "UNIQUE") {
		return "", nil, nil
	}
	var constraintName string
	if strings.EqualFold(leadingIdentWord(clause), "CONSTRAINT") {
		rest := strings.TrimSpace(clause[len("CONSTRAINT"):])
		constraintName, _ = extractLeadingColumnIdentAndRest(rest)
	}
	uqIdx := indexFoldASCII(clause, "UNIQUE")
	if uqIdx < 0 {
		return "", nil, nil
	}
	afterUQ := clause[uqIdx:]
	openPos := strings.IndexByte(afterUQ, '(')
	if openPos < 0 {
		return "", nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed table-level UNIQUE constraint"}
	}
	depth := 0
	closePos := -1
	inQuote := false
	for i := openPos; i < len(afterUQ); i++ {
		c := afterUQ[i]
		if c == '"' {
			if inQuote && i+1 < len(afterUQ) && afterUQ[i+1] == '"' {
				i++
				continue
			}
			inQuote = !inQuote
			continue
		}
		if inQuote {
			continue
		}
		if c == '(' {
			depth++
		} else if c == ')' {
			depth--
			if depth == 0 {
				closePos = i
				break
			}
		}
	}
	if closePos <= openPos {
		return "", nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "unclosed '(' in UNIQUE constraint"}
	}
	parts := splitTopLevelCommas(afterUQ[openPos+1 : closePos])
	cols := make([]string, 0, len(parts))
	for _, p := range parts {
		col, _ := extractLeadingColumnIdentAndRest(p)
		if col == "" {
			return "", nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "empty column in UNIQUE constraint"}
		}
		cols = append(cols, col)
	}
	if len(cols) == 0 {
		return "", nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "UNIQUE constraint requires >= 1 column"}
	}
	return constraintName, cols, nil
}

func extractTablePrimaryKeyCol(clause string) (string, error) {
	if !hasTokenSeq(sqlUpperWordTokens(clause), "PRIMARY", "KEY") {
		return "", nil
	}
	upper := strings.ToUpper(clause)
	pkIdx := strings.Index(upper, "PRIMARY")
	if pkIdx < 0 {
		return "", nil
	}
	afterPK := clause[pkIdx:]
	openPos := strings.IndexByte(afterPK, '(')
	if openPos < 0 {
		return "", &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed table-level PRIMARY KEY constraint"}
	}
	depth := 0
	closePos := -1
	inQuote := false
	for i := openPos; i < len(afterPK); i++ {
		c := afterPK[i]
		if c == '"' {
			if inQuote && i+1 < len(afterPK) && afterPK[i+1] == '"' {
				i++
				continue
			}
			inQuote = !inQuote
			continue
		}
		if inQuote {
			continue
		}
		if c == '(' {
			depth++
		} else if c == ')' {
			depth--
			if depth == 0 {
				closePos = i
				break
			}
		}
	}
	if closePos <= openPos {
		return "", &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "unclosed '(' in PRIMARY KEY constraint"}
	}
	parts := splitTopLevelCommas(afterPK[openPos+1 : closePos])
	var cols []string
	for _, p := range parts {
		col, _ := extractLeadingColumnIdentAndRest(p)
		if col == "" {
			return "", &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "empty column in PRIMARY KEY constraint"}
		}
		cols = append(cols, col)
	}
	if len(cols) == 0 {
		return "", &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "PRIMARY KEY constraint requires a column"}
	}
	if len(cols) > 1 {
		return "", &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: "composite PRIMARY KEY constraints are not supported in distributed SQL",
		}
	}
	return cols[0], nil
}

func parseInsert(q string, args []driver.NamedValue) (table string, cols []string, vals []sqlScalarValue, err error) {
	valIdx := indexFoldASCII(q, " VALUES")
	if valIdx < 0 {
		return "", nil, nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "INSERT missing VALUES"}
	}
	head := strings.TrimSpace(q[len("INSERT INTO"):valIdx])
	if lp := indexUnquotedByte(head, '('); lp >= 0 {
		rp := strings.LastIndexByte(head, ')')
		if rp <= lp {
			return "", nil, nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed INSERT column list"}
		}
		table = strings.ToLower(unquoteSQLIdentifier(head[:lp]))
		for _, c := range splitTopLevelCommas(head[lp+1 : rp]) {
			cols = append(cols, strings.ToLower(unquoteSQLIdentifier(c)))
		}
	} else {
		table = strings.ToLower(unquoteSQLIdentifier(head))
	}
	vpart := strings.TrimSpace(q[valIdx+len(" VALUES"):])
	lp, rp := strings.IndexByte(vpart, '('), strings.LastIndexByte(vpart, ')')
	if lp < 0 || rp <= lp {
		return "", nil, nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed INSERT VALUES"}
	}
	for _, v := range splitTopLevelCommas(vpart[lp+1 : rp]) {
		expr := strings.TrimSpace(v)
		if !isSupportedSQLScalarLiteralOrParam(expr) {
			return "", nil, nil, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateFeatureNotSupported,
				Message: fmt.Sprintf("unsupported INSERT VALUES expression %q: only scalar literals and parameters are supported", expr),
			}
		}
		rv, rerr := resolveSQLScalarExpr(expr, args)
		if rerr != nil {
			return "", nil, nil, rerr
		}
		vals = append(vals, rv)
	}
	return table, cols, vals, nil
}

func parseUpdate(q string, args []driver.NamedValue) (table string, sets map[string]sqlScalarValue, whereCol, whereVal string, whereIsNull bool, err error) {
	if len(q) <= len("UPDATE ") {
		return "", nil, "", "", false, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed UPDATE statement"}
	}
	setIdx := indexFoldASCII(q, " SET ")
	if setIdx < 0 || setIdx <= len("UPDATE ") {
		return "", nil, "", "", false, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "UPDATE missing table name or SET clause"}
	}
	table = strings.ToLower(unquoteSQLIdentifier(q[len("UPDATE "):setIdx]))
	if table == "" {
		return "", nil, "", "", false, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "UPDATE missing table name"}
	}
	rest := q[setIdx+len(" SET "):]
	whereIdx := indexFoldASCII(rest, " WHERE ")
	setPart := rest
	if whereIdx >= 0 {
		setPart = rest[:whereIdx]
		var wsv sqlScalarValue
		var werr error
		whereCol, wsv, werr = parseSimpleEqScalar(rest[whereIdx+len(" WHERE "):], args)
		if werr != nil {
			return "", nil, "", "", false, werr
		}
		whereVal, whereIsNull = wsv.val, wsv.isNull
	}
	sets = make(map[string]sqlScalarValue)
	for _, assign := range splitTopLevelCommas(setPart) {
		k, v, perr := parseSimpleEqScalar(assign, args)
		if perr != nil {
			return "", nil, "", "", false, perr
		}
		if k != "" {
			sets[strings.ToLower(k)] = v
		}
	}
	return table, sets, whereCol, whereVal, whereIsNull, nil
}

func parseDelete(q string, args []driver.NamedValue) (table, whereCol, whereVal string, whereIsNull bool, err error) {
	rest := strings.TrimSpace(q[len("DELETE FROM"):])
	if wIdx := indexFoldASCII(rest, " WHERE "); wIdx >= 0 {
		table = strings.ToLower(unquoteSQLIdentifier(rest[:wIdx]))
		var wsv sqlScalarValue
		whereCol, wsv, err = parseSimpleEqScalar(rest[wIdx+len(" WHERE "):], args)
		if err != nil {
			return "", "", "", false, err
		}
		whereVal, whereIsNull = wsv.val, wsv.isNull
	} else {
		table = strings.ToLower(unquoteSQLIdentifier(rest))
	}
	return table, whereCol, whereVal, whereIsNull, nil
}

type sqlOrderByTerm struct {
	col  string
	desc bool
}

type parsedSelect struct {
	cols        []string
	table       string
	whereCol    string
	whereVal    string
	whereIsNull bool
	orderBy     []sqlOrderByTerm
	forUpdate   bool
	hasAsOf     bool
	asOfTS      hlc.Timestamp
}

// hasPrefixFoldASCII reports whether s starts with upperPrefix (which must be
// uppercase ASCII), matching ASCII letters case-insensitively on raw bytes
// without shifting byte offsets for length-changing Unicode characters.
func hasPrefixFoldASCII(s, upperPrefix string) bool {
	if len(s) < len(upperPrefix) {
		return false
	}
	for i := 0; i < len(upperPrefix); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != upperPrefix[i] {
			return false
		}
	}
	return true
}

func indexFoldASCII(s, upperSub string) int {
	if len(upperSub) == 0 {
		return 0
	}
	for i := 0; i+len(upperSub) <= len(s); i++ {
		if hasPrefixFoldASCII(s[i:], upperSub) {
			return i
		}
	}
	return -1
}

// lastIndexSQLClauseOutsideQuotes returns the last byte index of clauseUpper
// (which must be uppercase ASCII, e.g. " ORDER BY ") in s occurring strictly
// outside single-quoted string literals, double-quoted identifiers, and
// parenthesized expressions, or -1 if absent.
func lastIndexSQLClauseOutsideQuotes(s, clauseUpper string) int {
	if len(clauseUpper) == 0 || len(s) < len(clauseUpper) {
		return -1
	}
	last := -1
	inSingle := false
	inDouble := false
	depth := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inSingle {
			if c == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		if inDouble {
			if c == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i++
					continue
				}
				inDouble = false
			}
			continue
		}
		switch c {
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		default:
			if depth == 0 && hasPrefixFoldASCII(s[i:], clauseUpper) {
				last = i
			}
		}
	}
	return last
}

func parseOrderByClause(expr string) ([]sqlOrderByTerm, error) {
	parts := splitTopLevelCommas(expr)
	if len(parts) == 0 {
		return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "empty ORDER BY clause"}
	}
	terms := make([]sqlOrderByTerm, 0, len(parts))
	for _, rawPart := range parts {
		part := strings.TrimSpace(rawPart)
		if part == "" {
			return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "empty term in ORDER BY clause"}
		}
		col, rest := extractLeadingColumnIdentAndRest(part)
		if col == "" {
			return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: fmt.Sprintf("invalid ORDER BY column %q", part)}
		}
		term := sqlOrderByTerm{col: col}
		if rest != "" {
			fields := strings.Fields(rest)
			if len(fields) != 1 {
				return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: fmt.Sprintf("unsupported ORDER BY modifier %q", rest)}
			}
			switch strings.ToUpper(fields[0]) {
			case "ASC":
				term.desc = false
			case "DESC":
				term.desc = true
			default:
				return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: fmt.Sprintf("unsupported ORDER BY direction %q", fields[0])}
			}
		}
		terms = append(terms, term)
	}
	return terms, nil
}

func parseSelectQuery(q string, args []driver.NamedValue) (parsedSelect, error) {
	var out parsedSelect
	work := strings.TrimSpace(q[len("SELECT "):])

	// Strip trailing FOR UPDATE strictly outside quoted literals/identifiers.
	if idx := lastIndexSQLClauseOutsideQuotes(work, " FOR UPDATE"); idx >= 0 && strings.TrimSpace(work[idx+len(" FOR UPDATE"):]) == "" {
		out.forUpdate = true
		work = strings.TrimSpace(work[:idx])
	}

	// Strip trailing ORDER BY <col> [ASC|DESC] [, ...] strictly outside quotes.
	if idx := lastIndexSQLClauseOutsideQuotes(work, " ORDER BY "); idx >= 0 {
		orderExpr := strings.TrimSpace(work[idx+len(" ORDER BY "):])
		terms, perr := parseOrderByClause(orderExpr)
		if perr != nil {
			return out, perr
		}
		out.orderBy = terms
		work = strings.TrimSpace(work[:idx])
	}

	// Extract AS OF SYSTEM TIME <expr>
	if idx := indexFoldASCII(work, " AS OF SYSTEM TIME "); idx >= 0 {
		after := strings.TrimSpace(work[idx+len(" AS OF SYSTEM TIME "):])
		// Stop before WHERE if AS OF SYSTEM TIME appeared right after FROM <table>
		asOfRaw := after
		tail := ""
		if wIdx := indexFoldASCII(after, " WHERE "); wIdx >= 0 {
			asOfRaw = strings.TrimSpace(after[:wIdx])
			tail = after[wIdx:]
		}
		resolvedAsOf, rerr := resolveSQLValueExpr(asOfRaw, args)
		if rerr != nil {
			return out, rerr
		}
		ts, err := parseAsOfTimestamp(resolvedAsOf)
		if err != nil {
			return out, err
		}
		out.hasAsOf = true
		out.asOfTS = ts
		work = strings.TrimSpace(work[:idx] + tail)
	}

	fromIdx := indexFoldASCII(work, " FROM ")
	if fromIdx < 0 {
		val, rerr := resolveSQLValueExpr(work, args)
		if rerr != nil {
			return out, rerr
		}
		out.cols = []string{val}
		return out, nil
	}
	for _, c := range splitTopLevelCommas(work[:fromIdx]) {
		out.cols = append(out.cols, strings.ToLower(unquoteSQLIdentifier(c)))
	}
	rest := strings.TrimSpace(work[fromIdx+len(" FROM "):])
	if wIdx := indexFoldASCII(rest, " WHERE "); wIdx >= 0 {
		out.table = strings.ToLower(unquoteSQLIdentifier(rest[:wIdx]))
		var wsv sqlScalarValue
		var werr error
		out.whereCol, wsv, werr = parseSimpleEqScalar(rest[wIdx+len(" WHERE "):], args)
		if werr != nil {
			return out, werr
		}
		out.whereVal, out.whereIsNull = wsv.val, wsv.isNull
	} else {
		out.table = strings.ToLower(unquoteSQLIdentifier(rest))
	}
	return out, nil
}

func parseAsOfTimestamp(raw string) (hlc.Timestamp, error) {
	s := unquoteSQLScalar(raw)
	if ns, err := strconv.ParseInt(s, 10, 64); err == nil && ns > 0 {
		return hlc.Timestamp{WallTime: ns}, nil
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return hlc.Timestamp{WallTime: t.UnixNano()}, nil
	}
	return hlc.Timestamp{}, &tdbsql.SQLStateError{
		Code:    pgwire.SQLStateInvalidParameter,
		Message: fmt.Sprintf("invalid AS OF SYSTEM TIME timestamp %q", raw),
	}
}

func isSQLWordBoundary(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '(' || c == ')'
}

func hasUnquotedKeywordASCII(s, upperKW string) bool {
	inSingle := false
	inDouble := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inSingle {
			if c == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		if inDouble {
			if c == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i++
					continue
				}
				inDouble = false
			}
			continue
		}
		switch c {
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		default:
			if hasPrefixFoldASCII(s[i:], upperKW) {
				beforeOK := i == 0 || isSQLWordBoundary(s[i-1])
				afterIdx := i + len(upperKW)
				afterOK := afterIdx == len(s) || isSQLWordBoundary(s[afterIdx])
				if beforeOK && afterOK {
					return true
				}
			}
		}
	}
	return false
}

func isSimpleSQLColumnIdent(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	if s[0] == '"' {
		for i := 1; i < len(s); i++ {
			if s[i] == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i++
					continue
				}
				return i == len(s)-1
			}
		}
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' ||
			c == '!' || c == '<' || c == '>' || c == '=' ||
			c == '+' || c == '-' || c == '*' || c == '/' ||
			c == '(' || c == ')' || c == '\'' || c == '"' {
			return false
		}
	}
	return true
}

func isSupportedSQLScalarLiteral(s string) bool {
	if s == "" {
		return false
	}
	if s[0] == '\'' {
		for i := 1; i < len(s); i++ {
			if s[i] == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
					continue
				}
				return i == len(s)-1
			}
		}
		return false
	}
	switch strings.ToLower(s) {
	case "null", "true", "false":
		return true
	}
	// Numeric literal: [+-]?(digits(\.digits?)?|\.digits)([eE][+-]?digits)?
	i := 0
	if s[i] == '+' || s[i] == '-' {
		i++
	}
	hasDigits := false
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		hasDigits = true
		i++
	}
	if i < len(s) && s[i] == '.' {
		i++
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			hasDigits = true
			i++
		}
	}
	if !hasDigits {
		return false
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		hasExp := false
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			hasExp = true
			i++
		}
		if !hasExp {
			return false
		}
	}
	return i == len(s)
}

func isSupportedSQLScalarLiteralOrParam(s string) bool {
	if s == "?" {
		return true
	}
	if len(s) >= 2 && s[0] == '$' {
		allDigits := true
		for i := 1; i < len(s); i++ {
			if s[i] < '0' || s[i] > '9' {
				allDigits = false
				break
			}
		}
		if allDigits {
			return true
		}
	}
	return isSupportedSQLScalarLiteral(s)
}

func parseSimpleEqScalar(expr string, args []driver.NamedValue) (string, sqlScalarValue, error) {
	eq := indexUnquotedByte(expr, '=')
	if eq < 0 {
		return "", sqlScalarValue{}, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("unsupported predicate %q: only simple column = value is supported", strings.TrimSpace(expr)),
		}
	}
	lhs := strings.TrimSpace(expr[:eq])
	rhs := strings.TrimSpace(expr[eq+1:])
	if rhs == "" || (eq+1 < len(expr) && expr[eq+1] == '=') || indexUnquotedByte(rhs, '=') >= 0 || !isSimpleSQLColumnIdent(lhs) {
		return "", sqlScalarValue{}, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("unsupported predicate %q: only simple column = value is supported", strings.TrimSpace(expr)),
		}
	}
	if hasUnquotedKeywordASCII(rhs, "AND") || hasUnquotedKeywordASCII(rhs, "OR") {
		return "", sqlScalarValue{}, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("unsupported compound predicate %q: only simple column = value is supported", strings.TrimSpace(expr)),
		}
	}
	if !isSupportedSQLScalarLiteralOrParam(rhs) {
		return "", sqlScalarValue{}, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("unsupported predicate value %q: only literals and parameters are supported", rhs),
		}
	}
	val, err := resolveSQLScalarExpr(rhs, args)
	if err != nil {
		return "", sqlScalarValue{}, err
	}
	return unquoteSQLIdentifier(lhs), val, nil
}
