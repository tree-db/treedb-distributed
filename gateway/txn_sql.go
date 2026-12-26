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

type sqlTableDef struct {
	Name          string                 `json:"name"`
	Columns       []string               `json:"columns"`
	PKCol         string                 `json:"pk_col"`
	Constraints   TableSchemaConstraints `json:"constraints"`
	UniqueIndexes []sqlUniqueIndexDef    `json:"unique_indexes,omitempty"`
}

func (d *sqlTableDef) clone() *sqlTableDef {
	if d == nil {
		return nil
	}
	cp := &sqlTableDef{
		Name:    d.Name,
		Columns: append([]string(nil), d.Columns...),
		PKCol:   d.PKCol,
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
	name := strings.ToLower(unquoteDDLIdent(target))
	if name == "" && d != nil {
		name = strings.ToLower(unquoteDDLIdent(d.Name))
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
		schemaTracker: newSchemaConstraintTracker(),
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
	norm := strings.ToLower(unquoteDDLIdent(name))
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
	conn     *distributedSQLConn
	tx       *txn.CoordinatorTx
	readOnly bool
}

func (t *DistributedSQLTx) Isolation() txn.IsolationLevel { return t.tx.Isolation() }
func (t *DistributedSQLTx) ReadTS() hlc.Timestamp         { return t.tx.ReadTS() }
func (t *DistributedSQLTx) CommitTS() hlc.Timestamp       { return t.tx.CommitTS() }

func (t *DistributedSQLTx) Commit() error {
	if t == nil || t.tx == nil {
		return nil
	}
	c := t.conn
	tx := t.tx
	if c != nil {
		c.activeTx = nil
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

func (c *distributedSQLConn) resolveDurableSchema(ctx context.Context, target string) (*TableSchemaConstraints, bool, error) {
	def, found, err := c.connector.loadTableDefDurable(ctx, target)
	if err != nil {
		return nil, false, err
	}
	if !found {
		return nil, false, nil
	}
	return def.schemaConstraintsSnapshot(target), true, nil
}

func (c *distributedSQLConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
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
		return c.execInTx(ctx, func(tx *txn.CoordinatorTx) (int64, error) {
			return c.execCreateTable(ctx, tx, q, query)
		})

	case len(leadTokens) >= 3 && strings.EqualFold(leadTokens[0], "CREATE") && strings.EqualFold(leadTokens[1], "UNIQUE") && strings.EqualFold(leadTokens[2], "INDEX"):
		if inReadOnlyTx {
			return nil, tdbsql.ErrReadOnlyTransaction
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
	}

	var matched []map[string]*string
	if sel.whereCol != "" && strings.EqualFold(sel.whereCol, def.PKCol) {
		key := sqlRowKey(def.Name, sel.whereVal)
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
				ptr, present := row[strings.ToLower(sel.whereCol)]
				if !present || ptr == nil || *ptr != sel.whereVal {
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
		uKey, hasNull := sqlUniqueIndexKey(def.Name, parsed.IndexName, parsed.Columns, row)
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
	row := make(map[string]*string, len(cols))
	for i, col := range cols {
		if vals[i].isNull {
			row[strings.ToLower(col)] = nil
		} else {
			v := vals[i].val
			row[strings.ToLower(col)] = &v
		}
	}
	pkPtr, ok := row[strings.ToLower(def.PKCol)]
	if !ok || pkPtr == nil || *pkPtr == "" {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateNotNullViolation, Message: "missing primary key value"}
	}
	pk := *pkPtr
	key := sqlRowKey(def.Name, pk)
	if _, exists, gerr := tx.Get(ctx, key); gerr != nil {
		return 0, gerr
	} else if exists {
		return 0, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateUniqueViolation,
			Message: fmt.Sprintf("duplicate key value violates unique constraint %q (%s=%s)", def.Name, def.PKCol, pk),
		}
	}
	var uniqueKeys [][]byte
	for _, idx := range def.UniqueIndexes {
		uKey, hasNull := sqlUniqueIndexKey(def.Name, idx.Name, idx.Columns, row)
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
		if err := tx.Put(uKey, []byte(pk)); err != nil {
			return 0, err
		}
	}
	return 1, nil
}

func (c *distributedSQLConn) execUpdate(ctx context.Context, tx *txn.CoordinatorTx, q string, args []driver.NamedValue) (int64, error) {
	table, sets, whereCol, whereVal, err := parseUpdate(q, args)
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
	if whereCol == "" || !strings.EqualFold(whereCol, def.PKCol) {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateFeatureNotSupported, Message: "UPDATE requires WHERE <pk> = <val>"}
	}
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
	newRow := make(map[string]*string, len(oldRow)+len(sets))
	for k, v := range oldRow {
		newRow[k] = v
	}
	for k, v := range sets {
		if v.isNull {
			newRow[strings.ToLower(k)] = nil
		} else {
			val := v.val
			newRow[strings.ToLower(k)] = &val
		}
	}
	pkLower := strings.ToLower(def.PKCol)
	newPK := whereVal
	if pkSet, updatesPK := sets[pkLower]; updatesPK {
		if pkSet.isNull || pkSet.val == "" {
			return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateNotNullViolation, Message: "primary key cannot be empty"}
		}
		newPK = pkSet.val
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
		oldUKey, oldNull := sqlUniqueIndexKey(def.Name, idx.Name, idx.Columns, oldRow)
		newUKey, newNull := sqlUniqueIndexKey(def.Name, idx.Name, idx.Columns, newRow)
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
	table, whereCol, whereVal, err := parseDelete(q, args)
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
	if whereCol == "" || !strings.EqualFold(whereCol, def.PKCol) {
		return 0, &tdbsql.SQLStateError{Code: pgwire.SQLStateFeatureNotSupported, Message: "DELETE requires WHERE <pk> = <val>"}
	}
	key := sqlRowKey(def.Name, whereVal)
	raw, exists, gerr := tx.Get(ctx, key)
	if gerr != nil {
		return 0, gerr
	}
	if !exists {
		return 0, nil
	}
	var oldRow map[string]*string
	if len(def.UniqueIndexes) > 0 {
		if uerr := json.Unmarshal(raw, &oldRow); uerr != nil {
			return 0, uerr
		}
	}
	if err := tx.Delete(key); err != nil {
		return 0, err
	}
	for _, idx := range def.UniqueIndexes {
		if uKey, hasNull := sqlUniqueIndexKey(def.Name, idx.Name, idx.Columns, oldRow); !hasNull {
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
	return url.PathEscape(strings.ToLower(strings.TrimSpace(ident)))
}

func sqlSchemaKey(table string) []byte {
	return []byte("sys/sql/schema/" + encodeSQLKeyIdent(table))
}

func sqlUniqueIndexKey(table, indexName string, cols []string, row map[string]*string) ([]byte, bool) {
	var b strings.Builder
	b.WriteString("sql_uidx/")
	b.WriteString(encodeSQLKeyIdent(table))
	b.WriteByte('/')
	b.WriteString(encodeSQLKeyIdent(indexName))
	b.WriteByte('/')
	for _, col := range cols {
		ptr, ok := row[strings.ToLower(col)]
		if !ok || ptr == nil {
			return nil, true
		}
		val := *ptr
		b.WriteString(strconv.Itoa(len(val)))
		b.WriteByte(':')
		b.WriteString(val)
		b.WriteByte(';')
	}
	return []byte(b.String()), false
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

func unquoteSQLScalar(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		return strings.ReplaceAll(s[1:len(s)-1], "''", "'")
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return s[1 : len(s)-1]
	}
	return s
}

func parseCreateTable(q string) (*sqlTableDef, bool, error) {
	sanitized := stripSQLCommentsAndLiterals(q)
	openIdx, closeIdx, name := findCreateTableBody(sanitized)
	if openIdx < 0 || closeIdx <= openIdx || name == "" {
		return nil, false, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed CREATE TABLE"}
	}
	ifNotExists := hasTokenSeq(sqlUpperWordTokens(sanitized[:openIdx]), "IF", "NOT", "EXISTS")
	body := sanitized[openIdx+1 : closeIdx]
	var cols []string
	var pk string
	for _, part := range splitTopLevelCommas(body) {
		clean := strings.TrimSpace(part)
		if clean == "" {
			continue
		}
		if clean[0] != '"' {
			lead := strings.ToUpper(leadingIdentWord(clean))
			switch lead {
			case "CONSTRAINT", "PRIMARY", "FOREIGN", "UNIQUE", "CHECK":
				if pk == "" {
					if tablePK := extractTablePrimaryKeyCol(clean); tablePK != "" {
						pk = tablePK
					}
				}
				continue
			}
		}
		colName := extractLeadingColumnIdent(clean)
		if colName == "" {
			continue
		}
		cols = append(cols, colName)
		if pk == "" && hasTokenSeq(sqlUpperWordTokens(clean), "PRIMARY", "KEY") {
			pk = colName
		}
	}
	if len(cols) == 0 {
		return nil, false, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "CREATE TABLE requires >= 1 column"}
	}
	if pk == "" {
		pk = cols[0]
	}
	return &sqlTableDef{Name: name, Columns: cols, PKCol: pk}, ifNotExists, nil
}

func leadingIdentWord(s string) string {
	i := 0
	for i < len(s) && isSQLIdentPart(s[i]) {
		i++
	}
	return s[:i]
}

func extractLeadingColumnIdent(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if s[0] == '"' {
		i := 1
		for i < len(s) {
			if s[i] == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i += 2
					continue
				}
				return strings.ToLower(strings.ReplaceAll(s[1:i], `""`, `"`))
			}
			i++
		}
		return ""
	}
	i := 0
	for i < len(s) && s[i] != ' ' && s[i] != '\t' && s[i] != '\n' && s[i] != '\r' && s[i] != '(' && s[i] != ',' {
		i++
	}
	return strings.ToLower(unquoteDDLIdent(s[:i]))
}

func extractTablePrimaryKeyCol(clause string) string {
	rawTokens, err := tokenizeLocalityDDL(clause)
	if err != nil {
		return ""
	}
	tokens := splitParenTokens(rawTokens)
	for i := 0; i+3 < len(tokens); i++ {
		if strings.EqualFold(tokens[i], "PRIMARY") &&
			strings.EqualFold(tokens[i+1], "KEY") &&
			tokens[i+2] == "(" {
			colTok := strings.TrimSuffix(tokens[i+3], ",")
			return strings.ToLower(unquoteDDLIdent(colTok))
		}
	}
	return ""
}

func parseInsert(q string, args []driver.NamedValue) (table string, cols []string, vals []sqlScalarValue, err error) {
	upper := strings.ToUpper(q)
	valIdx := strings.Index(upper, " VALUES")
	if valIdx < 0 {
		return "", nil, nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "INSERT missing VALUES"}
	}
	head := strings.TrimSpace(q[len("INSERT INTO"):valIdx])
	if lp := strings.IndexByte(head, '('); lp >= 0 {
		rp := strings.LastIndexByte(head, ')')
		if rp <= lp {
			return "", nil, nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed INSERT column list"}
		}
		table = strings.ToLower(unquoteSQLScalar(head[:lp]))
		for _, c := range strings.Split(head[lp+1:rp], ",") {
			cols = append(cols, strings.ToLower(unquoteSQLScalar(c)))
		}
	} else {
		table = strings.ToLower(unquoteSQLScalar(head))
	}
	vpart := strings.TrimSpace(q[valIdx+len(" VALUES"):])
	lp, rp := strings.IndexByte(vpart, '('), strings.LastIndexByte(vpart, ')')
	if lp < 0 || rp <= lp {
		return "", nil, nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed INSERT VALUES"}
	}
	for _, v := range splitSQLComma(vpart[lp+1 : rp]) {
		rv, rerr := resolveSQLScalarExpr(v, args)
		if rerr != nil {
			return "", nil, nil, rerr
		}
		vals = append(vals, rv)
	}
	return table, cols, vals, nil
}

func parseUpdate(q string, args []driver.NamedValue) (table string, sets map[string]sqlScalarValue, whereCol, whereVal string, err error) {
	if len(q) <= len("UPDATE ") {
		return "", nil, "", "", &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "malformed UPDATE statement"}
	}
	upper := strings.ToUpper(q)
	setIdx := strings.Index(upper, " SET ")
	if setIdx < 0 || setIdx <= len("UPDATE ") {
		return "", nil, "", "", &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "UPDATE missing table name or SET clause"}
	}
	table = strings.ToLower(unquoteSQLScalar(q[len("UPDATE "):setIdx]))
	if table == "" {
		return "", nil, "", "", &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: "UPDATE missing table name"}
	}
	rest := q[setIdx+len(" SET "):]
	restUpper := strings.ToUpper(rest)
	whereIdx := strings.Index(restUpper, " WHERE ")
	setPart := rest
	if whereIdx >= 0 {
		setPart = rest[:whereIdx]
		var werr error
		whereCol, whereVal, werr = parseSimpleEq(rest[whereIdx+len(" WHERE "):], args)
		if werr != nil {
			return "", nil, "", "", werr
		}
	}
	sets = make(map[string]sqlScalarValue)
	for _, assign := range splitSQLComma(setPart) {
		k, v, perr := parseSimpleEqScalar(assign, args)
		if perr != nil {
			return "", nil, "", "", perr
		}
		if k != "" {
			sets[strings.ToLower(k)] = v
		}
	}
	return table, sets, whereCol, whereVal, nil
}

func parseDelete(q string, args []driver.NamedValue) (table, whereCol, whereVal string, err error) {
	rest := strings.TrimSpace(q[len("DELETE FROM"):])
	upper := strings.ToUpper(rest)
	if wIdx := strings.Index(upper, " WHERE "); wIdx >= 0 {
		table = strings.ToLower(unquoteSQLScalar(rest[:wIdx]))
		whereCol, whereVal, err = parseSimpleEq(rest[wIdx+len(" WHERE "):], args)
		if err != nil {
			return "", "", "", err
		}
	} else {
		table = strings.ToLower(unquoteSQLScalar(rest))
	}
	return table, whereCol, whereVal, nil
}

type parsedSelect struct {
	cols      []string
	table     string
	whereCol  string
	whereVal  string
	forUpdate bool
	hasAsOf   bool
	asOfTS    hlc.Timestamp
}

func parseSelectQuery(q string, args []driver.NamedValue) (parsedSelect, error) {
	var out parsedSelect
	work := strings.TrimSpace(q[len("SELECT "):])

	// Strip trailing FOR UPDATE
	if idx := strings.LastIndex(strings.ToUpper(work), " FOR UPDATE"); idx >= 0 && strings.TrimSpace(work[idx+len(" FOR UPDATE"):]) == "" {
		out.forUpdate = true
		work = strings.TrimSpace(work[:idx])
	}

	// Extract AS OF SYSTEM TIME <expr>
	if idx := strings.Index(strings.ToUpper(work), " AS OF SYSTEM TIME "); idx >= 0 {
		after := strings.TrimSpace(work[idx+len(" AS OF SYSTEM TIME "):])
		// Stop before WHERE if AS OF SYSTEM TIME appeared right after FROM <table>
		asOfRaw := after
		tail := ""
		if wIdx := strings.Index(strings.ToUpper(after), " WHERE "); wIdx >= 0 {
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

	upper := strings.ToUpper(work)
	fromIdx := strings.Index(upper, " FROM ")
	if fromIdx < 0 {
		val, rerr := resolveSQLValueExpr(work, args)
		if rerr != nil {
			return out, rerr
		}
		out.cols = []string{val}
		return out, nil
	}
	for _, c := range strings.Split(work[:fromIdx], ",") {
		out.cols = append(out.cols, strings.ToLower(unquoteSQLScalar(c)))
	}
	rest := strings.TrimSpace(work[fromIdx+len(" FROM "):])
	if wIdx := strings.Index(strings.ToUpper(rest), " WHERE "); wIdx >= 0 {
		out.table = strings.ToLower(unquoteSQLScalar(rest[:wIdx]))
		var werr error
		out.whereCol, out.whereVal, werr = parseSimpleEq(rest[wIdx+len(" WHERE "):], args)
		if werr != nil {
			return out, werr
		}
	} else {
		out.table = strings.ToLower(unquoteSQLScalar(rest))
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

func parseSimpleEqScalar(expr string, args []driver.NamedValue) (string, sqlScalarValue, error) {
	eq := strings.IndexByte(expr, '=')
	if eq < 0 {
		return "", sqlScalarValue{}, nil
	}
	val, err := resolveSQLScalarExpr(expr[eq+1:], args)
	if err != nil {
		return "", sqlScalarValue{}, err
	}
	return strings.TrimSpace(unquoteSQLScalar(expr[:eq])), val, nil
}

func parseSimpleEq(expr string, args []driver.NamedValue) (string, string, error) {
	k, sv, err := parseSimpleEqScalar(expr, args)
	if err != nil {
		return "", "", err
	}
	return k, sv.val, nil
}

func splitSQLComma(s string) []string {
	var parts []string
	inQuote := false
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			inQuote = !inQuote
		} else if s[i] == ',' && !inQuote {
			parts = append(parts, strings.TrimSpace(s[start:i]))
			start = i + 1
		}
	}
	if start <= len(s) {
		parts = append(parts, strings.TrimSpace(s[start:]))
	}
	return parts
}
