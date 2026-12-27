package gateway

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"treedb.dev/collections"
	"treedb.dev/protocol/pgwire"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/asyncmm"
	"github.com/tree-db/treedb-distributed/controlplane"
)

const (
	asyncPolicyTargetPrefix    = "asyncmm:"
	asyncReadConsistencyPrefix = "async_active_active:"
)

var (
	// ErrConflictPolicyGuardrail is returned fail-closed when a table/collection
	// declares FOREIGN KEY, secondary UNIQUE, or strict CHECK constraints without FORCE.
	ErrConflictPolicyGuardrail = errors.New("gateway: async active-active conflict policy guardrail violation")
	// ErrInvalidConflictPolicy indicates a malformed or unsupported conflict policy.
	ErrInvalidConflictPolicy = errors.New("gateway: invalid async active-active conflict policy")
)

// TableSchemaConstraints describes strict relational invariants checked fail-closed.
type TableSchemaConstraints struct {
	TableName              string
	ForeignKeys            []string
	UniqueSecondaryIndexes []string
	StrictCheckConstraints []string
}

// AsyncConflictPolicy is the persisted opt-in conflict resolution configuration.
type AsyncConflictPolicy struct {
	Target    string
	Policy    asyncmm.ConflictPolicy
	Regions   []string
	Forced    bool
	Version   uint64
	UpdatedAt time.Time
}

// CollectionConflictPolicyOptions configures MongoDB/NativeWire opt-in conflict policies.
type CollectionConflictPolicyOptions struct {
	Database, Collection, Policy string
	Regions                      []string
	Force                        bool
	Schema                       *TableSchemaConstraints
}

// IsAsyncConflictPolicyDDL reports whether ddl is a declarative SQL async
// active-active conflict policy statement:
//
//	ALTER TABLE <ident> SET LOCALITY ASYNC ...
//
// Connectors MUST test IsAsyncConflictPolicyDDL before IsLocalityDDL because
// both share the "ALTER TABLE <ident> SET LOCALITY" prefix.
func IsAsyncConflictPolicyDDL(ddl string) bool {
	s := stripLeadingLocalityCommentsAndSpace(ddl)
	if len(s) < 6 || !strings.EqualFold(s[:5], "ALTER") || isSQLIdentPart(s[5]) {
		return false
	}
	tokens := scanLeadingDDLTokens(s, 6)
	return len(tokens) >= 6 &&
		strings.EqualFold(tokens[0], "ALTER") &&
		strings.EqualFold(tokens[1], "TABLE") &&
		strings.EqualFold(tokens[3], "SET") &&
		strings.EqualFold(tokens[4], "LOCALITY") &&
		strings.EqualFold(tokens[5], "ASYNC")
}

// ParseAsyncConflictPolicyDDL parses:
// ALTER TABLE <table> SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW | LWW_FIELD | CRDT) [FORCE]
func ParseAsyncConflictPolicyDDL(ddl string) (*AsyncConflictPolicy, error) {
	cleaned := stripLeadingLocalityCommentsAndSpace(ddl)
	trimmed := strings.TrimSpace(strings.TrimSuffix(cleaned, ";"))
	if trimmed == "" {
		return nil, sqlSyntaxErr("empty async conflict policy DDL statement")
	}
	rawTokens, err := tokenizeLocalityDDL(trimmed)
	if err != nil {
		return nil, err
	}
	tokens := splitParenTokens(rawTokens)
	if len(tokens) < 10 ||
		!strings.EqualFold(tokens[0], "ALTER") || !strings.EqualFold(tokens[1], "TABLE") ||
		!strings.EqualFold(tokens[3], "SET") || !strings.EqualFold(tokens[4], "LOCALITY") ||
		!strings.EqualFold(tokens[5], "ASYNC") ||
		(!strings.EqualFold(tokens[6], "ACTIVE_ACTIVE") && !strings.EqualFold(tokens[6], "ACTIVE-ACTIVE")) ||
		!strings.EqualFold(tokens[7], "CONFLICT") || !strings.EqualFold(tokens[8], "POLICY") {
		return nil, sqlSyntaxErr("expected ALTER TABLE <table> SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW | LWW_FIELD | CRDT) [FORCE]")
	}
	tableName := strings.ToLower(unquoteDDLIdent(tokens[2]))
	if tableName == "" {
		return nil, sqlSyntaxErr("ALTER TABLE requires a non-empty table name")
	}
	idx, hasOpen := 9, false
	if idx < len(tokens) && tokens[idx] == "(" {
		hasOpen, idx = true, idx+1
	}
	if idx >= len(tokens) {
		return nil, sqlSyntaxErr("CONFLICT POLICY requires LWW_ROW, LWW_FIELD, or CRDT")
	}
	policy, err := asyncmm.ParseConflictPolicy(unquoteDDLIdent(tokens[idx]))
	if err != nil {
		return nil, wrapSQLState(pgwire.SQLStateInvalidParameter, fmt.Sprintf("%v: %v", ErrInvalidConflictPolicy, err), ErrInvalidConflictPolicy)
	}
	idx++
	if hasOpen {
		if idx >= len(tokens) || tokens[idx] != ")" {
			return nil, sqlSyntaxErr("unclosed '(' in CONFLICT POLICY clause")
		}
		idx++
	}
	forced := false
	for idx < len(tokens) {
		switch strings.ToUpper(tokens[idx]) {
		case "FORCE":
			if forced {
				return nil, sqlSyntaxErr("duplicate FORCE clause")
			}
			forced, idx = true, idx+1
		case "WITH":
			if idx+1 < len(tokens) && strings.EqualFold(tokens[idx+1], "FORCE") && !forced {
				forced, idx = true, idx+2
				continue
			}
			return nil, sqlSyntaxErr(fmt.Sprintf("unexpected trailing clause %q", strings.Join(tokens[idx:], " ")))
		default:
			return nil, sqlSyntaxErr(fmt.Sprintf("unexpected trailing clause %q", strings.Join(tokens[idx:], " ")))
		}
	}
	return &AsyncConflictPolicy{Target: tableName, Policy: policy, Forced: forced}, nil
}

// ValidateAsyncConflictPolicyGuardrails fails closed on FOREIGN KEY, secondary UNIQUE, or CHECK unless forced.
func ValidateAsyncConflictPolicyGuardrails(schema *TableSchemaConstraints, forced bool) error {
	if schema == nil || forced {
		return nil
	}
	var reasons []string
	if len(schema.ForeignKeys) > 0 {
		reasons = append(reasons, fmt.Sprintf("FOREIGN KEY constraint(s) [%s]", strings.Join(schema.ForeignKeys, ", ")))
	}
	if len(schema.UniqueSecondaryIndexes) > 0 {
		reasons = append(reasons, fmt.Sprintf("secondary UNIQUE index(es) [%s]", strings.Join(schema.UniqueSecondaryIndexes, ", ")))
	}
	if len(schema.StrictCheckConstraints) > 0 {
		reasons = append(reasons, fmt.Sprintf("strict CHECK constraint(s) [%s]", strings.Join(schema.StrictCheckConstraints, ", ")))
	}
	if len(reasons) == 0 {
		return nil
	}
	tbl := schema.TableName
	if tbl == "" {
		tbl = "<target>"
	}
	return fmt.Errorf("%w: table %q declares %s; async active-active multi-master only guarantees eventual convergence on primary-key CRDT/LWW state (pass FORCE to explicitly override)",
		ErrConflictPolicyGuardrail, tbl, strings.Join(reasons, "; "))
}

// ExtractTableConstraintsFromCreateSQL lexes CREATE TABLE DDL (stripping SQL
// comments and string literals before matching keyword sequences) to extract
// FOREIGN KEY / REFERENCES, secondary UNIQUE, and CHECK constraints fail-closed.
func ExtractTableConstraintsFromCreateSQL(createDDL string) TableSchemaConstraints {
	var out TableSchemaConstraints
	sanitized := stripSQLCommentsAndLiterals(createDDL)
	openIdx, closeIdx, tableName := findCreateTableBody(sanitized)
	if openIdx < 0 || closeIdx <= openIdx {
		return out
	}
	out.TableName = tableName
	for _, clause := range splitTopLevelCommas(sanitized[openIdx+1 : closeIdx]) {
		clean := strings.TrimSpace(clause)
		if clean == "" {
			continue
		}
		toks := sqlUpperWordTokens(clean)
		if hasTokenSeq(toks, "FOREIGN", "KEY") || hasTokenSeq(toks, "REFERENCES") {
			out.ForeignKeys = append(out.ForeignKeys, clean)
		}
		if hasTokenSeq(toks, "UNIQUE") && !hasTokenSeq(toks, "PRIMARY", "KEY") {
			out.UniqueSecondaryIndexes = append(out.UniqueSecondaryIndexes, clean)
		}
		if hasTokenSeq(toks, "CHECK") {
			out.StrictCheckConstraints = append(out.StrictCheckConstraints, clean)
		}
	}
	return out
}

// ExtractUniqueIndexFromCreateIndexSQL parses standalone unique secondary index
// DDL of the form:
//
//	CREATE UNIQUE INDEX [CONCURRENTLY] [IF NOT EXISTS] <idx> ON [ONLY] [schema.]<table> [USING <method>] (<col1>, ...)
//
// returning the normalized lowercase table name, normalized lowercase index
// name, and ok=true when matched.
func ExtractUniqueIndexFromCreateIndexSQL(query string) (tableName, indexName string, ok bool) {
	parsed, err := parseCreateUniqueIndexSQL(query)
	if err != nil {
		return "", "", false
	}
	return parsed.TableName, parsed.IndexName, true
}

type parsedCreateUniqueIndex struct {
	TableName   string
	IndexName   string
	IfNotExists bool
	Columns     []string
}

func parseCreateUniqueIndexSQL(query string) (parsedCreateUniqueIndex, error) {
	var out parsedCreateUniqueIndex
	s := stripLeadingLocalityCommentsAndSpace(query)
	if len(s) < 7 || !strings.EqualFold(s[:6], "CREATE") || isSQLIdentPart(s[6]) {
		return out, sqlSyntaxErr("expected CREATE UNIQUE INDEX statement")
	}
	sanitized := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(stripSQLCommentsAndLiterals(s)), ";"))
	rawTokens, err := tokenizeLocalityDDL(sanitized)
	if err != nil {
		return out, err
	}
	tokens := splitParenTokens(rawTokens)
	if len(tokens) < 6 ||
		!strings.EqualFold(tokens[0], "CREATE") ||
		!strings.EqualFold(tokens[1], "UNIQUE") ||
		!strings.EqualFold(tokens[2], "INDEX") {
		return out, sqlSyntaxErr("expected CREATE UNIQUE INDEX statement")
	}
	idx := 3
	if idx < len(tokens) && strings.EqualFold(tokens[idx], "CONCURRENTLY") {
		idx++
	}
	if idx+2 < len(tokens) &&
		strings.EqualFold(tokens[idx], "IF") &&
		strings.EqualFold(tokens[idx+1], "NOT") &&
		strings.EqualFold(tokens[idx+2], "EXISTS") {
		out.IfNotExists = true
		idx += 3
	}
	if idx >= len(tokens) {
		return out, sqlSyntaxErr("malformed CREATE UNIQUE INDEX: missing index name or ON clause")
	}
	unnamed := strings.EqualFold(tokens[idx], "ON")
	if !unnamed {
		out.IndexName = strings.ToLower(unquoteDDLIdent(tokens[idx]))
		if out.IndexName == "" {
			return out, sqlSyntaxErr("CREATE UNIQUE INDEX requires a non-empty index name")
		}
		idx++
	}
	if idx >= len(tokens) || !strings.EqualFold(tokens[idx], "ON") {
		return out, sqlSyntaxErr("CREATE UNIQUE INDEX missing ON clause")
	}
	idx++
	if idx < len(tokens) && strings.EqualFold(tokens[idx], "ONLY") {
		idx++
	}
	if idx >= len(tokens) {
		return out, sqlSyntaxErr("CREATE UNIQUE INDEX missing table name")
	}
	out.TableName = strings.ToLower(unquoteDDLIdent(tokens[idx]))
	if out.TableName == "" {
		return out, sqlSyntaxErr("CREATE UNIQUE INDEX requires a non-empty table name")
	}
	idx++
	if idx+1 < len(tokens) && strings.EqualFold(tokens[idx], "USING") {
		idx += 2
	}
	if idx >= len(tokens) || tokens[idx] != "(" {
		return out, sqlSyntaxErr("CREATE UNIQUE INDEX missing column list")
	}
	// Extract balanced parenthesized column list from sanitized SQL after the
	// table/USING header, ignoring parentheses inside double-quoted identifiers.
	openPos := -1
	inQuote := false
	for i := 0; i < len(sanitized); i++ {
		c := sanitized[i]
		if c == '"' {
			if inQuote && i+1 < len(sanitized) && sanitized[i+1] == '"' {
				i++
				continue
			}
			inQuote = !inQuote
			continue
		}
		if !inQuote && c == '(' {
			openPos = i
			break
		}
	}
	if openPos < 0 {
		return out, sqlSyntaxErr("CREATE UNIQUE INDEX missing '('")
	}
	depth := 0
	closePos := -1
	inQuote = false
	for i := openPos; i < len(sanitized); i++ {
		c := sanitized[i]
		if c == '"' {
			if inQuote && i+1 < len(sanitized) && sanitized[i+1] == '"' {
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
		return out, sqlSyntaxErr("unclosed '(' in CREATE UNIQUE INDEX column list")
	}
	// Reject unsupported partial index predicates (WHERE ...) fail-closed if present later.
	trailing := strings.TrimSpace(sanitized[closePos+1:])
	if trailing != "" {
		return out, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: fmt.Sprintf("CREATE UNIQUE INDEX trailing clause %q is not supported", trailing),
		}
	}
	for _, part := range splitTopLevelCommas(sanitized[openPos+1 : closePos]) {
		clean := strings.TrimSpace(part)
		if clean == "" {
			return out, sqlSyntaxErr("empty column specification in CREATE UNIQUE INDEX")
		}
		// Reject expression indexes like (lower(email)) fail-closed while
		// allowing quoted column identifiers that contain parentheses.
		if hasUnquotedParen(clean) {
			return out, &tdbsql.SQLStateError{
				Code:    pgwire.SQLStateFeatureNotSupported,
				Message: fmt.Sprintf("expression unique index %q is not supported", clean),
			}
		}
		colTokens, terr := tokenizeLocalityDDL(clean)
		if terr != nil || len(colTokens) == 0 {
			return out, sqlSyntaxErr("malformed column in CREATE UNIQUE INDEX")
		}
		colName := strings.ToLower(unquoteDDLIdent(colTokens[0]))
		if colName == "" {
			return out, sqlSyntaxErr("empty column name in CREATE UNIQUE INDEX")
		}
		// Allow optional ASC/DESC and NULLS FIRST/LAST modifiers only.
		for j := 1; j < len(colTokens); j++ {
			switch strings.ToUpper(colTokens[j]) {
			case "ASC", "DESC":
			case "NULLS":
				if j+1 >= len(colTokens) || (!strings.EqualFold(colTokens[j+1], "FIRST") && !strings.EqualFold(colTokens[j+1], "LAST")) {
					return out, sqlSyntaxErr("expected NULLS FIRST or NULLS LAST in CREATE UNIQUE INDEX")
				}
				j++
			default:
				return out, &tdbsql.SQLStateError{
					Code:    pgwire.SQLStateFeatureNotSupported,
					Message: fmt.Sprintf("unsupported CREATE UNIQUE INDEX column modifier %q", colTokens[j]),
				}
			}
		}
		out.Columns = append(out.Columns, colName)
	}
	if len(out.Columns) == 0 {
		return out, sqlSyntaxErr("CREATE UNIQUE INDEX requires at least one column")
	}
	if unnamed {
		out.IndexName = out.TableName + "_" + strings.Join(out.Columns, "_") + "_key"
	}
	return out, nil
}

func hasUnquotedParen(s string) bool {
	inQuote := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '"' {
			if inQuote && i+1 < len(s) && s[i+1] == '"' {
				i++
				continue
			}
			inQuote = !inQuote
			continue
		}
		if !inQuote && (c == '(' || c == ')') {
			return true
		}
	}
	return false
}

// canonicalPolicyTarget normalizes a table name so `orders` and `public.orders`
// map to the same canonical target (`orders`) while keeping non-public schemas
// (e.g. `shop.orders`) and quoted whitespace distinct.
func canonicalPolicyTarget(name string) string {
	norm := strings.ToLower(name)
	if short, ok := strings.CutPrefix(norm, "public."); ok && short != "" {
		return short
	}
	return norm
}

// sharedSchemaTrackers maps a shared backend/coordinator pointer (e.g.
// *txn.TxnCoordinator, *RangeRouter, *collections.CollectionManager, *Router)
// to a shared *schemaConstraintTracker so multiple connector instances over the
// same cluster share the same per-table DDL/policy serialization fences.
var sharedSchemaTrackers sync.Map

func sharedSchemaConstraintTracker(key any) *schemaConstraintTracker {
	if key == nil {
		return newSchemaConstraintTracker()
	}
	if existing, ok := sharedSchemaTrackers.Load(key); ok {
		return existing.(*schemaConstraintTracker)
	}
	tracker := newSchemaConstraintTracker()
	actual, _ := sharedSchemaTrackers.LoadOrStore(key, tracker)
	return actual.(*schemaConstraintTracker)
}

// schemaConstraintTracker maintains per-connector table relational invariants
// discovered from successful CREATE TABLE and CREATE UNIQUE INDEX statements,
// plus per-table serialization fences that prevent concurrent constraint DDL
// from landing between durable schema validation and async policy publication.
type schemaConstraintTracker struct {
	mu         sync.RWMutex
	tables     map[string]*TableSchemaConstraints
	tableLocks map[string]*sync.Mutex
}

func newSchemaConstraintTracker() *schemaConstraintTracker {
	return &schemaConstraintTracker{
		tables:     make(map[string]*TableSchemaConstraints),
		tableLocks: make(map[string]*sync.Mutex),
	}
}

func (t *schemaConstraintTracker) getTableMutexNormalized(key string) *sync.Mutex {
	t.mu.Lock()
	if t.tableLocks == nil {
		t.tableLocks = make(map[string]*sync.Mutex)
	}
	m := t.tableLocks[key]
	if m == nil {
		m = &sync.Mutex{}
		t.tableLocks[key] = m
	}
	t.mu.Unlock()
	return m
}

func (t *schemaConstraintTracker) getTableMutex(tableName string) *sync.Mutex {
	return t.getTableMutexNormalized(canonicalPolicyTarget(tableName))
}

func (t *schemaConstraintTracker) lockTable(tableName string) func() {
	if t == nil || tableName == "" {
		return func() {}
	}
	m := t.getTableMutex(tableName)
	m.Lock()
	return m.Unlock
}

func (t *schemaConstraintTracker) lockTables(tableNames []string) func() {
	if t == nil || len(tableNames) == 0 {
		return func() {}
	}
	keys := make([]string, 0, len(tableNames))
	for _, n := range tableNames {
		if k := canonicalPolicyTarget(n); k != "" && !slices.Contains(keys, k) {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return func() {}
	}
	slices.Sort(keys)
	locks := make([]*sync.Mutex, len(keys))
	for i, k := range keys {
		locks[i] = t.getTableMutexNormalized(k)
	}
	for _, m := range locks {
		m.Lock()
	}
	return func() {
		for i := len(locks) - 1; i >= 0; i-- {
			locks[i].Unlock()
		}
	}
}

func extractAlterTableTarget(query string) (string, bool) {
	s := stripLeadingLocalityCommentsAndSpace(query)
	if len(s) < 6 || !strings.EqualFold(s[:5], "ALTER") || isSQLIdentPart(s[5]) {
		return "", false
	}
	tokens := scanLeadingDDLTokens(s, 4)
	if len(tokens) < 3 || !strings.EqualFold(tokens[0], "ALTER") || !strings.EqualFold(tokens[1], "TABLE") {
		return "", false
	}
	idx := 2
	if strings.EqualFold(tokens[idx], "IF") {
		more := scanLeadingDDLTokens(s, 6)
		if len(more) >= 5 && strings.EqualFold(more[3], "EXISTS") {
			tbl := strings.ToLower(unquoteDDLIdent(more[4]))
			return tbl, tbl != ""
		}
		return "", false
	}
	if strings.EqualFold(tokens[idx], "ONLY") && len(tokens) >= 4 {
		idx = 3
	}
	tbl := strings.ToLower(unquoteDDLIdent(tokens[idx]))
	return tbl, tbl != ""
}

// extractConstraintDDLTarget returns the target table name for constraint-changing
// DDL (CREATE UNIQUE INDEX, CREATE TABLE, ALTER TABLE) so connectors can serialize
// it with non-FORCE async conflict policy publication on the same table.
func extractConstraintDDLTarget(query string) (string, bool) {
	s := stripLeadingLocalityCommentsAndSpace(query)
	if len(s) < 6 {
		return "", false
	}
	if strings.EqualFold(s[:6], "CREATE") && len(s) > 6 && !isSQLIdentPart(s[6]) {
		if tbl, _, ok := ExtractUniqueIndexFromCreateIndexSQL(s); ok {
			return tbl, true
		}
		c := ExtractTableConstraintsFromCreateSQL(s)
		if c.TableName != "" {
			return c.TableName, true
		}
		return "", false
	}
	if strings.EqualFold(s[:5], "ALTER") && !isSQLIdentPart(s[5]) {
		if IsAsyncConflictPolicyDDL(s) || IsLocalityDDL(s) {
			return "", false
		}
		return extractAlterTableTarget(s)
	}
	return "", false
}

func (t *schemaConstraintTracker) RecordDDL(query string) {
	if t == nil {
		return
	}
	s := stripLeadingLocalityCommentsAndSpace(query)
	if len(s) < 7 || !strings.EqualFold(s[:6], "CREATE") || isSQLIdentPart(s[6]) {
		return
	}
	if tbl, idxName, ok := ExtractUniqueIndexFromCreateIndexSQL(s); ok {
		t.RecordUniqueIndex(tbl, idxName)
		return
	}
	constraints := ExtractTableConstraintsFromCreateSQL(s)
	if constraints.TableName != "" {
		t.MergeTableConstraints(constraints)
	}
}

func (t *schemaConstraintTracker) MergeTableConstraints(c TableSchemaConstraints) {
	if t == nil {
		return
	}
	name := strings.ToLower(unquoteDDLIdent(c.TableName))
	if name == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.tables == nil {
		t.tables = make(map[string]*TableSchemaConstraints)
	}
	entry := t.tables[name]
	if entry == nil {
		entry = &TableSchemaConstraints{TableName: name}
		t.tables[name] = entry
	}
	entry.ForeignKeys = appendUniqueStrings(entry.ForeignKeys, c.ForeignKeys...)
	entry.UniqueSecondaryIndexes = appendUniqueStrings(entry.UniqueSecondaryIndexes, c.UniqueSecondaryIndexes...)
	entry.StrictCheckConstraints = appendUniqueStrings(entry.StrictCheckConstraints, c.StrictCheckConstraints...)
}

func (t *schemaConstraintTracker) RecordUniqueIndex(tableName, indexName string) {
	if t == nil {
		return
	}
	tbl := strings.ToLower(unquoteDDLIdent(tableName))
	idx := strings.ToLower(unquoteDDLIdent(indexName))
	if tbl == "" || idx == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.tables == nil {
		t.tables = make(map[string]*TableSchemaConstraints)
	}
	entry := t.tables[tbl]
	if entry == nil {
		entry = &TableSchemaConstraints{TableName: tbl}
		t.tables[tbl] = entry
	}
	entry.UniqueSecondaryIndexes = appendUniqueStrings(entry.UniqueSecondaryIndexes, idx)
}

// Lookup returns a non-nil deep copy of tracked constraints for tableName along
// with found=true if the table was explicitly recorded in this tracker.
func (t *schemaConstraintTracker) Lookup(tableName string) (*TableSchemaConstraints, bool) {
	norm := strings.ToLower(unquoteDDLIdent(tableName))
	out := &TableSchemaConstraints{TableName: norm}
	if t == nil || norm == "" {
		return out, false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	found := false
	mergeEntry := func(key string) {
		entry := t.tables[key]
		if entry == nil {
			return
		}
		found = true
		out.ForeignKeys = appendUniqueStrings(out.ForeignKeys, entry.ForeignKeys...)
		out.UniqueSecondaryIndexes = appendUniqueStrings(out.UniqueSecondaryIndexes, entry.UniqueSecondaryIndexes...)
		out.StrictCheckConstraints = appendUniqueStrings(out.StrictCheckConstraints, entry.StrictCheckConstraints...)
	}
	mergeEntry(norm)
	if !strings.Contains(norm, ".") {
		mergeEntry("public." + norm)
	} else if short, ok := strings.CutPrefix(norm, "public."); ok {
		mergeEntry(short)
	}
	return out, found
}

// Snapshot returns a non-nil deep copy of tracked constraints for tableName.
// Even when no constraints are recorded (or t == nil), it returns an initialized
// non-nil *TableSchemaConstraints so ValidateAsyncConflictPolicyGuardrails is
// never skipped via a nil pointer.
func (t *schemaConstraintTracker) Snapshot(tableName string) *TableSchemaConstraints {
	snap, _ := t.Lookup(tableName)
	return snap
}

func appendUniqueStrings(dst []string, items ...string) []string {
	for _, it := range items {
		if it == "" || slices.Contains(dst, it) {
			continue
		}
		dst = append(dst, it)
	}
	return dst
}

// extractTableConstraintsFromCollectionMeta derives authoritative relational
// invariants (FOREIGN KEY, secondary UNIQUE indexes/constraints, and CHECK
// constraints) directly from durable collections.CollectionMeta so guardrail
// enforcement survives server restarts and cross-connector DDL.
func extractTableConstraintsFromCollectionMeta(target string, meta collections.CollectionMeta) *TableSchemaConstraints {
	name := canonicalPolicyTarget(meta.Name)
	if name == "" {
		name = canonicalPolicyTarget(target)
	}
	out := &TableSchemaConstraints{TableName: name}
	for _, idx := range meta.Indexes {
		if !idx.Unique {
			continue
		}
		label := strings.TrimSpace(idx.Name)
		if label == "" {
			label = strings.TrimSpace(idx.Field)
		}
		if label == "" {
			label = "unique_index"
		}
		out.UniqueSecondaryIndexes = appendUniqueStrings(out.UniqueSecondaryIndexes, label)
	}
	if rs := meta.Options.RowSchema; rs != nil {
		for _, fk := range rs.ForeignKeys {
			label := strings.TrimSpace(fk.Name)
			if label == "" {
				label = fmt.Sprintf("FOREIGN KEY (%s) REFERENCES %s(%s)",
					strings.Join(fk.Columns, ", "), fk.RefTable, strings.Join(fk.RefColumns, ", "))
			}
			out.ForeignKeys = appendUniqueStrings(out.ForeignKeys, label)
		}
		for _, chk := range rs.CheckConstraints {
			label := strings.TrimSpace(chk.Name)
			if label == "" {
				label = fmt.Sprintf("CHECK (%s)", strings.TrimSpace(chk.Expr))
			}
			out.StrictCheckConstraints = appendUniqueStrings(out.StrictCheckConstraints, label)
		}
	}
	return out
}

func resolveCollectionManagerSchema(mgr *collections.CollectionManager, target string) (*TableSchemaConstraints, bool, error) {
	if mgr == nil {
		return nil, false, nil
	}
	metas, err := mgr.ListCollections()
	if err != nil {
		return nil, false, err
	}
	norm := strings.ToLower(target)
	alt := ""
	if !strings.Contains(norm, ".") {
		alt = "public." + norm
	} else if short, ok := strings.CutPrefix(norm, "public."); ok {
		alt = short
	}
	for _, meta := range metas {
		mNorm := strings.ToLower(meta.Name)
		if mNorm == norm || (alt != "" && mNorm == alt) {
			return extractTableConstraintsFromCollectionMeta(norm, meta), true, nil
		}
	}
	return nil, false, nil
}

type durableSchemaResolver func(ctx context.Context, target, query string) (*TableSchemaConstraints, bool, error)

// tryExecClusterPolicyDDL intercepts declarative SQL async conflict-policy DDL
// and locality/survival DDL across all pgwire SQL connectors.
// It always tests IsAsyncConflictPolicyDDL before IsLocalityDDL so ordinary
// ALTER TABLE statements pass through untouched (handled=false).
//
// For async conflict-policy DDL, validation and policy publication are serialized
// against concurrent constraint-changing DDL on the same canonical table via
// tracker.lockTable, schema constraints are loaded from resolver (authoritative
// durable schema), policies are persisted under the resolved canonical table
// identity (so `orders` and `public.orders` update the same policy record), and
// unknown/missing tables fail closed with ErrConflictPolicyGuardrail (SQLSTATE
// 22023) unless FORCE is set.
func tryExecClusterPolicyDDL(
	ctx context.Context,
	store controlplane.MetadataStore,
	tracker *schemaConstraintTracker,
	resolver durableSchemaResolver,
	inReadOnlyTx bool,
	inActiveTx bool,
	query string,
	args []driver.NamedValue,
) (handled bool, err error) {
	isAsync := IsAsyncConflictPolicyDDL(query)
	isLocality := !isAsync && IsLocalityDDL(query)
	if !isAsync && !isLocality {
		return false, nil
	}
	if inReadOnlyTx {
		return true, tdbsql.ErrReadOnlyTransaction
	}
	if inActiveTx {
		return true, &tdbsql.SQLStateError{
			Code:    sqlStateActiveSQLTransaction,
			Message: "cannot run SET LOCALITY / CONFLICT POLICY inside a transaction block",
		}
	}
	if len(args) > 0 {
		return true, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: "parameterized SET LOCALITY / CONFLICT POLICY DDL is not supported",
		}
	}
	if store == nil {
		return true, &tdbsql.SQLStateError{
			Code:    pgwire.SQLStateFeatureNotSupported,
			Message: "SET LOCALITY / CONFLICT POLICY DDL requires a configured MetadataStore",
		}
	}
	if isAsync {
		pol, perr := ParseAsyncConflictPolicyDDL(query)
		if perr != nil {
			return true, mapLocalityDDLError(perr)
		}
		unlock := tracker.lockTable(pol.Target)
		defer unlock()

		var (
			schema *TableSchemaConstraints
			found  bool
		)
		if resolver != nil {
			var rerr error
			schema, found, rerr = resolver(ctx, pol.Target, query)
			if rerr != nil {
				return true, mapLocalityDDLError(rerr)
			}
		} else if tracker != nil {
			schema, found = tracker.Lookup(pol.Target)
		}
		resolvedTarget := canonicalPolicyTarget(pol.Target)
		if !found {
			if !pol.Forced {
				msg := fmt.Sprintf("%v: table %q schema constraints are unknown (table not found in durable catalog; create the table first or pass FORCE to explicitly override)",
					ErrConflictPolicyGuardrail, pol.Target)
				return true, wrapSQLState(pgwire.SQLStateInvalidParameter, msg, ErrConflictPolicyGuardrail)
			}
			schema = &TableSchemaConstraints{TableName: resolvedTarget}
		} else {
			if schema == nil {
				schema = &TableSchemaConstraints{TableName: resolvedTarget}
			} else {
				if canon := canonicalPolicyTarget(schema.TableName); canon != "" {
					resolvedTarget = canon
				}
				schema.TableName = resolvedTarget
			}
		}
		if err := ValidateAsyncConflictPolicyGuardrails(schema, pol.Forced); err != nil {
			return true, mapLocalityDDLError(err)
		}
		pol.Target = resolvedTarget
		_, aerr := persistAsyncConflictPolicyCAS(ctx, store, *pol)
		return true, mapLocalityDDLError(aerr)
	}
	_, aerr := ApplyLocalityDDL(ctx, store, query)
	return true, mapLocalityDDLError(aerr)
}

// ApplyAsyncConflictPolicyDDL parses ddl, verifies schema/target match and
// enforces fail-closed guardrails, and persists into _meta via CAS under the
// canonical resolved SQL table identity (`public.<table>` -> `<table>`).
func ApplyAsyncConflictPolicyDDL(ctx context.Context, store controlplane.MetadataStore, schema *TableSchemaConstraints, ddl string) (*AsyncConflictPolicy, error) {
	pol, err := ParseAsyncConflictPolicyDDL(ddl)
	if err != nil {
		return nil, mapLocalityDDLError(err)
	}
	canonicalTarget := canonicalPolicyTarget(pol.Target)
	if err := validateSQLSchemaTargetMatch(schema, pol.Target, canonicalTarget); err != nil {
		return nil, mapLocalityDDLError(err)
	}
	if err := ValidateAsyncConflictPolicyGuardrails(schema, pol.Forced); err != nil {
		return nil, mapLocalityDDLError(err)
	}
	pol.Target = canonicalTarget
	saved, err := persistAsyncConflictPolicyCAS(ctx, store, *pol)
	if err != nil {
		return nil, mapLocalityDDLError(err)
	}
	return saved, nil
}

// ApplyCollectionConflictPolicy validates MongoDB/NativeWire conflict policy options and persists via CAS.
func ApplyCollectionConflictPolicy(ctx context.Context, store controlplane.MetadataStore, opts CollectionConflictPolicyOptions) (*AsyncConflictPolicy, error) {
	coll := strings.TrimSpace(opts.Collection)
	if coll == "" {
		return nil, fmt.Errorf("%w: collection name is empty", ErrInvalidConflictPolicy)
	}
	policy, err := asyncmm.ParseConflictPolicy(opts.Policy)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConflictPolicy, err)
	}
	target := coll
	if db := strings.TrimSpace(opts.Database); db != "" {
		target = db + "." + coll
	}
	if err := validateCollectionSchemaTargetMatch(opts.Schema, target, coll); err != nil {
		return nil, err
	}
	if err := ValidateAsyncConflictPolicyGuardrails(opts.Schema, opts.Force); err != nil {
		return nil, err
	}
	return persistAsyncConflictPolicyCAS(ctx, store, AsyncConflictPolicy{
		Target: target, Policy: policy, Regions: append([]string(nil), opts.Regions...), Forced: opts.Force,
	})
}

func validateSQLSchemaTargetMatch(schema *TableSchemaConstraints, target, altName string) error {
	if schema == nil || schema.TableName == "" {
		return nil
	}
	schemaRaw := schema.TableName
	if len(schemaRaw) >= 2 && schemaRaw[0] == '"' && schemaRaw[len(schemaRaw)-1] == '"' {
		schemaRaw = unquoteDDLIdent(schemaRaw)
	}
	schemaNorm := canonicalPolicyTarget(schemaRaw)
	targetNorm := canonicalPolicyTarget(target)
	altNorm := canonicalPolicyTarget(altName)
	if schemaNorm != targetNorm && (altNorm == "" || schemaNorm != altNorm) {
		return fmt.Errorf("%w: schema constraints belong to %q, not target %q", ErrInvalidConflictPolicy, schema.TableName, target)
	}
	return nil
}

func validateCollectionSchemaTargetMatch(schema *TableSchemaConstraints, target, altName string) error {
	if schema == nil || schema.TableName == "" {
		return nil
	}
	if schema.TableName != target && (altName == "" || schema.TableName != altName) {
		return fmt.Errorf("%w: schema constraints belong to %q, not target %q", ErrInvalidConflictPolicy, schema.TableName, target)
	}
	return nil
}

// GetAsyncConflictPolicy loads the persisted opt-in AsyncConflictPolicy for the
// exact, case-sensitive target key (`asyncmm:<target>`). This preserves exact
// database/collection case sensitivity for MongoDB and NativeWire targets.
// For SQL table lookups that fold case and normalize optional `public.` schema
// qualification, use GetSQLAsyncConflictPolicy.
func GetAsyncConflictPolicy(ctx context.Context, store controlplane.MetadataStore, target string) (*AsyncConflictPolicy, error) {
	if store == nil {
		return nil, fmt.Errorf("%w: metadata store is nil", controlplane.ErrInvalidArgument)
	}
	if strings.TrimSpace(target) == "" {
		return nil, fmt.Errorf("%w: target is empty", controlplane.ErrInvalidArgument)
	}
	if target != strings.TrimSpace(target) {
		return nil, fmt.Errorf("%w: async conflict policy %q", controlplane.ErrNotFound, target)
	}
	st, _, err := store.Load(ctx)
	if err != nil {
		return nil, err
	}
	raw := st.PlacementPolicies[asyncPolicyTargetPrefix+target]
	if raw == nil {
		return nil, fmt.Errorf("%w: async conflict policy %q", controlplane.ErrNotFound, target)
	}
	pol, forced, err := decodeAsyncReadConsistency(raw.ReadConsistency)
	if err != nil {
		return nil, err
	}
	return &AsyncConflictPolicy{
		Target: target, Policy: pol, Regions: append([]string(nil), raw.Regions...),
		Forced: forced, Version: raw.Version, UpdatedAt: raw.UpdatedAt,
	}, nil
}

// GetSQLAsyncConflictPolicy loads the persisted opt-in AsyncConflictPolicy for
// a SQL table identifier, applying SQL case folding and optional `public.`
// schema-alias normalization (`public.orders` <-> `orders`). Canonical records
// (`asyncmm:orders`) take precedence over legacy `asyncmm:public.orders` entries.
func GetSQLAsyncConflictPolicy(ctx context.Context, store controlplane.MetadataStore, sqlTable string) (*AsyncConflictPolicy, error) {
	if store == nil {
		return nil, fmt.Errorf("%w: metadata store is nil", controlplane.ErrInvalidArgument)
	}
	if strings.TrimSpace(sqlTable) == "" {
		return nil, fmt.Errorf("%w: target is empty", controlplane.ErrInvalidArgument)
	}
	if sqlTable != strings.TrimSpace(sqlTable) {
		return nil, fmt.Errorf("%w: async conflict policy %q", controlplane.ErrNotFound, sqlTable)
	}
	unquoted := sqlTable
	if strings.ContainsRune(sqlTable, '"') {
		unquoted = unquoteDDLIdent(sqlTable)
		if unquoted == "" || unquoted != strings.TrimSpace(unquoted) {
			return nil, fmt.Errorf("%w: async conflict policy %q", controlplane.ErrNotFound, sqlTable)
		}
	}
	canon := canonicalPolicyTarget(unquoted)
	st, _, err := store.Load(ctx)
	if err != nil {
		return nil, err
	}
	var (
		raw            *controlplane.PlacementPolicy
		resolvedTarget string
	)
	if canon != "" {
		if cand := st.PlacementPolicies[asyncPolicyTargetPrefix+canon]; cand != nil {
			raw = cand
			resolvedTarget = canon
		}
	}
	if raw == nil && !strings.Contains(canon, ".") {
		pubKey := "public." + canon
		if cand := st.PlacementPolicies[asyncPolicyTargetPrefix+pubKey]; cand != nil {
			raw = cand
			resolvedTarget = pubKey
		}
	}
	if raw == nil {
		return nil, fmt.Errorf("%w: async conflict policy %q", controlplane.ErrNotFound, sqlTable)
	}
	pol, forced, err := decodeAsyncReadConsistency(raw.ReadConsistency)
	if err != nil {
		return nil, err
	}
	return &AsyncConflictPolicy{
		Target: resolvedTarget, Policy: pol, Regions: append([]string(nil), raw.Regions...),
		Forced: forced, Version: raw.Version, UpdatedAt: raw.UpdatedAt,
	}, nil
}

// IsAsyncActiveActive reports whether exact target explicitly opted into async active-active (default: false / strict ACID).
func IsAsyncActiveActive(ctx context.Context, store controlplane.MetadataStore, target string) (bool, error) {
	_, err := GetAsyncConflictPolicy(ctx, store, target)
	if err != nil {
		if errors.Is(err, controlplane.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// IsSQLAsyncActiveActive reports whether a SQL table explicitly opted into
// async active-active replication (default: false / strict ACID).
func IsSQLAsyncActiveActive(ctx context.Context, store controlplane.MetadataStore, sqlTable string) (bool, error) {
	_, err := GetSQLAsyncConflictPolicy(ctx, store, sqlTable)
	if err != nil {
		if errors.Is(err, controlplane.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func persistAsyncConflictPolicyCAS(ctx context.Context, store controlplane.MetadataStore, pol AsyncConflictPolicy) (*AsyncConflictPolicy, error) {
	target := pol.Target
	if strings.TrimSpace(target) == "" {
		return nil, fmt.Errorf("%w: target is empty", ErrInvalidConflictPolicy)
	}
	if target != strings.TrimSpace(target) {
		return nil, fmt.Errorf("%w: target %q contains leading or trailing whitespace unsupported by placement policy metadata", ErrInvalidConflictPolicy, target)
	}
	cpPol, err := (controlplane.PlacementPolicy{
		Target: asyncPolicyTargetPrefix + target, Mode: controlplane.PlacementModeGlobal,
		SurvivalGoal: controlplane.SurvivalGoalZone, Regions: append([]string(nil), pol.Regions...),
		ReadConsistency: encodeAsyncReadConsistency(pol.Policy, pol.Forced),
	}).Normalized()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConflictPolicy, err)
	}
	saved, err := persistPlacementPolicyCAS(ctx, store, cpPol)
	if err != nil {
		return nil, err
	}
	return &AsyncConflictPolicy{
		Target: target, Policy: pol.Policy, Regions: append([]string(nil), saved.Regions...),
		Forced: pol.Forced, Version: saved.Version, UpdatedAt: saved.UpdatedAt,
	}, nil
}

func encodeAsyncReadConsistency(pol asyncmm.ConflictPolicy, forced bool) string {
	if forced {
		return asyncReadConsistencyPrefix + strings.ToLower(string(pol)) + ":force"
	}
	return asyncReadConsistencyPrefix + strings.ToLower(string(pol))
}

func decodeAsyncReadConsistency(raw string) (asyncmm.ConflictPolicy, bool, error) {
	if !strings.HasPrefix(raw, asyncReadConsistencyPrefix) {
		return "", false, fmt.Errorf("%w: malformed persisted policy %q", ErrInvalidConflictPolicy, raw)
	}
	body := strings.TrimPrefix(raw, asyncReadConsistencyPrefix)
	forced := strings.HasSuffix(body, ":force")
	pol, err := asyncmm.ParseConflictPolicy(strings.TrimSuffix(body, ":force"))
	if err != nil {
		return "", false, fmt.Errorf("%w: %v", ErrInvalidConflictPolicy, err)
	}
	return pol, forced, nil
}

// stripSQLCommentsAndLiterals strips SQL `--` and `/* ... */` comments (replacing
// them with spaces) and replaces single-quoted string literals (handling `”`
// escapes) with empty `”` placeholders while preserving double-quoted identifiers.
func stripSQLCommentsAndLiterals(s string) string {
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
		case s[i] == '\'':
			b.WriteString("''")
			i++
			for i < len(s) {
				if s[i] == '\'' {
					if i+1 < len(s) && s[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		case s[i] == '"':
			b.WriteByte('"')
			i++
			for i < len(s) {
				c := s[i]
				b.WriteByte(c)
				i++
				if c == '"' {
					if i < len(s) && s[i] == '"' {
						b.WriteByte('"')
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

// findCreateTableBody locates CREATE [...] TABLE [IF NOT EXISTS] <name> (...)
// and returns the balanced opening/closing paren indices and normalized table name.
func findCreateTableBody(sanitized string) (openIdx, closeIdx int, tableName string) {
	openIdx = -1
	var quote byte
	for i := 0; i < len(sanitized); i++ {
		c := sanitized[i]
		if quote != 0 {
			if c == quote {
				if i+1 < len(sanitized) && sanitized[i+1] == quote {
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
			openIdx = i
			break
		}
	}
	if openIdx <= 0 {
		return -1, -1, ""
	}
	headerTokens, err := tokenizeLocalityDDL(strings.TrimSpace(sanitized[:openIdx]))
	if err != nil || len(headerTokens) < 3 {
		return -1, -1, ""
	}
	tableIdx := -1
	for i, tok := range headerTokens {
		if strings.EqualFold(tok, "TABLE") {
			tableIdx = i
			break
		}
	}
	if tableIdx < 0 || tableIdx+1 >= len(headerTokens) {
		return -1, -1, ""
	}
	tableName = strings.ToLower(unquoteDDLIdent(headerTokens[len(headerTokens)-1]))

	depth := 0
	quote = 0
	for i := openIdx; i < len(sanitized); i++ {
		c := sanitized[i]
		if quote != 0 {
			if c == quote {
				if i+1 < len(sanitized) && sanitized[i+1] == quote {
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
				return openIdx, i, tableName
			}
		}
	}
	return -1, -1, ""
}

func sqlUpperWordTokens(s string) []string {
	var out []string
	var cur strings.Builder
	inQuote := false
	flush := func() {
		if cur.Len() > 0 {
			out = append(out, strings.ToUpper(cur.String()))
			cur.Reset()
		}
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inQuote {
			if c == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i++
					continue
				}
				inQuote = false
			}
			continue
		}
		if c == '"' {
			flush()
			out = append(out, `""`) // placeholder so quoted ident cannot fuse adjacent keywords
			inQuote = true
			continue
		}
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' {
			cur.WriteByte(c)
		} else {
			flush()
			if c == '(' || c == ')' || c == ',' {
				out = append(out, string(c))
			}
		}
	}
	flush()
	return out
}

func hasTokenSeq(tokens []string, seq ...string) bool {
	if len(seq) == 0 || len(tokens) < len(seq) {
		return false
	}
	for i := 0; i <= len(tokens)-len(seq); i++ {
		match := true
		for j, want := range seq {
			if tokens[i+j] != want {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

// splitParenTokens splits unquoted '(' and ')' characters anywhere inside
// tokens so both "POLICY (LWW_ROW)" and "POLICY(LWW_ROW)" tokenize identically.
func splitParenTokens(tokens []string) []string {
	out := make([]string, 0, len(tokens))
	for _, tok := range tokens {
		var cur strings.Builder
		var quote byte
		for i := 0; i < len(tok); i++ {
			c := tok[i]
			if quote != 0 {
				cur.WriteByte(c)
				if c == quote {
					quote = 0
				}
				continue
			}
			if c == '\'' || c == '"' {
				quote = c
				cur.WriteByte(c)
				continue
			}
			if c == '(' || c == ')' {
				if cur.Len() > 0 {
					out = append(out, cur.String())
					cur.Reset()
				}
				out = append(out, string(c))
				continue
			}
			cur.WriteByte(c)
		}
		if cur.Len() > 0 {
			out = append(out, cur.String())
		}
	}
	return out
}

func splitTopLevelCommas(s string) []string {
	var parts []string
	depth, start := 0, 0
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
		switch c {
		case '\'', '"':
			quote = c
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				parts, start = append(parts, s[start:i]), i+1
			}
		}
	}
	return append(parts, s[start:])
}
