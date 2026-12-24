/*
Copyright 2019 The Vitess Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package vstreamer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"

	"vitess.io/vitess/go/mysql"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/key"
	"vitess.io/vitess/go/vt/log"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vtgate/vindexes"

	binlogdatapb "vitess.io/vitess/go/vt/proto/binlogdata"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// Plan represents the plan for a table.
type Plan struct {
	Table *Table

	// ColExprs is the list of column expressions to be sent
	// in the stream.
	ColExprs []ColExpr

	convertUsingUTF8Columns map[string]bool

	// Any columns that require a function expression in the
	// stream.
	columnFuncExprs map[string]*sqlparser.FuncExpr

	// Filters is the list of filters to be applied to the columns
	// of the table.
	Filters []Filter

	// Predicates in the Filter query that we can push down to MySQL
	// to reduce the returned rows we need to filter in the VStreamer
	// during the copy phase. This will contain any valid expressions
	// in the Filter's WHERE clause with the exception of the
	// in_keyrange() function which is a filter that must be applied
	// by the VStreamer (it's not a valid MySQL function). Note that
	// the Filter cannot contain any MySQL functions because the
	// VStreamer cannot filter binlog events using them.
	whereExprsToPushDown []sqlparser.Expr

	// Convert any integer values seen in the binlog events for ENUM or SET
	// columns to the string values. The map is keyed on the column number, with
	// the value being the map of ordinal values to string values.
	EnumSetValuesMap map[int](map[int]string)

	env *vtenv.Environment

	// IsInternal is set to true if the plan is for a sidecar table.
	IsInternal bool
}

// Opcode enumerates the operators supported in a where clause
type Opcode int

const (
	// Equal is used to filter a comparable column on a specific value
	Equal = Opcode(iota)
	// VindexMatch is used for an in_keyrange() construct
	VindexMatch
	// LessThan is used to filter a comparable column if < specific value
	LessThan
	// LessThanEqual is used to filter a comparable column if <= specific value
	LessThanEqual
	// GreaterThan is used to filter a comparable column if > specific value
	GreaterThan
	// GreaterThanEqual is used to filter a comparable column if >= specific value
	GreaterThanEqual
	// NotEqual is used to filter a comparable column if != specific value
	NotEqual
	// IsNotNull is used to filter a column if it is not NULL
	IsNotNull
	// IsNull is used to filter a column if it is NULL
	IsNull
	// In is used to filter a comparable column if equals any of the values from a specific tuple
	In
	// Note that we do not implement filtering for BETWEEN because
	// in the plan we rewrite `x BETWEEN a AND b` to `x >= a AND x <= b`
	// NotBetween is used to filter a comparable column if it doesn't lie within a specific range
	NotBetween
)

// Filter contains opcodes for filtering.
type Filter struct {
	Opcode Opcode
	ColNum int
	Value  sqltypes.Value

	// Values will be used to store tuple/list values.
	Values []sqltypes.Value

	// Parameters for VindexMatch.
	// Vindex, VindexColumns and KeyRange, if set, will be used
	// to filter the row.
	// VindexColumns contains the column numbers of the table,
	// and not the column numbers of the stream to be sent.
	Vindex        vindexes.Vindex
	VindexColumns []int
	KeyRange      *topodatapb.KeyRange
}

// ColExpr represents a column expression.
type ColExpr struct {
	// ColNum specifies the source column value.
	ColNum int

	// Vindex and VindexColumns, if set, will be used to generate
	// a keyspace_id. If so, ColNum is ignored.
	// VindexColumns contains the column numbers of the table,
	// and not the column numbers of the stream to be sent.
	Vindex        vindexes.Vindex
	VindexColumns []int

	Field *querypb.Field

	FixedValue sqltypes.Value
}

// Table contains the metadata for a table.
type Table struct {
	Name   string
	Fields []*querypb.Field
}

// FindColumn finds a column in the table. It returns the index if found.
// Otherwise, it returns -1.
func (ta *Table) FindColumn(name sqlparser.IdentifierCI) int {
	for i, col := range ta.Fields {
		if name.EqualString(col.Name) {
			return i
		}
	}
	return -1
}

// fields returns the fields for the plan.
func (plan *Plan) fields() []*querypb.Field {
	fields := make([]*querypb.Field, len(plan.ColExprs))
	for i, ce := range plan.ColExprs {
		fields[i] = ce.Field.CloneVT()
	}
	return fields
}

// getOpcode returns the equivalent planbuilder opcode for operators that are supported in Filters
func getOpcode(comparison *sqlparser.ComparisonExpr) (Opcode, error) {
	var opcode Opcode
	switch comparison.Operator {
	case sqlparser.EqualOp:
		opcode = Equal
	case sqlparser.LessThanOp:
		opcode = LessThan
	case sqlparser.LessEqualOp:
		opcode = LessThanEqual
	case sqlparser.GreaterThanOp:
		opcode = GreaterThan
	case sqlparser.GreaterEqualOp:
		opcode = GreaterThanEqual
	case sqlparser.NotEqualOp:
		opcode = NotEqual
	case sqlparser.InOp:
		opcode = In
	default:
		return -1, fmt.Errorf("comparison operator %s not supported", comparison.Operator.ToString())
	}
	return opcode, nil
}

// compare returns true after applying the comparison specified in the Filter to the actual data in the column
func compare(comparison Opcode, columnValue, filterValue sqltypes.Value, collationEnv *collations.Environment, charset collations.ID) (bool, error) {
	// use null semantics: return false if either value is null
	if columnValue.IsNull() || filterValue.IsNull() {
		return false, nil
	}
	// at this point neither values can be null
	// NullsafeCompare returns 0 if values match, -1 if columnValue < filterValue, 1 if columnValue > filterValue
	result, err := evalengine.NullsafeCompare(columnValue, filterValue, collationEnv, charset, nil)
	if err != nil {
		return false, err
	}

	switch comparison {
	case Equal:
		if result == 0 {
			return true, nil
		}
	case NotEqual:
		if result != 0 {
			return true, nil
		}
	case LessThan:
		if result == -1 {
			return true, nil
		}
	case LessThanEqual:
		if result <= 0 {
			return true, nil
		}
	case GreaterThan:
		if result == 1 {
			return true, nil
		}
	case GreaterThanEqual:
		if result >= 0 {
			return true, nil
		}
	default:
		return false, fmt.Errorf("comparison operator %d not supported", comparison)
	}
	return false, nil
}

// shouldFilter evaluates whether a binlog (before or after) image should be included in the stream based on the plan's filters.
// It returns:
// - bool: true if the row should be included in the stream (passes all filters)
// - bool: true if a vindex filter was applied (indicates sharded filtering)
func (plan *Plan) shouldFilter(values []sqltypes.Value, charsets []collations.ID) (bool, bool, error) {
	hasVindex := false
	if len(values) == 0 {
		return false, false, nil
	}
	for _, filter := range plan.Filters {
		switch filter.Opcode {
		case VindexMatch:
			ksid, err := getKeyspaceID(values, filter.Vindex, filter.VindexColumns, plan.Table.Fields)
			if err != nil {
				return false, false, err
			}
			hasVindex = true
			if !key.KeyRangeContains(filter.KeyRange, ksid) {
				return false, true, nil
			}
		case IsNotNull:
			if values[filter.ColNum].IsNull() {
				return false, false, nil
			}
		case IsNull:
			if !values[filter.ColNum].IsNull() {
				return false, false, nil
			}
		case In:
			if filter.Values == nil {
				return false, false, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "unexpected empty filter values when performing IN operator")
			}
			found := false
			for _, filterValue := range filter.Values {
				match, err := compare(Equal, values[filter.ColNum], filterValue, plan.env.CollationEnv(), charsets[filter.ColNum])
				if err != nil {
					return false, false, err
				}
				if match {
					found = true
					break
				}
			}
			if !found {
				return false, false, nil
			}
		case NotBetween:
			// Note that we do not implement filtering for BETWEEN because
			// in the plan we rewrite `x BETWEEN a AND b` to `x >= a AND x <= b`
			// This is the filtering for NOT BETWEEN since we don't have support
			// for OR yet.
			if filter.Values == nil || len(filter.Values) != 2 {
				return false, false, vterrors.Errorf(vtrpcpb.Code_INTERNAL, "expected 2 filter values when performing NOT BETWEEN")
			}
			leftFilterValue, rightFilterValue := filter.Values[0], filter.Values[1]
			isValueLessThanLeftFilter, err := compare(LessThan, values[filter.ColNum], leftFilterValue, plan.env.CollationEnv(), charsets[filter.ColNum])
			if err != nil {
				return false, false, err
			}
			if isValueLessThanLeftFilter {
				continue
			}
			isValueGreaterThanRightFilter, err := compare(GreaterThan, values[filter.ColNum], rightFilterValue, plan.env.CollationEnv(), charsets[filter.ColNum])
			if err != nil || !isValueGreaterThanRightFilter {
				return false, false, err
			}
		default:
			match, err := compare(filter.Opcode, values[filter.ColNum], filter.Value, plan.env.CollationEnv(), charsets[filter.ColNum])
			if err != nil {
				return false, false, err
			}
			if !match {
				return false, false, nil
			}
		}
	}
	return true, hasVindex, nil
}

// mapValues maps the row values against the plan.
// The output of the filtering operation is stored in the 'result' argument because
// filtering cannot be performed in-place. The result argument must be a slice of
// length equal to ColExprs
func (plan *Plan) mapValues(values []sqltypes.Value) ([]sqltypes.Value, error) {
	result := make([]sqltypes.Value, len(plan.ColExprs))

	for i, colExpr := range plan.ColExprs {
		if colExpr.ColNum == -1 {
			result[i] = colExpr.FixedValue
			continue
		}
		if colExpr.ColNum >= len(values) {
			return nil, fmt.Errorf("index out of range, colExpr.ColNum: %d, len(values): %d", colExpr.ColNum, len(values))
		}
		if colExpr.Vindex == nil {
			result[i] = values[colExpr.ColNum]
		} else {
			ksid, err := getKeyspaceID(values, colExpr.Vindex, colExpr.VindexColumns, plan.Table.Fields)
			if err != nil {
				return nil, err
			}
			result[i] = sqltypes.MakeTrusted(sqltypes.VarBinary, ksid)
		}
	}
	return result, nil
}

// mapBitmap projects a column presence bitmap, in the source table's column
// order as found in the binlog event, onto the columns emitted by the plan,
// mirroring what mapValues does for the values: bit i of the result describes
// ColExprs[i]. Fixed values are always present. A keyspace_id() column is
// computed from its vindex columns, so it is only present when all of those
// are; otherwise mapValues would have hashed a placeholder for an omitted
// column and the resulting keyspace ID would be meaningless.
func (plan *Plan) mapBitmap(source *mysql.Bitmap) *binlogdatapb.RowChange_Bitmap {
	mapped := mysql.NewServerBitmap(len(plan.ColExprs))
	for i, colExpr := range plan.ColExprs {
		present := true
		switch {
		case colExpr.Vindex != nil:
			for _, col := range colExpr.VindexColumns {
				if !source.Bit(col) {
					present = false
					break
				}
			}
		case colExpr.ColNum != -1:
			present = source.Bit(colExpr.ColNum)
		}
		mapped.Set(i, present)
	}
	return &binlogdatapb.RowChange_Bitmap{
		Count: int64(mapped.Count()),
		Cols:  mapped.Bits(),
	}
}

// unreconstructibleAfterColumn returns the name of the first emitted column
// whose value cannot be produced from a partial after image alone: a column
// that binlog_row_image=NOBLOB omitted, a keyspace_id() with an omitted vindex
// input, or a JSON column that binlog_row_value_options=PARTIAL_JSON sent as a
// diff that can only be applied on top of the previous value. It returns ""
// when every emitted value is complete. Columns the plan does not emit are
// irrelevant, whatever the image says about them.
func (plan *Plan) unreconstructibleAfterColumn(dataColumns *mysql.Bitmap, jsonPartialValues *mysql.Bitmap) string {
	// jsonPartialValues has one bit per JSON column of the source table, in
	// table order.
	jsonOrdinal := make(map[int]int)
	for i, field := range plan.Table.Fields {
		if field.Type == querypb.Type_JSON {
			jsonOrdinal[i] = len(jsonOrdinal)
		}
	}
	for _, colExpr := range plan.ColExprs {
		switch {
		case colExpr.Vindex != nil:
			for _, col := range colExpr.VindexColumns {
				if !dataColumns.Bit(col) {
					return colExpr.Field.Name
				}
			}
		case colExpr.ColNum != -1:
			if !dataColumns.Bit(colExpr.ColNum) {
				return colExpr.Field.Name
			}
			if ordinal, isJSON := jsonOrdinal[colExpr.ColNum]; isJSON &&
				jsonPartialValues.Count() > 0 && jsonPartialValues.Bit(ordinal) {
				return colExpr.Field.Name
			}
		}
	}
	return ""
}

func getKeyspaceID(values []sqltypes.Value, vindex vindexes.Vindex, vindexColumns []int, fields []*querypb.Field) (key.DestinationKeyspaceID, error) {
	vindexValues := make([]sqltypes.Value, 0, len(vindexColumns))
	for _, col := range vindexColumns {
		vindexValues = append(vindexValues, values[col])
	}
	destinations, err := vindexes.Map(context.TODO(), vindex, nil, [][]sqltypes.Value{vindexValues})
	if err != nil {
		return nil, err
	}
	if len(destinations) != 1 {
		return nil, fmt.Errorf("mapping row to keyspace id returned an invalid array of destinations: %v", key.DestinationsString(destinations))
	}
	ksid, ok := destinations[0].(key.DestinationKeyspaceID)
	if !ok || len(ksid) == 0 {
		return nil, fmt.Errorf("could not map %v to a keyspace id, got destination %v", vindexValues, destinations[0])
	}
	return ksid, nil
}

func mustSendStmt(query mysql.Query, dbname string) bool {
	if query.Database != "" && query.Database != dbname {
		return false
	}
	return true
}

func mustSendDDL(query mysql.Query, dbname string, filter *binlogdatapb.Filter, parser *sqlparser.Parser) bool {
	if query.Database != "" && query.Database != dbname {
		return false
	}
	ast, err := parser.Parse(query.SQL)
	// If there was a parsing error, we send it through. Hopefully,
	// recipient can handle it.
	if err != nil {
		return true
	}
	switch stmt := ast.(type) {
	case sqlparser.DBDDLStatement:
		return false
	case sqlparser.DDLStatement:
		if !stmt.GetTable().IsEmpty() {
			return tableMatches(stmt.GetTable(), dbname, filter)
		}
		for _, table := range stmt.GetFromTables() {
			if tableMatches(table, dbname, filter) {
				return true
			}
		}
		for _, table := range stmt.GetToTables() {
			if tableMatches(table, dbname, filter) {
				return true
			}
		}
		return false
	}
	return true
}

func ruleMatches(tableName string, filter *binlogdatapb.Filter) bool {
	for _, rule := range filter.Rules {
		switch {
		case strings.HasPrefix(rule.Match, "/"):
			expr := strings.Trim(rule.Match, "/")
			result, err := regexp.MatchString(expr, tableName)
			if err != nil {
				return false
			}
			if !result {
				continue
			}
			return true
		case tableName == rule.Match:
			return true
		}
	}
	return false
}

// tableRuleMatcher does what ruleMatches does for one filter, with each
// rule's regular expression compiled once instead of on every call. The
// vstreamer checks the filter on every TABLE_MAP event of a table that it
// does not stream, so compiling there dominated the cost of skipping events.
type tableRuleMatcher struct {
	rules []*binlogdatapb.Rule
	// res holds the compiled expression for each regexp rule, and nil for
	// other rules. invalid marks a regexp rule that did not compile: like
	// ruleMatches, matching stops there with no match.
	res     []*regexp.Regexp
	invalid []bool
}

func newTableRuleMatcher(filter *binlogdatapb.Filter) *tableRuleMatcher {
	m := &tableRuleMatcher{
		rules:   filter.GetRules(),
		res:     make([]*regexp.Regexp, len(filter.GetRules())),
		invalid: make([]bool, len(filter.GetRules())),
	}
	for i, rule := range m.rules {
		if !strings.HasPrefix(rule.Match, "/") {
			continue
		}
		re, err := regexp.Compile(strings.Trim(rule.Match, "/"))
		if err != nil {
			m.invalid[i] = true
			continue
		}
		m.res[i] = re
	}
	return m
}

// matches reports whether tableName matches a rule, like ruleMatches.
func (m *tableRuleMatcher) matches(tableName string) bool {
	for i, rule := range m.rules {
		switch {
		case strings.HasPrefix(rule.Match, "/"):
			if m.invalid[i] {
				return false
			}
			if m.res[i].MatchString(tableName) {
				return true
			}
		case tableName == rule.Match:
			return true
		}
	}
	return false
}

// tableMatches is similar to buildPlan below and MatchTable in vreplication/table_plan_builder.go.
func tableMatches(table sqlparser.TableName, dbname string, filter *binlogdatapb.Filter) bool {
	if table.Qualifier.NotEmpty() && table.Qualifier.String() != dbname {
		return false
	}
	return ruleMatches(table.Name.String(), filter)
}

func buildPlan(env *vtenv.Environment, ti *Table, vschema *localVSchema, filter *binlogdatapb.Filter) (*Plan, error) {
	for _, rule := range filter.Rules {
		switch {
		case strings.HasPrefix(rule.Match, "/"):
			expr := strings.Trim(rule.Match, "/")
			result, err := regexp.MatchString(expr, ti.Name)
			if err != nil {
				return nil, err
			}
			if !result {
				continue
			}
			return buildREPlan(env, ti, vschema, rule.Filter)
		case rule.Match == ti.Name:
			return buildTablePlan(env, ti, vschema, rule.Filter)
		}
	}
	return nil, nil
}

// buildREPlan handles cases where Match has a regular expression.
// If so, the Filter can be an empty string or a keyrange, like "-80".
func buildREPlan(env *vtenv.Environment, ti *Table, vschema *localVSchema, filter string) (*Plan, error) {
	plan := &Plan{
		env:   env,
		Table: ti,
	}
	plan.ColExprs = make([]ColExpr, len(ti.Fields))
	for i, col := range ti.Fields {
		plan.ColExprs[i].ColNum = i
		plan.ColExprs[i].Field = col
	}
	if filter == "" {
		return plan, nil
	}

	// We need to additionally set VindexColumn, Vindex and KeyRange
	// based on the Primary Vindex of the table.
	cv, err := vschema.FindColVindex(ti.Name)
	if err != nil {
		return nil, err
	}
	whereFilter := Filter{
		Opcode: VindexMatch,
		Vindex: cv.Vindex,
	}
	whereFilter.VindexColumns, err = buildVindexColumns(plan.Table, cv.Columns)
	if err != nil {
		return nil, err
	}

	// Parse keyrange.
	keyranges, err := key.ParseShardingSpec(filter)
	if err != nil {
		return nil, err
	}
	if len(keyranges) != 1 {
		return nil, fmt.Errorf("error parsing keyrange: %v", filter)
	}
	whereFilter.KeyRange = keyranges[0]
	plan.Filters = append(plan.Filters, whereFilter)
	return plan, nil
}

// BuildTablePlan handles cases where a specific table name is specified.
// The filter must be a select statement.
func buildTablePlan(env *vtenv.Environment, ti *Table, vschema *localVSchema, query string) (*Plan, error) {
	sel, fromTable, err := analyzeSelect(query, env.Parser())
	if err != nil {
		log.Error("failed to analyze select", slog.Any("error", err))
		return nil, err
	}
	if fromTable.String() != ti.Name {
		log.Error("unsupported: select expression table does not match the table entry name",
			slog.String("table", ti.Name),
			slog.String("select_table", sqlparser.String(fromTable)),
		)
		return nil, fmt.Errorf("unsupported: select expression table %v does not match the table entry name %s", sqlparser.String(fromTable), ti.Name)
	}

	plan := &Plan{
		Table: ti,
		env:   env,
	}
	if err := plan.analyzeWhere(vschema, sel.Where); err != nil {
		log.Error("failed to analyze where clause", slog.Any("error", err))
		return nil, err
	}
	if err := plan.analyzeExprs(vschema, sel.GetColumns()); err != nil {
		log.Error("failed to analyze select expressions", slog.Any("error", err))
		return nil, err
	}

	return plan, nil
}

func analyzeSelect(query string, parser *sqlparser.Parser) (sel *sqlparser.Select, fromTable sqlparser.IdentifierCS, err error) {
	statement, err := parser.Parse(query)
	if err != nil {
		return nil, fromTable, err
	}
	sel, ok := statement.(*sqlparser.Select)
	if !ok {
		return nil, fromTable, fmt.Errorf("unsupported: %v", sqlparser.String(statement))
	}
	if len(sel.From) == 0 {
		return nil, fromTable, fmt.Errorf("unsupported select from dual: %v", sqlparser.String(sel))
	}
	if len(sel.From) > 1 {
		return nil, fromTable, fmt.Errorf("unsupported: %v", sqlparser.String(sel))
	}
	node, ok := sel.From[0].(*sqlparser.AliasedTableExpr)
	if !ok {
		return nil, fromTable, fmt.Errorf("unsupported: %v", sqlparser.String(sel))
	}
	fromTable = sqlparser.GetTableName(node.Expr)
	if fromTable.IsEmpty() {
		return nil, fromTable, fmt.Errorf("unsupported: %v", sqlparser.String(sel))
	}
	return sel, fromTable, nil
}

// isConvertColumnUsingUTF8 returns 'true' when given column needs to be converted as UTF8
// while read from source table
func (plan *Plan) isConvertColumnUsingUTF8(columnName string) bool {
	if plan.convertUsingUTF8Columns == nil {
		return false
	}
	return plan.convertUsingUTF8Columns[columnName]
}

// setConvertColumnUsingUTF8 marks given column as needs to be converted as UTF8
// while read from source table
func (plan *Plan) setConvertColumnUsingUTF8(columnName string) {
	if plan.convertUsingUTF8Columns == nil {
		plan.convertUsingUTF8Columns = map[string]bool{}
	}
	plan.convertUsingUTF8Columns[columnName] = true
}

// buildConvertTZ checks a convert_tz call from a filter's select list and
// returns the call that the row streamer writes into its copy query in its
// place. The filter comes from the client, and the copy query runs with the
// privileges of the filtered user, so any other argument, such as a subquery or
// load_file(), would let the client read data the filter does not cover. The
// call is therefore accepted only in the form VDiff generates: the column it is
// aliased as, converted between two time zones given as string literals.
func buildConvertTZ(funcExpr *sqlparser.FuncExpr, column string) (*sqlparser.FuncExpr, error) {
	unsupported := fmt.Errorf("unsupported convert_tz: %v; only convert_tz(<column>, '<time zone>', '<time zone>') as <column> is supported", sqlparser.String(funcExpr))
	if len(funcExpr.Exprs) != 3 || !funcExpr.Qualifier.IsEmpty() {
		return nil, unsupported
	}
	colName, ok := funcExpr.Exprs[0].(*sqlparser.ColName)
	if !ok || !colName.Qualifier.IsEmpty() || !colName.Name.EqualString(column) {
		return nil, unsupported
	}
	timeZones := make([]sqlparser.Expr, 2)
	for i, expr := range funcExpr.Exprs[1:] {
		literal, ok := expr.(*sqlparser.Literal)
		if !ok || literal.Type != sqlparser.StrVal || !isTimeZoneName(literal.Val) {
			return nil, unsupported
		}
		timeZones[i] = sqlparser.NewStrLiteral(literal.Val)
	}
	return sqlparser.NewFuncExpr("convert_tz", sqlparser.NewColName(column), timeZones[0], timeZones[1]), nil
}

// isTimeZoneName reports whether tz can be a time zone that convert_tz accepts:
// an offset such as +05:30, or a named zone such as UTC or America/New_York.
// Limiting it to those characters keeps it from needing any escaping in the
// copy query, whatever the server's sql_mode.
func isTimeZoneName(tz string) bool {
	if tz == "" {
		return false
	}
	for _, c := range tz {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '+', c == '-', c == ':', c == '/', c == '_', c == '.':
		default:
			return false
		}
	}
	return true
}

// setColumnFuncExpr sets the function expression for the column, which
// can then be used when building the streamer's query.
func (plan *Plan) setColumnFuncExpr(columnName string, funcExpr *sqlparser.FuncExpr) {
	if plan.columnFuncExprs == nil {
		plan.columnFuncExprs = map[string]*sqlparser.FuncExpr{}
	}
	plan.columnFuncExprs[columnName] = funcExpr
}

// getColumnFuncExpr returns a function expression if the column needs
// one when building the streamer's query.
func (plan *Plan) getColumnFuncExpr(columnName string) *sqlparser.FuncExpr {
	if plan.columnFuncExprs == nil {
		return nil
	}
	if val, ok := plan.columnFuncExprs[columnName]; ok {
		return val
	}
	return nil
}

func (plan *Plan) appendTupleFilter(values sqlparser.ValTuple, opcode Opcode, colnum int) error {
	pv, err := evalengine.Translate(values, &evalengine.Config{
		Collation:   plan.env.CollationEnv().DefaultConnectionCharset(),
		Environment: plan.env,
	})
	if err != nil {
		return err
	}
	env := evalengine.EmptyExpressionEnv(plan.env)
	resolved, err := env.Evaluate(pv)
	if err != nil {
		return err
	}
	plan.Filters = append(plan.Filters, Filter{
		Opcode: opcode,
		ColNum: colnum,
		Values: resolved.TupleValues(),
	})
	return nil
}

func (plan *Plan) getEvalResultForLiteral(expr sqlparser.Expr) (*evalengine.EvalResult, error) {
	literalExpr, ok := expr.(*sqlparser.Literal)
	if !ok {
		return nil, fmt.Errorf("unexpected: %v", sqlparser.String(expr))
	}
	pv, err := evalengine.Translate(literalExpr, &evalengine.Config{
		Collation:   plan.env.CollationEnv().DefaultConnectionCharset(),
		Environment: plan.env,
	})
	if err != nil {
		return nil, err
	}
	env := evalengine.EmptyExpressionEnv(plan.env)
	resolved, err := env.Evaluate(pv)
	return &resolved, err
}

func (plan *Plan) analyzeWhere(vschema *localVSchema, where *sqlparser.Where) error {
	if where == nil {
		return nil
	}
	// Only a series of AND expressions are supported.
	exprs := splitAndExpression(nil, where.Expr)
	for _, expr := range exprs {
		switch expr := expr.(type) {
		case *sqlparser.ComparisonExpr:
			opcode, err := getOpcode(expr)
			if err != nil {
				return err
			}
			qualifiedName, ok := expr.Left.(*sqlparser.ColName)
			if !ok {
				return fmt.Errorf("unexpected: %v", sqlparser.String(expr))
			}
			if !qualifiedName.Qualifier.IsEmpty() {
				return fmt.Errorf("unsupported qualifier for column: %v", sqlparser.String(qualifiedName))
			}
			colnum, err := findColumn(plan.Table, qualifiedName.Name)
			if err != nil {
				return err
			}
			// The Right Expr is typically expected to be a Literal value,
			// except for the IN operator, where a Tuple value is expected.
			// Handle the IN operator case first.
			if opcode == In {
				values, ok := expr.Right.(sqlparser.ValTuple)
				if !ok {
					return fmt.Errorf("unexpected: %v", sqlparser.String(expr))
				}
				err := plan.appendTupleFilter(values, opcode, colnum)
				if err != nil {
					return err
				}
				// Add it to the expressions that get pushed down to mysqld.
				plan.whereExprsToPushDown = append(plan.whereExprsToPushDown, expr)
				continue
			}
			resolved, err := plan.getEvalResultForLiteral(expr.Right)
			if err != nil {
				return err
			}
			plan.Filters = append(plan.Filters, Filter{
				Opcode: opcode,
				ColNum: colnum,
				Value:  resolved.Value(plan.env.CollationEnv().DefaultConnectionCharset()),
			})
			// Add it to the expressions that get pushed down to mysqld.
			plan.whereExprsToPushDown = append(plan.whereExprsToPushDown, expr)
		case *sqlparser.FuncExpr:
			// We cannot filter binlog events in VStreamer using MySQL functions so
			// we only allow the in_keyrange() function, which is VStreamer specific.
			if !expr.Name.EqualString("in_keyrange") {
				return fmt.Errorf("unsupported constraint: %v", sqlparser.String(expr))
			}
			if err := plan.analyzeInKeyRange(vschema, expr.Exprs); err != nil {
				return err
			}
		case *sqlparser.IsExpr:
			qualifiedName, ok := expr.Left.(*sqlparser.ColName)
			if !ok {
				return fmt.Errorf("unexpected: %v", sqlparser.String(expr))
			}
			if !qualifiedName.Qualifier.IsEmpty() {
				return fmt.Errorf("unsupported qualifier for column: %v", sqlparser.String(qualifiedName))
			}
			colnum, err := findColumn(plan.Table, qualifiedName.Name)
			if err != nil {
				return err
			}
			switch expr.Right {
			case sqlparser.IsNullOp:
				plan.Filters = append(plan.Filters, Filter{
					Opcode: IsNull,
					ColNum: colnum,
				})
			case sqlparser.IsNotNullOp:
				plan.Filters = append(plan.Filters, Filter{
					Opcode: IsNotNull,
					ColNum: colnum,
				})
			default:
				return fmt.Errorf("unsupported constraint: %v", sqlparser.String(expr))
			}
			// Add it to the expressions that get pushed down to mysqld.
			plan.whereExprsToPushDown = append(plan.whereExprsToPushDown, expr)
		case *sqlparser.BetweenExpr:
			qualifiedName, ok := expr.Left.(*sqlparser.ColName)
			if !ok {
				return fmt.Errorf("unexpected: %v", sqlparser.String(expr))
			}
			if !qualifiedName.Qualifier.IsEmpty() {
				return fmt.Errorf("unsupported qualifier for column: %v", sqlparser.String(qualifiedName))
			}
			colnum, err := findColumn(plan.Table, qualifiedName.Name)
			if err != nil {
				return err
			}
			fromResolved, err := plan.getEvalResultForLiteral(expr.From)
			if err != nil {
				return err
			}
			toResolved, err := plan.getEvalResultForLiteral(expr.To)
			if err != nil {
				return err
			}

			if !expr.IsBetween {
				// `x NOT BETWEEN a AND b` means: `x < a OR x > b`
				// Also, since we do not have OR implemented yet,
				// NOT BETWEEN needs to be handled separately.
				plan.Filters = append(plan.Filters, Filter{
					Opcode: NotBetween,
					ColNum: colnum,
					Values: []sqltypes.Value{
						fromResolved.Value(plan.env.CollationEnv().DefaultConnectionCharset()),
						toResolved.Value(plan.env.CollationEnv().DefaultConnectionCharset()),
					},
				})
				// Add it to the expressions that get pushed down to mysqld.
				plan.whereExprsToPushDown = append(plan.whereExprsToPushDown, expr)
				continue
			}

			// `x BETWEEN a AND b` means: `x >= a AND x <= b`
			plan.Filters = append(plan.Filters, Filter{
				Opcode: GreaterThanEqual,
				ColNum: colnum,
				Value:  fromResolved.Value(plan.env.CollationEnv().DefaultConnectionCharset()),
			}, Filter{
				Opcode: LessThanEqual,
				ColNum: colnum,
				Value:  toResolved.Value(plan.env.CollationEnv().DefaultConnectionCharset()),
			})
			// Add it to the expressions that get pushed down to mysqld.
			plan.whereExprsToPushDown = append(plan.whereExprsToPushDown, expr)
		default:
			return fmt.Errorf("unsupported constraint: %v", sqlparser.String(expr))
		}
	}
	return nil
}

// splitAndExpression breaks up the Expr into AND-separated conditions
// and appends them to filters, which can be shuffled and recombined
// as needed.
func splitAndExpression(filters []sqlparser.Expr, node sqlparser.Expr) []sqlparser.Expr {
	if node == nil {
		return filters
	}
	switch node := node.(type) {
	case *sqlparser.AndExpr:
		filters = splitAndExpression(filters, node.Left)
		return splitAndExpression(filters, node.Right)
	}
	return append(filters, node)
}

func (plan *Plan) analyzeExprs(vschema *localVSchema, selExprs []sqlparser.SelectExpr) error {
	if _, ok := selExprs[0].(*sqlparser.StarExpr); !ok {
		for _, expr := range selExprs {
			cExpr, err := plan.analyzeExpr(vschema, expr)
			if err != nil {
				return err
			}
			plan.ColExprs = append(plan.ColExprs, cExpr)
		}
	} else {
		if len(selExprs) != 1 {
			return fmt.Errorf("unsupported: %v", sqlparser.SliceString(selExprs))
		}
		plan.ColExprs = make([]ColExpr, len(plan.Table.Fields))
		for i, col := range plan.Table.Fields {
			plan.ColExprs[i].ColNum = i
			plan.ColExprs[i].Field = col
		}
	}
	return nil
}

func (plan *Plan) analyzeExpr(vschema *localVSchema, selExpr sqlparser.SelectExpr) (cExpr ColExpr, err error) {
	aliased, ok := selExpr.(*sqlparser.AliasedExpr)
	if !ok {
		return ColExpr{}, fmt.Errorf("unsupported: %v", sqlparser.String(selExpr))
	}
	switch inner := aliased.Expr.(type) {
	case *sqlparser.ColName:
		if !inner.Qualifier.IsEmpty() {
			return ColExpr{}, fmt.Errorf("unsupported qualifier for column: %v", sqlparser.String(inner))
		}
		colnum, err := findColumn(plan.Table, inner.Name)
		if err != nil {
			return ColExpr{}, err
		}
		return ColExpr{
			ColNum: colnum,
			Field:  plan.Table.Fields[colnum],
		}, nil
	case sqlparser.AggrFunc:
		if inner.AggrName() != "keyspace_id" {
			return ColExpr{}, fmt.Errorf("unsupported function: %v", sqlparser.String(inner))
		}
		if len(inner.GetArgs()) != 0 {
			return ColExpr{}, fmt.Errorf("unexpected: %v", sqlparser.String(inner))
		}
		cv, err := vschema.FindColVindex(plan.Table.Name)
		if err != nil {
			return ColExpr{}, err
		}
		vindexColumns, err := buildVindexColumns(plan.Table, cv.Columns)
		if err != nil {
			return ColExpr{}, err
		}
		return ColExpr{
			Field: &querypb.Field{
				Name:    "keyspace_id",
				Type:    sqltypes.VarBinary,
				Charset: collations.CollationBinaryID,
				Flags:   uint32(querypb.MySqlFlag_BINARY_FLAG),
			},
			Vindex:        cv.Vindex,
			VindexColumns: vindexColumns,
		}, nil
	case *sqlparser.FuncExpr:
		switch inner.Name.Lowered() {
		case "keyspace_id":
			// This function is used internally to route queries and records properly
			// in sharded keyspaces using vindexes.
			if len(inner.Exprs) != 0 {
				return ColExpr{}, fmt.Errorf("unexpected: %v", sqlparser.String(inner))
			}
			cv, err := vschema.FindColVindex(plan.Table.Name)
			if err != nil {
				return ColExpr{}, err
			}
			vindexColumns, err := buildVindexColumns(plan.Table, cv.Columns)
			if err != nil {
				return ColExpr{}, err
			}
			return ColExpr{
				Field: &querypb.Field{
					Name:    "keyspace_id",
					Type:    sqltypes.VarBinary,
					Charset: collations.CollationBinaryID,
					Flags:   uint32(querypb.MySqlFlag_BINARY_FLAG),
				},
				Vindex:        cv.Vindex,
				VindexColumns: vindexColumns,
			}, nil
		case "convert_tz":
			// This function is used when transforming datetime
			// values between the source and target.
			colnum, err := findColumn(plan.Table, aliased.As)
			if err != nil {
				return ColExpr{}, err
			}
			field := plan.Table.Fields[colnum]
			funcExpr, err := buildConvertTZ(inner, field.Name)
			if err != nil {
				return ColExpr{}, err
			}
			plan.setColumnFuncExpr(field.Name, funcExpr)
			return ColExpr{
				ColNum: colnum,
				Field:  field,
			}, nil
		default:
			return ColExpr{}, fmt.Errorf("unsupported function: %v", sqlparser.String(inner))
		}
	case *sqlparser.Literal:
		// allow only intval 1
		if inner.Type != sqlparser.IntVal {
			return ColExpr{}, errors.New("only integer literals are supported")
		}
		num, err := strconv.ParseInt(string(inner.Val), 0, 64)
		if err != nil {
			return ColExpr{}, err
		}
		if num != 1 {
			return ColExpr{}, errors.New("only the integer literal 1 is supported")
		}
		return ColExpr{
			Field: &querypb.Field{
				Name:    "1",
				Type:    querypb.Type_INT64,
				Charset: collations.CollationBinaryID,
				Flags:   uint32(querypb.MySqlFlag_NOT_NULL_FLAG | querypb.MySqlFlag_NUM_FLAG),
			},
			ColNum:     -1,
			FixedValue: sqltypes.NewInt64(num),
		}, nil
	case *sqlparser.ConvertUsingExpr:
		// Here we find the actual column name in the convert, in case
		// this is a column rename and the AS is the new column.
		// For example, in convert(c1 using utf8mb4) as c2, we want to find
		// c1, because c1 exists in the current table whereas c2 is the renamed column
		// in the desired table.
		var colName sqlparser.IdentifierCI
		err := sqlparser.Walk(func(node sqlparser.SQLNode) (kontinue bool, err error) {
			switch node := node.(type) {
			case *sqlparser.ColName:
				if !node.Qualifier.IsEmpty() {
					return false, fmt.Errorf("unsupported qualifier for column: %v", sqlparser.String(node))
				}
				colName = node.Name
			}
			return true, nil
		}, aliased.Expr)
		if err != nil {
			return ColExpr{}, fmt.Errorf("failed to find column name for convert using expression: %v, %v", sqlparser.String(aliased.Expr), err)
		}
		colnum, err := findColumn(plan.Table, colName)
		if err != nil {
			return ColExpr{}, err
		}
		field := plan.Table.Fields[colnum]
		plan.setConvertColumnUsingUTF8(field.Name)
		return ColExpr{
			ColNum: colnum,
			Field:  field,
		}, nil
	default:
		log.Info("Unsupported expression", slog.String("expression", sqlparser.String(inner)))
		return ColExpr{}, fmt.Errorf("unsupported: %v", sqlparser.String(aliased.Expr))
	}
}

// analyzeInKeyRange allows the following constructs: "in_keyrange('-80')",
// "in_keyrange(col, 'hash', '-80')", "in_keyrange(col, 'local_vindex', '-80')", or
// "in_keyrange(col, 'ks.external_vindex', '-80')".
func (plan *Plan) analyzeInKeyRange(vschema *localVSchema, exprs []sqlparser.Expr) error {
	var colnames []sqlparser.IdentifierCI
	var krExpr sqlparser.Expr
	whereFilter := Filter{
		Opcode: VindexMatch,
	}
	switch {
	case len(exprs) == 1:
		cv, err := vschema.FindColVindex(plan.Table.Name)
		if err != nil {
			return err
		}
		colnames = cv.Columns
		whereFilter.Vindex = cv.Vindex
		krExpr = exprs[0]
	case len(exprs) >= 3:
		for _, expr := range exprs[:len(exprs)-2] {
			qualifiedName, ok := expr.(*sqlparser.ColName)
			if !ok {
				return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG] unexpected: %T %s", expr, sqlparser.String(expr))
			}
			if !qualifiedName.Qualifier.IsEmpty() {
				return vterrors.Errorf(vtrpcpb.Code_UNIMPLEMENTED, "unsupported qualifier for column: %v", sqlparser.String(qualifiedName))
			}
			colnames = append(colnames, qualifiedName.Name)
		}

		vtype, err := selString(exprs[len(exprs)-2])
		if err != nil {
			return err
		}
		whereFilter.Vindex, err = vschema.FindOrCreateVindex(vtype)
		if err != nil {
			return err
		}
		if !whereFilter.Vindex.IsUnique() {
			return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "vindex must be Unique to be used for VReplication: %s", vtype)
		}

		krExpr = exprs[len(exprs)-1]
	default:
		return vterrors.Errorf(vtrpcpb.Code_INTERNAL, "[BUG] unexpected in_keyrange parameters: %v", sqlparser.SliceString(exprs))
	}
	var err error
	whereFilter.VindexColumns, err = buildVindexColumns(plan.Table, colnames)
	if err != nil {
		return err
	}
	kr, err := selString(krExpr)
	if err != nil {
		return err
	}
	keyranges, err := key.ParseShardingSpec(kr)
	if err != nil {
		return err
	}
	if len(keyranges) != 1 {
		return fmt.Errorf("unexpected in_keyrange parameter: %v", sqlparser.String(krExpr))
	}
	whereFilter.KeyRange = keyranges[0]
	plan.Filters = append(plan.Filters, whereFilter)
	return nil
}

func selString(expr sqlparser.Expr) (string, error) {
	val, ok := expr.(*sqlparser.Literal)
	if !ok {
		return "", fmt.Errorf("unsupported: %v", sqlparser.String(expr))
	}
	return val.Val, nil
}

// buildVindexColumns builds the list of column numbers of the table
// that will be the input to the vindex function.
func buildVindexColumns(ti *Table, colnames []sqlparser.IdentifierCI) ([]int, error) {
	vindexColumns := make([]int, 0, len(colnames))
	for _, colname := range colnames {
		colnum, err := findColumn(ti, colname)
		if err != nil {
			return nil, err
		}
		vindexColumns = append(vindexColumns, colnum)
	}
	return vindexColumns, nil
}

func findColumn(ti *Table, name sqlparser.IdentifierCI) (int, error) {
	for i, col := range ti.Fields {
		if name.EqualString(col.Name) {
			return i, nil
		}
	}
	// Let's see if the Table only has TableMap event names and if so return a different error.
	for _, col := range ti.Fields {
		if !strings.HasPrefix(col.Name, "@") {
			return 0, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "column %s not found in table %s", sqlparser.String(name), ti.Name)
		}
	}
	return 0, vterrors.Errorf(vtrpcpb.Code_FAILED_PRECONDITION, "cannot use column names in vstream filter as the current table schema for table %s is not compatible with the current event for this table in the stream", ti.Name)
}
