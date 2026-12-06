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

package vindexes

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"sort"
	"strings"
	"time"

	"vitess.io/vitess/go/json2"
	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqlescape"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/sqlparser"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
)

// TabletTypeSuffix maps the tablet type to its suffix string.
var TabletTypeSuffix = map[topodatapb.TabletType]string{
	0: "@unknown",
	1: "@primary",
	2: "@replica",
	3: "@rdonly",
	4: "@spare",
	5: "@experimental",
	6: "@backup",
	7: "@restore",
	8: "@drained",
}

// The following constants represent table types.
const (
	TypeTable     = ""
	TypeSequence  = "sequence"
	TypeReference = "reference"
)

// VSchema represents the denormalized version of SrvVSchema,
// used for building routing plans.
type VSchema struct {
	MirrorRules  map[string]*MirrorRule  `json:"mirror_rules"`
	RoutingRules map[string]*RoutingRule `json:"routing_rules"`

	// ViewRoutingRules stores routing rules for views.
	ViewRoutingRules map[string]*ViewRoutingRule `json:"view_routing_rules"`

	// globalTables contains the name of all tables in all keyspaces. If the
	// table is uniquely named, the value will be the qualified Table object
	// with the keyspace where this table exists. If multiple keyspaces have a
	// table with the same name, the value will be a `nil`.
	globalTables         map[string]Table
	uniqueVindexes       map[string]Vindex
	Keyspaces            map[string]*KeyspaceSchema `json:"keyspaces"`
	ShardRoutingRules    map[string]string          `json:"shard_routing_rules"`
	KeyspaceRoutingRules map[string]string          `json:"keyspace_routing_rules"`

	// ExternalKeyspaceRoutes maps fromKeyspace[@tabletType] to a structured
	// route on a mounted peer Vitess cluster (never mixing peer keyspaces into
	// local Keyspaces or globalTables).
	ExternalKeyspaceRoutes map[string]topo.KeyspaceRoute `json:"external_keyspace_routes,omitempty"`

	// ExternalKeyspaces holds live peer keyspace schemas keyed by
	// externalCluster -> keyspaceName, populated by VSchemaManager from peer
	// SrvVSchema watches.
	ExternalKeyspaces map[string]map[string]*KeyspaceSchema `json:"-"`

	// created is the time when the VSchema object was created. Used to detect if a cached
	// copy of the vschema is stale.
	created time.Time
}

// MirrorRule represents one mirror rule.
type MirrorRule struct {
	Error   error
	Percent float32    `json:"percent,omitempty"`
	Table   *BaseTable `json:"table,omitempty"`
}

// MarshalJSON returns a JSON representation of MirrorRule.
func (mr *MirrorRule) MarshalJSON() ([]byte, error) {
	if mr.Error != nil {
		return json.Marshal(mr.Error.Error())
	}
	return json.Marshal(struct {
		Percent float32
		Table   *BaseTable
	}{
		Percent: mr.Percent,
		Table:   mr.Table,
	})
}

// RoutingRule represents one routing rule.
type RoutingRule struct {
	Tables []*BaseTable
	Error  error
}

// MarshalJSON returns a JSON representation of RoutingRule.
func (rr *RoutingRule) MarshalJSON() ([]byte, error) {
	if rr.Error != nil {
		return json.Marshal(rr.Error.Error())
	}
	tables := make([]string, 0, len(rr.Tables))
	for _, t := range rr.Tables {
		tables = append(tables, t.String())
	}

	return json.Marshal(tables)
}

// ViewRoutingRule represents a routing rule for a view.
type ViewRoutingRule struct {
	// TargetKeyspace is the keyspace where the target view resides.
	TargetKeyspace string

	// TargetViewName is the name of the view to route to.
	TargetViewName string
}

// MarshalJSON returns a JSON representation of ViewRoutingRule.
func (vrr *ViewRoutingRule) MarshalJSON() ([]byte, error) {
	return json.Marshal(vrr.TargetKeyspace + "." + vrr.TargetViewName)
}

// View represents a view in VSchema.
type View struct {
	Name      string
	Keyspace  *Keyspace
	Statement sqlparser.TableStatement
}

// BaseTable represents a table in VSchema.
type BaseTable struct {
	Type                    string                 `json:"type,omitempty"`
	Name                    sqlparser.IdentifierCS `json:"name"`
	Keyspace                *Keyspace              `json:"-"`
	ColumnVindexes          []*ColumnVindex        `json:"column_vindexes,omitempty"`
	Ordered                 []*ColumnVindex        `json:"ordered,omitempty"`
	Owned                   []*ColumnVindex        `json:"owned,omitempty"`
	AutoIncrement           *AutoIncrement         `json:"auto_increment,omitempty"`
	Columns                 []Column               `json:"columns,omitempty"`
	Pinned                  []byte                 `json:"pinned,omitempty"`
	ColumnListAuthoritative bool                   `json:"column_list_authoritative,omitempty"`
	// ReferencedBy is an inverse mapping of tables in other keyspaces that
	// reference this table via Source.
	//
	// This is useful in route-planning for quickly selecting the optimal route
	// when JOIN-ing a reference table to a sharded table.
	ReferencedBy map[string]*BaseTable `json:"-"`
	// Source is a keyspace-qualified table name that points to the source of a
	// reference table. Only applicable for tables with Type set to "reference".
	Source *Source `json:"source,omitempty"`

	ChildForeignKeys  []ChildFKInfo  `json:"child_foreign_keys,omitempty"`
	ParentForeignKeys []ParentFKInfo `json:"parent_foreign_keys,omitempty"`

	// index can be columns or expression.
	// For Primary key, functional indexes are not allowed, therefore it will only be columns.
	// MySQL error message: ERROR 3756 (HY000): The primary key cannot be a functional index
	PrimaryKey sqlparser.Columns  `json:"primary_key,omitempty"`
	UniqueKeys [][]sqlparser.Expr `json:"unique_keys,omitempty"`
}

// GetTableName gets the sqlparser.TableName for the vindex Table.
func (t *BaseTable) GetTableName() sqlparser.TableName {
	return sqlparser.NewTableNameWithQualifier(t.Name.String(), t.Keyspace.Name)
}

// Keyspace contains the keyspace info for each Table.
type Keyspace struct {
	Name    string
	Sharded bool

	// ExternalCluster names the mounted peer cluster when this Keyspace belongs
	// to an external Vitess cluster; empty for the local cluster.
	ExternalCluster string `json:",omitempty"`
}

// ColumnVindex contains the index info for each index of a table.
type ColumnVindex struct {
	Columns  []sqlparser.IdentifierCI `json:"columns"`
	Type     string                   `json:"type"`
	Name     string                   `json:"name"`
	Owned    bool                     `json:"owned,omitempty"`
	Vindex   Vindex                   `json:"vindex"`
	isUnique bool
	cost     int
	partial  bool
	backfill bool
}

// TableInfo contains column and foreign key info for a table.
type TableInfo struct {
	Columns     []Column
	ForeignKeys []*sqlparser.ForeignKeyDefinition
	Indexes     []*sqlparser.IndexDefinition
}

// IsUnique is used to tell whether the ColumnVindex
// will return a unique shard value or not when queried with
// the given column list
func (c *ColumnVindex) IsUnique() bool {
	return c.isUnique
}

// Cost represents the cost associated with using the
// ColumnVindex
func (c *ColumnVindex) Cost() int {
	return c.cost
}

// IsPartialVindex is used to let planner and engine know that this is a composite vindex missing one or more columns
func (c *ColumnVindex) IsPartialVindex() bool {
	return c.partial
}

// IsBackfilling returns true if the vindex is in the process of backfilling the rows.
func (c *ColumnVindex) IsBackfilling() bool {
	return c.backfill
}

// Column describes a column.
type Column struct {
	Name          sqlparser.IdentifierCI `json:"name"`
	Type          querypb.Type           `json:"type"`
	CollationName string                 `json:"collation_name"`
	Default       sqlparser.Expr         `json:"default,omitempty"`

	// Invisible marks this as a column that will not be automatically included in `*` projections
	Invisible bool  `json:"invisible,omitempty"`
	Size      int32 `json:"size,omitempty"`
	Scale     int32 `json:"scale,omitempty"`
	Nullable  bool  `json:"nullable,omitempty"`
	// Values contains the list of values for enum and set types.
	Values []string `json:"values,omitempty"`
}

// MarshalJSON returns a JSON representation of Column.
func (col *Column) MarshalJSON() ([]byte, error) {
	cj := struct {
		Name      string   `json:"name"`
		Type      string   `json:"type,omitempty"`
		Invisible bool     `json:"invisible,omitempty"`
		Default   string   `json:"default,omitempty"`
		Size      int32    `json:"size,omitempty"`
		Scale     int32    `json:"scale,omitempty"`
		Nullable  bool     `json:"nullable,omitempty"`
		Values    []string `json:"values,omitempty"`
	}{
		Name:      col.Name.String(),
		Type:      querypb.Type_name[int32(col.Type)],
		Invisible: col.Invisible,
		Size:      col.Size,
		Scale:     col.Scale,
		Nullable:  col.Nullable,
		Values:    col.Values,
	}
	if col.Default != nil {
		cj.Default = sqlparser.String(col.Default)
	}
	return json.Marshal(cj)
}

func (col *Column) ToEvalengineType(collationEnv *collations.Environment) evalengine.Type {
	var collation collations.ID
	if sqltypes.IsText(col.Type) {
		collation, _ = collationEnv.LookupID(col.CollationName)
	} else {
		collation = collations.CollationForType(col.Type, collationEnv.DefaultConnectionCharset())
	}
	return evalengine.NewTypeEx(col.Type, collation, col.Nullable, col.Size, col.Scale, new(evalengine.EnumSetValues(col.Values)))
}

// KeyspaceSchema contains the schema(table) for a keyspace.
type KeyspaceSchema struct {
	Keyspace                  *Keyspace
	ForeignKeyMode            vschemapb.Keyspace_ForeignKeyMode
	PreventCrossKeyspaceReads bool
	Tables                    map[string]*BaseTable
	Vindexes                  map[string]Vindex
	Views                     map[string]*View
	Error                     error
	MultiTenantSpec           *vschemapb.MultiTenantSpec

	// These are the UDFs that exist in the schema and are aggregations
	AggregateUDFs []string
}

type ksJSON struct {
	Sharded                   bool                       `json:"sharded,omitempty"`
	ForeignKeyMode            string                     `json:"foreignKeyMode,omitempty"`
	PreventCrossKeyspaceReads bool                       `json:"preventCrossKeyspaceReads,omitempty"`
	Tables                    map[string]*BaseTable      `json:"tables,omitempty"`
	Vindexes                  map[string]Vindex          `json:"vindexes,omitempty"`
	Views                     map[string]string          `json:"views,omitempty"`
	Error                     string                     `json:"error,omitempty"`
	MultiTenantSpec           *vschemapb.MultiTenantSpec `json:"multi_tenant_spec,omitempty"`
}

// findTable looks for the table with the requested tablename in the keyspace.
//
// If no table matching the requested tablename is found, and:
//
//   - constructUnshardedIfNotFound is not requested, than no table is returned.
//   - constructUnshardedIfNotFound is requested, and the keyspace is
//     unsharded, then a *Table representing that table is returned.
func (ks *KeyspaceSchema) findTable(
	tablename string,
	constructUnshardedIfNotFound bool,
) *BaseTable {
	table := ks.Tables[tablename]
	if table != nil {
		return table
	}

	if constructUnshardedIfNotFound && !ks.Keyspace.Sharded {
		return &BaseTable{Name: sqlparser.NewIdentifierCS(tablename), Keyspace: ks.Keyspace}
	}

	return nil
}

// MarshalJSON returns a JSON representation of KeyspaceSchema.
func (ks *KeyspaceSchema) MarshalJSON() ([]byte, error) {
	ksJ := ksJSON{
		Sharded:                   ks.Keyspace.Sharded,
		Tables:                    ks.Tables,
		ForeignKeyMode:            ks.ForeignKeyMode.String(),
		PreventCrossKeyspaceReads: ks.PreventCrossKeyspaceReads,
		Vindexes:                  ks.Vindexes,
		MultiTenantSpec:           ks.MultiTenantSpec,
	}
	if ks.Error != nil {
		ksJ.Error = ks.Error.Error()
	}
	if len(ks.Views) > 0 {
		ksJ.Views = make(map[string]string, len(ks.Views))
	}
	for view, def := range ks.Views {
		ksJ.Views[view] = sqlparser.String(def.Statement)
	}

	return json.Marshal(ksJ)
}

// AutoIncrement contains the auto-inc information for a table.
type AutoIncrement struct {
	Column   sqlparser.IdentifierCI `json:"column"`
	Sequence *BaseTable             `json:"sequence"`
}

type Source struct {
	sqlparser.TableName
}

func (source *Source) String() string {
	buf := sqlparser.NewTrackedBuffer(nil)
	source.Format(buf)
	return buf.String()
}

// BuildVSchema builds a VSchema from a SrvVSchema.
func BuildVSchema(source *vschemapb.SrvVSchema, parser *sqlparser.Parser) (vschema *VSchema) {
	vschema = &VSchema{
		MirrorRules:      make(map[string]*MirrorRule),
		RoutingRules:     make(map[string]*RoutingRule),
		ViewRoutingRules: make(map[string]*ViewRoutingRule),
		globalTables:     make(map[string]Table),
		uniqueVindexes:   make(map[string]Vindex),
		Keyspaces:        make(map[string]*KeyspaceSchema),
		created:          time.Now(),
	}
	buildKeyspaces(source, vschema, parser)
	// buildGlobalTables before buildReferences so that buildReferences can
	// resolve sources which reference global tables.
	buildGlobalTables(source, vschema)
	buildReferences(source, vschema)
	buildRoutingRule(source, vschema, parser)
	buildShardRoutingRule(source, vschema)
	buildKeyspaceRoutingRule(source, vschema)
	buildMirrorRule(source, vschema, parser)
	// Resolve auto-increments after routing rules are built since sequence tables also obey routing rules.
	resolveAutoIncrement(source, vschema, parser)
	return vschema
}

// BuildKeyspaceSchema builds the vschema portion for one keyspace.
// The build ignores sequence references because those dependencies can
// go cross-keyspace.
func BuildKeyspaceSchema(input *vschemapb.Keyspace, keyspace string, parser *sqlparser.Parser) (*KeyspaceSchema, error) {
	if input == nil {
		input = &vschemapb.Keyspace{}
	}
	formal := &vschemapb.SrvVSchema{
		Keyspaces: map[string]*vschemapb.Keyspace{
			keyspace: input,
		},
	}
	vschema := &VSchema{
		globalTables:   make(map[string]Table),
		uniqueVindexes: make(map[string]Vindex),
		Keyspaces:      make(map[string]*KeyspaceSchema),
	}
	buildKeyspaces(formal, vschema, parser)
	err := vschema.Keyspaces[keyspace].Error
	return vschema.Keyspaces[keyspace], err
}

// BuildKeyspace ensures that the keyspace vschema is valid.
// External references (like sequence) are not validated.
func BuildKeyspace(input *vschemapb.Keyspace, parser *sqlparser.Parser) (*KeyspaceSchema, error) {
	return BuildKeyspaceSchema(input, "", parser)
}

func buildKeyspaces(source *vschemapb.SrvVSchema, vschema *VSchema, parser *sqlparser.Parser) {
	for ksname, ks := range source.Keyspaces {
		ksvschema := &KeyspaceSchema{
			Keyspace: &Keyspace{
				Name:    ksname,
				Sharded: ks.Sharded,
			},
			ForeignKeyMode:            replaceUnspecifiedForeignKeyMode(ks.ForeignKeyMode),
			PreventCrossKeyspaceReads: ks.PreventCrossKeyspaceReads,
			Tables:                    make(map[string]*BaseTable),
			Vindexes:                  make(map[string]Vindex),
			MultiTenantSpec:           ks.MultiTenantSpec,
		}
		vschema.Keyspaces[ksname] = ksvschema
		ksvschema.Error = buildTables(ks, vschema, ksvschema, parser)
	}
}

// replaceUnspecifiedForeignKeyMode replaces the default value of the foreign key mode enum with the default we want to keep.
func replaceUnspecifiedForeignKeyMode(fkMode vschemapb.Keyspace_ForeignKeyMode) vschemapb.Keyspace_ForeignKeyMode {
	if fkMode == vschemapb.Keyspace_unspecified {
		return vschemapb.Keyspace_unmanaged
	}
	return fkMode
}

// AddView adds a view to an existing keyspace in the VSchema.
// It's only used from tests.
func (vschema *VSchema) AddView(ksname, viewName, query string, parser *sqlparser.Parser) error {
	ks, ok := vschema.Keyspaces[ksname]
	if !ok {
		return fmt.Errorf("keyspace %s not found in vschema", ksname)
	}
	ast, err := parser.Parse(query)
	if err != nil {
		return err
	}
	selectStmt, ok := ast.(sqlparser.TableStatement)
	if !ok {
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "expected SELECT or UNION query, got %T", ast)
	}
	if ks.Views == nil {
		ks.Views = make(map[string]*View)
	}
	view := &View{
		Name:      viewName,
		Keyspace:  ks.Keyspace,
		Statement: selectStmt,
	}
	ks.Views[viewName] = view
	vschema.addToGlobalTables(view)
	return nil
}

// AddUDF adds a UDF to an existing keyspace in the VSchema.
// It's only used from tests.
func (vschema *VSchema) AddUDF(ksname, udfName string) error {
	ks, ok := vschema.Keyspaces[ksname]
	if !ok {
		return fmt.Errorf("keyspace %s not found in vschema", ksname)
	}

	ks.AggregateUDFs = append(ks.AggregateUDFs, udfName)
	return nil
}

func buildGlobalTables(source *vschemapb.SrvVSchema, vschema *VSchema) {
	for ksname, ks := range source.Keyspaces {
		ksvschema := vschema.Keyspaces[ksname]
		// If the keyspace requires explicit routing, don't include any of
		// its tables in global tables.
		if ks.RequireExplicitRouting {
			continue
		}
		buildKeyspaceGlobalTables(vschema, ksvschema)
	}
}

// AddAdditionalGlobalTables adds unique tables from unsharded keyspaces to the global tables.
// It is expected to be called from the schema tracking code. Note that this is called after `BuildVSchema`
// which means that the global tables are already populated with the tables from the sharded keyspaces and from
// unsharded keyspaces which have tables specified in associated vschemas.
func AddAdditionalGlobalTables(source *vschemapb.SrvVSchema, vschema *VSchema) {
	newTables := make(map[string]Table)

	// Collect valid uniquely named tables from unsharded keyspaces.
	for ksname, ks := range source.Keyspaces {
		ksvschema := vschema.Keyspaces[ksname]
		// Ignore keyspaces marked for explicit routing.
		if ks.RequireExplicitRouting {
			continue
		}
		// Views does not require routing, so this can be added to global tables
		// for sharded keyspace as well
		for tname, table := range ksvschema.Views {
			// Ignore tables already global (i.e. if specified in the vschema of an unsharded keyspace) or ambiguous.
			if _, found := vschema.globalTables[tname]; found {
				continue
			}
			_, ok := newTables[tname]
			if ok {
				newTables[tname] = nil
				continue
			}
			table.Keyspace = ksvschema.Keyspace
			newTables[tname] = table
		}
		// Sharded tables needs vindex information, adding to global table will not help.
		if ks.Sharded {
			continue
		}
		for tname, table := range ksvschema.Tables {
			// Ignore tables already global (i.e. if specified in the vschema of an unsharded keyspace) or ambiguous.
			if _, found := vschema.globalTables[tname]; !found {
				_, ok := newTables[tname]
				if !ok {
					table.Keyspace = ksvschema.Keyspace
					newTables[tname] = table
				} else {
					newTables[tname] = nil
				}
			}
		}
	}

	// Mark new tables found just once as globally routable, rest as ambiguous.
	maps.Copy(vschema.globalTables, newTables)
}

func buildKeyspaceGlobalTables(vschema *VSchema, ksvschema *KeyspaceSchema) {
	for tname, t := range ksvschema.Tables {
		if gt, ok := vschema.globalTables[tname]; ok {
			// There is already an entry table stored in global tables
			// with this name.
			if gt == nil {
				// Table name is already marked ambiguous, nothing to do.
				continue
			}
			// Special handling for reference tables which specify their source.
			if t.Type == TypeReference && t.Source != nil {
				// If the reference table points to the already stored
				// global table, there is no ambiguity.
				if t.Source.Qualifier.IsEmpty() || t.Source.Qualifier.String() == gt.GetKeyspace().Name {
					continue
				}
			}
			// Otherwise, mark this table name ambiguous.
			vschema.globalTables[tname] = nil
		} else {
			// Reference tables which define a source with the same name may be
			// globally routable through their source, as long as the source
			// doesn't require explicit routing.
			if t.Type == TypeReference && t.Source != nil && t.Source.Name.String() == t.Name.String() {
				continue
			}

			vschema.globalTables[tname] = t
		}
	}
}

func buildReferences(source *vschemapb.SrvVSchema, vschema *VSchema) {
	for ksname := range source.Keyspaces {
		ksvschema := vschema.Keyspaces[ksname]
		if err := buildKeyspaceReferences(vschema, ksvschema); err != nil && ksvschema.Error == nil {
			ksvschema.Error = err
		}
	}
}

func buildKeyspaceReferences(vschema *VSchema, ksvschema *KeyspaceSchema) error {
	keyspace := ksvschema.Keyspace
	for tname, t := range ksvschema.Tables {
		source := t.Source

		if t.Type != TypeReference || source == nil {
			continue
		}

		sourceKsname := source.Qualifier.String()
		sourceTname := source.Name.String()

		// Prohibit self-references.
		if sourceKsname == keyspace.Name {
			return vterrors.Errorf(
				vtrpcpb.Code_UNIMPLEMENTED,
				"source %q may not reference a table in the same keyspace as table: %s",
				source,
				tname,
			)
		}

		// Verify the reference source can be resolved.
		sourceT, err := vschema.findTable(
			sourceKsname,
			sourceTname,
			false, /* constructTableIfNotFound */
		)
		// Rephrase errors to be more helpful in the context of VSchema linting.
		if err != nil {
			if vterrors.Code(err) != vtrpcpb.Code_NOT_FOUND || vterrors.ErrState(err) != vterrors.BadDb {
				return err
			}
			return vterrors.Errorf(
				vtrpcpb.Code_NOT_FOUND,
				"source %q references a non-existent keyspace %q",
				source,
				sourceKsname,
			)
		}
		if sourceT == nil {
			return vterrors.Errorf(
				vtrpcpb.Code_NOT_FOUND,
				"source %q references a table %q that is not present in the VSchema of keyspace %q",
				source,
				sourceTname,
				sourceKsname,
			)
		}

		// Validate source table types.
		if sourceT.Type != "" && sourceT.Type != TypeReference {
			return vterrors.Errorf(
				vtrpcpb.Code_UNIMPLEMENTED,
				"source %q may not reference a table of type %q: %s",
				source,
				sourceT.Type,
				tname,
			)
		}

		// Update inverse reference table map.
		if ot := sourceT.getReferenceInKeyspace(keyspace.Name); ot != nil {
			names := []string{ot.Name.String(), tname}
			sort.Strings(names)
			return vterrors.Errorf(
				vtrpcpb.Code_UNIMPLEMENTED,
				"source %q may not be referenced more than once per keyspace: %s, %s",
				source,
				names[0],
				names[1],
			)
		}
		sourceT.addReferenceInKeyspace(keyspace.Name, t)

		// Forbid reference chains. This is not necessarily a technical
		// limitation. If people want this, in theory it should be possible as
		// long as reference chains are not circular.
		if sourceT.Source != nil {
			chain := fmt.Sprintf("%s => %s => %s", tname, sourceT, sourceT.Source)

			return vterrors.Errorf(
				vtrpcpb.Code_UNIMPLEMENTED,
				"reference chaining is not allowed %s: %s",
				chain,
				tname,
			)
		}
	}

	return nil
}

func buildTables(ks *vschemapb.Keyspace, vschema *VSchema, ksvschema *KeyspaceSchema, parser *sqlparser.Parser) error {
	keyspace := ksvschema.Keyspace
	for vname, vindexInfo := range ks.Vindexes {
		vindex, err := CreateVindex(vindexInfo.Type, vname, vindexInfo.Params)
		if err != nil {
			return err
		}

		// If the keyspace requires explicit routing, don't include its indexes
		// in global routing.
		if !ks.RequireExplicitRouting {
			if _, ok := vschema.uniqueVindexes[vname]; ok {
				vschema.uniqueVindexes[vname] = nil
			} else {
				vschema.uniqueVindexes[vname] = vindex
			}
		}
		ksvschema.Vindexes[vname] = vindex
	}
	for tname, table := range ks.Tables {
		t := &BaseTable{
			Name:                    sqlparser.NewIdentifierCS(tname),
			Keyspace:                keyspace,
			ColumnListAuthoritative: table.ColumnListAuthoritative,
		}
		switch table.Type {
		case "":
			t.Type = table.Type
		case TypeReference:
			if table.Source != "" {
				tableName, err := parseTable(table.Source)
				if err != nil {
					return vterrors.Errorf(
						vtrpcpb.Code_INVALID_ARGUMENT,
						"invalid source %q for reference table: %s; %v",
						table.Source,
						tname,
						err,
					)
				}
				t.Source = &Source{TableName: tableName}
			}
			t.Type = table.Type
		case TypeSequence:
			if keyspace.Sharded && table.Pinned == "" {
				return vterrors.Errorf(
					vtrpcpb.Code_FAILED_PRECONDITION,
					"sequence table has to be in an unsharded keyspace or must be pinned: %s",
					tname,
				)
			}
			t.Type = table.Type
		default:
			return vterrors.Errorf(
				vtrpcpb.Code_NOT_FOUND,
				"unidentified table type %s",
				table.Type,
			)
		}
		if table.Pinned != "" {
			decoded, err := hex.DecodeString(table.Pinned)
			if err != nil {
				return vterrors.Errorf(
					vtrpcpb.Code_INVALID_ARGUMENT,
					"could not decode the keyspace id for pin: %v",
					err,
				)
			}
			t.Pinned = decoded
		}

		// If keyspace is sharded, then any table that's not a reference or pinned must have vindexes.
		if keyspace.Sharded && t.Type != TypeReference && table.Pinned == "" && len(table.ColumnVindexes) == 0 {
			return vterrors.Errorf(
				vtrpcpb.Code_NOT_FOUND,
				"missing primary col vindex for table: %s",
				tname,
			)
		}

		// Initialize Columns.
		colNames := make(map[string]bool)
		for _, col := range table.Columns {
			name := sqlparser.NewIdentifierCI(col.Name)
			if colNames[name.Lowered()] {
				return vterrors.Errorf(
					vtrpcpb.Code_INVALID_ARGUMENT,
					"duplicate column name '%v' for table: %s",
					name,
					tname,
				)
			}
			var colDefault sqlparser.Expr
			if col.Default != "" {
				var err error
				colDefault, err = parser.ParseExpr(col.Default)
				if err != nil {
					return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT,
						"could not parse the '%s' column's default expression '%s' for table '%s'", col.Name, col.Default, tname)
				}
			}
			nullable := true
			if col.Nullable != nil {
				nullable = *col.Nullable
			}
			colNames[name.Lowered()] = true
			t.Columns = append(t.Columns, Column{
				Name:          name,
				Type:          col.Type,
				CollationName: col.CollationName,
				Default:       colDefault,
				Invisible:     col.Invisible,
				Size:          col.Size,
				Scale:         col.Scale,
				Nullable:      nullable,
				Values:        col.Values,
			})
		}

		// Initialize ColumnVindexes.
		for i, ind := range table.ColumnVindexes {
			vindexInfo, ok := ks.Vindexes[ind.Name]
			if !ok {
				return vterrors.Errorf(
					vtrpcpb.Code_NOT_FOUND,
					"vindex %s not found for table %s",
					ind.Name,
					tname,
				)
			}
			vindex := ksvschema.Vindexes[ind.Name]
			owned := false
			if _, ok := vindex.(Lookup); ok && vindexInfo.Owner == tname {
				owned = true
			}
			var columns []sqlparser.IdentifierCI
			if ind.Column != "" {
				if len(ind.Columns) > 0 {
					return vterrors.Errorf(
						vtrpcpb.Code_INVALID_ARGUMENT,
						"can't use column and columns at the same time in vindex (%s) and table (%s)",
						ind.Name,
						tname,
					)
				}
				columns = []sqlparser.IdentifierCI{sqlparser.NewIdentifierCI(ind.Column)}
			} else {
				if len(ind.Columns) == 0 {
					return vterrors.Errorf(
						vtrpcpb.Code_INVALID_ARGUMENT,
						"must specify at least one column for vindex (%s) and table (%s)",
						ind.Name,
						tname,
					)
				}
				for _, indCol := range ind.Columns {
					columns = append(columns, sqlparser.NewIdentifierCI(indCol))
				}
			}
			backfill := false
			if lkpBackfill, ok := vindex.(LookupBackfill); ok {
				backfill = lkpBackfill.IsBackfilling()
			}
			columnVindex := &ColumnVindex{
				Columns:  columns,
				Type:     vindexInfo.Type,
				Name:     ind.Name,
				Owned:    owned,
				Vindex:   vindex,
				isUnique: vindex.IsUnique(),
				cost:     vindex.Cost(),
				backfill: backfill,
			}
			if i == 0 {
				// Perform Primary vindex check.
				if !columnVindex.Vindex.IsUnique() {
					return vterrors.Errorf(
						vtrpcpb.Code_INVALID_ARGUMENT,
						"primary vindex %s is not Unique for table %s",
						ind.Name,
						tname,
					)
				}
				if owned {
					return vterrors.Errorf(
						vtrpcpb.Code_INVALID_ARGUMENT,
						"primary vindex %s cannot be owned for table %s",
						ind.Name,
						tname,
					)
				}
			}
			t.ColumnVindexes = append(t.ColumnVindexes, columnVindex)
			if owned {
				if setter, ok := vindex.(WantOwnerInfo); ok {
					if err := setter.SetOwnerInfo(keyspace.Name, tname, columns); err != nil {
						return err
					}
				}
				t.Owned = append(t.Owned, columnVindex)
			}

			mcv, isMultiColumn := vindex.(MultiColumn)
			if !isMultiColumn {
				continue
			}
			if i != 0 {
				return vterrors.Errorf(
					vtrpcpb.Code_UNIMPLEMENTED,
					"multi-column vindex %s should be a primary vindex for table %s",
					ind.Name,
					tname,
				)
			}
			if !mcv.PartialVindex() {
				// Partial column selection not allowed.
				// Do not create subset column vindex.
				continue
			}
			cost := vindex.Cost()
			for i := len(columns) - 1; i > 0; i-- {
				columnSubset := columns[:i]
				cost++
				columnVindex = &ColumnVindex{
					Columns:  columnSubset,
					Type:     vindexInfo.Type,
					Name:     ind.Name,
					Owned:    owned,
					Vindex:   vindex,
					cost:     cost,
					partial:  true,
					backfill: backfill,
				}
				t.ColumnVindexes = append(t.ColumnVindexes, columnVindex)
			}
		}
		t.Ordered = colVindexSorted(t.ColumnVindexes)

		// Add the table to the map entries.
		ksvschema.Tables[tname] = t
	}

	return nil
}

// addToGlobalTables adds a table to the global tables map if unique otherwise marks it as ambiguous.
func (vschema *VSchema) addToGlobalTables(t Table) {
	tname := t.GetName()
	if _, ok := vschema.globalTables[tname]; ok {
		vschema.globalTables[tname] = nil
	} else {
		vschema.globalTables[tname] = t
	}
}

func resolveAutoIncrement(source *vschemapb.SrvVSchema, vschema *VSchema, parser *sqlparser.Parser) {
	for ksname, ks := range source.Keyspaces {
		ksvschema := vschema.Keyspaces[ksname]
		for tname, table := range ks.Tables {
			t := ksvschema.Tables[tname]
			if t == nil || table.AutoIncrement == nil {
				continue
			}
			seqks, seqtab, err := parser.ParseTable(table.AutoIncrement.Sequence)
			var seq *BaseTable
			if err == nil {
				// Ensure that sequence tables also obey routing rules.
				seq, err = vschema.FindRoutedTable(seqks, seqtab, topodatapb.TabletType_PRIMARY)
				if seq == nil && err == nil {
					err = vterrors.Errorf(vtrpcpb.Code_NOT_FOUND, "table %s not found", seqtab)
				}
			}
			if err != nil {
				// Better to remove the table than to leave it partially initialized.
				delete(ksvschema.Tables, tname)
				delete(vschema.globalTables, tname)
				ksvschema.Error = vterrors.Errorf(
					vtrpcpb.Code_NOT_FOUND,
					"cannot resolve sequence %s: %s",
					table.AutoIncrement.Sequence,
					err.Error(),
				)

				continue
			}
			t.AutoIncrement = &AutoIncrement{
				Column:   sqlparser.NewIdentifierCI(table.AutoIncrement.Column),
				Sequence: seq,
			}
		}
	}
}

// expects table name of the form <keyspace>.<tablename>
func escapeQualifiedTable(qualifiedTableName string) (string, error) {
	keyspace, tableName, err := extractTableParts(qualifiedTableName, false /* allowUnqualified */)
	if err != nil {
		return "", err
	}
	// unescape() first in case an already escaped string was passed
	keyspace, err = sqlescape.EnsureEscaped(keyspace)
	if err != nil {
		return "", err
	}
	tableName, err = sqlescape.EnsureEscaped(tableName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s.%s", keyspace, tableName), nil
}

func extractTableParts(tableName string, allowUnqualified bool) (string, string, error) {
	errMsgFormat := "invalid table name: '%s', it must be of the "
	if allowUnqualified {
		errMsgFormat = errMsgFormat + "unqualified form <table_name> or the "
	}
	errMsgFormat = errMsgFormat + "qualified form <keyspace_name>.<table_name> (dots are not allowed in either name)"

	// It's possible to have a database or table name with a dot in it, but
	// that's not otherwise supported within vitess today
	arr := strings.Split(tableName, ".")
	switch len(arr) {
	case 1:
		if allowUnqualified {
			return "", arr[0], nil
		}
	case 2:
		return arr[0], arr[1], nil
	}
	// Using fmt.Errorf instead of vterrors here because this error is always wrapped in vterrors.
	return "", "", fmt.Errorf(errMsgFormat, tableName)
}

func parseTable(tableName string) (sqlparser.TableName, error) {
	keyspace, tableName, err := extractTableParts(tableName, true /* allowUnqualified */)
	if err != nil {
		return sqlparser.TableName{}, err
	}
	return sqlparser.TableName{
		Qualifier: sqlparser.NewIdentifierCS(keyspace),
		Name:      sqlparser.NewIdentifierCS(tableName),
	}, nil
}

func buildRoutingRule(source *vschemapb.SrvVSchema, vschema *VSchema, parser *sqlparser.Parser) {
	var err error
	if source.RoutingRules == nil {
		return
	}
outer:
	for _, rule := range source.RoutingRules.Rules {
		rr := &RoutingRule{}
		if len(rule.ToTables) > 1 {
			vschema.RoutingRules[rule.FromTable] = &RoutingRule{
				Error: vterrors.Errorf(
					vtrpcpb.Code_INVALID_ARGUMENT,
					"table %v has more than one target: %v",
					rule.FromTable,
					rule.ToTables,
				),
			}
			continue
		}
		for _, toTable := range rule.ToTables {
			// Check both routing rules and view routing rules for duplicates,
			// since a prior rule may have been stored in either map.
			_, inRouting := vschema.RoutingRules[rule.FromTable]
			_, inViewRouting := vschema.ViewRoutingRules[rule.FromTable]

			// If the rule already exists in either map, record a duplicate error
			// in RoutingRules and clean up any view routing entry.
			if inRouting || inViewRouting {
				vschema.RoutingRules[rule.FromTable] = &RoutingRule{
					Error: vterrors.Errorf(
						vtrpcpb.Code_ALREADY_EXISTS,
						"duplicate rule for entry %s",
						rule.FromTable,
					),
				}
				delete(vschema.ViewRoutingRules, rule.FromTable)
				continue outer
			}

			// we need to backtick the keyspace and table name before calling ParseTable
			toTable, err = escapeQualifiedTable(toTable)
			if err != nil {
				vschema.RoutingRules[rule.FromTable] = &RoutingRule{
					Error: vterrors.New(
						vtrpcpb.Code_INVALID_ARGUMENT,
						err.Error(),
					),
				}
				continue outer
			}

			toKeyspace, toTableName, err := parser.ParseTable(toTable)
			if err != nil {
				vschema.RoutingRules[rule.FromTable] = &RoutingRule{
					Error: err,
				}
				continue outer
			}
			if toKeyspace == "" {
				vschema.RoutingRules[rule.FromTable] = &RoutingRule{
					Error: vterrors.Errorf(
						vtrpcpb.Code_INVALID_ARGUMENT,
						"table %s must be qualified",
						toTable,
					),
				}
				continue outer
			}

			// Check for views first. We do this first because FindTable may return a virtual table for
			// unsharded keyspaces even if the table doesn't exist in the vschema. By checking for views
			// first, we ensure that routing rules targeting views are correctly identified, rather than
			// assuming the reference is a table.
			if vschema.FindView(toKeyspace, toTableName) != nil {
				vschema.ViewRoutingRules[rule.FromTable] = &ViewRoutingRule{
					TargetKeyspace: toKeyspace,
					TargetViewName: toTableName,
				}

				continue outer
			}

			t, err := vschema.FindTable(toKeyspace, toTableName)
			if err != nil {
				vschema.RoutingRules[rule.FromTable] = &RoutingRule{
					Error: err,
				}
				continue outer
			}
			rr.Tables = append(rr.Tables, t)
		}
		vschema.RoutingRules[rule.FromTable] = rr
	}
}

func buildShardRoutingRule(source *vschemapb.SrvVSchema, vschema *VSchema) {
	if source.ShardRoutingRules == nil || len(source.ShardRoutingRules.Rules) == 0 {
		return
	}
	vschema.ShardRoutingRules = make(map[string]string)
	for _, rule := range source.ShardRoutingRules.Rules {
		vschema.ShardRoutingRules[getShardRoutingRulesKey(rule.FromKeyspace, rule.Shard)] = rule.ToKeyspace
	}
}

// RebuildRoutingRules rebuilds the routing rules.
func RebuildRoutingRules(source *vschemapb.SrvVSchema, vschema *VSchema, parser *sqlparser.Parser) {
	vschema.RoutingRules = make(map[string]*RoutingRule)
	vschema.ViewRoutingRules = make(map[string]*ViewRoutingRule)
	buildRoutingRule(source, vschema, parser)
}

func buildKeyspaceRoutingRule(source *vschemapb.SrvVSchema, vschema *VSchema) {
	vschema.KeyspaceRoutingRules = nil
	vschema.ExternalKeyspaceRoutes = nil
	sourceRules := source.GetKeyspaceRoutingRules().GetRules()
	if len(sourceRules) == 0 {
		return
	}
	rulesMap := make(map[string]string, len(sourceRules))
	extMap := make(map[string]topo.KeyspaceRoute)
	for _, rr := range sourceRules {
		if rr.ToExternalCluster != "" {
			extMap[rr.FromKeyspace] = topo.KeyspaceRoute{
				Keyspace:        rr.ToKeyspace,
				ExternalCluster: rr.ToExternalCluster,
			}
		} else {
			rulesMap[rr.FromKeyspace] = rr.ToKeyspace
		}
	}
	if len(rulesMap) > 0 {
		vschema.KeyspaceRoutingRules = rulesMap
	}
	if len(extMap) > 0 {
		vschema.ExternalKeyspaceRoutes = extMap
	}
}

// SetCreated overrides the creation timestamp of vschema so non-routing updates
// (such as PeerVSchemaUpdate or schema-tracker Rebuild) do not advance the local
// SrvVSchema timestamp observed by waitForNewerVSchema during cutover retries.
func (vschema *VSchema) SetCreated(t time.Time) {
	vschema.created = t
}

// SetExternalKeyspaceSchemas builds and attaches live KeyspaceSchemas from
// connected peer clusters without polluting local Keyspaces or globalTables.
// It uses BuildVSchema per peer cluster so AutoIncrement sequences and reference
// tables are resolved properly on the peer side.
func (vschema *VSchema) SetExternalKeyspaceSchemas(peerSrvVSchemas map[string]*vschemapb.SrvVSchema, parser *sqlparser.Parser) {
	if len(peerSrvVSchemas) == 0 {
		vschema.ExternalKeyspaces = nil
		return
	}
	ext := make(map[string]map[string]*KeyspaceSchema, len(peerSrvVSchemas))
	for cluster, peerSrv := range peerSrvVSchemas {
		if peerSrv == nil || len(peerSrv.Keyspaces) == 0 {
			continue
		}
		peerVS := BuildVSchema(peerSrv, parser)
		ksMap := make(map[string]*KeyspaceSchema, len(peerVS.Keyspaces))
		for ksName, kss := range peerVS.Keyspaces {
			if kss != nil && kss.Keyspace != nil {
				kss.Keyspace.ExternalCluster = cluster
			}
			ksMap[ksName] = kss
		}
		ext[cluster] = ksMap
	}
	vschema.ExternalKeyspaces = ext
}

func buildMirrorRule(source *vschemapb.SrvVSchema, vschema *VSchema, parser *sqlparser.Parser) {
	if source.MirrorRules == nil {
		return
	}

	// Used to validate no mirror chains exist.
	fromTableKeyspaces := make(map[string]string)
	toKeyspaces := make(map[string]struct{})

	for _, rule := range source.MirrorRules.Rules {
		toTable := rule.ToTable

		//
		// Forbid duplicate FromTables expressions.
		//

		if _, ok := vschema.MirrorRules[rule.FromTable]; ok {
			vschema.MirrorRules[rule.FromTable] = &MirrorRule{
				Error: vterrors.Errorf(
					vtrpcpb.Code_ALREADY_EXISTS,
					"from table: duplicate rule for entry '%s'",
					rule.FromTable,
				),
			}
			continue
		}

		//
		// Parse and validate FromTable.
		//

		// Separate tablet-type from rest of FromTable.
		fromTableParts := strings.Split(rule.FromTable, "@")
		if len(fromTableParts) == 0 {
			vschema.MirrorRules[rule.FromTable] = &MirrorRule{
				Error: vterrors.Errorf(
					vtrpcpb.Code_INVALID_ARGUMENT,
					"from table: invalid table name: '%s'",
					rule.FromTable,
				),
			}
		}

		// Escape and parse the FromTable, without table-type specifier.
		fromTable, err := escapeQualifiedTable(fromTableParts[0])
		if err != nil {
			vschema.MirrorRules[rule.FromTable] = &MirrorRule{
				Error: vterrors.Errorf(
					vtrpcpb.Code_INVALID_ARGUMENT,
					"from table: %s",
					err.Error(),
				),
			}
			continue
		}
		fromKeyspace, fromTableName, err := parser.ParseTable(fromTable)
		if err != nil {
			vschema.MirrorRules[rule.FromTable] = &MirrorRule{
				Error: vterrors.Errorf(
					vtrpcpb.Code_INVALID_ARGUMENT,
					"from table: invalid table name: '%s'",
					err.Error(),
				),
			}
			continue
		}

		// Find the from table.
		_, err = vschema.FindTable(fromKeyspace, fromTableName)
		if err != nil {
			vschema.MirrorRules[rule.FromTable] = &MirrorRule{
				Error: vterrors.Errorf(
					vtrpcpb.Code_INVALID_ARGUMENT,
					"from table: %s",
					err.Error(),
				),
			}
			continue
		}

		// Validate the table-type, if specified.
		if len(fromTableParts) > 1 {
			fromTabletTypeSuffix := "@" + strings.Join(fromTableParts[1:], "")
			var ok bool
			for _, tabletTypeSuffix := range TabletTypeSuffix {
				if tabletTypeSuffix == fromTabletTypeSuffix {
					ok = true
					break
				}
			}
			if !ok {
				vschema.MirrorRules[rule.FromTable] = &MirrorRule{
					Error: vterrors.Errorf(
						vtrpcpb.Code_INVALID_ARGUMENT,
						"from table: invalid tablet type: '%s'",
						rule.FromTable,
					),
				}
				continue
			}
		}

		//
		// Parse and validate ToTable.
		//

		// Forbid tablet-type specifier.
		toTableParts := strings.Split(toTable, "@")
		if len(toTableParts) != 1 || toTableParts[0] == "@" {
			vschema.MirrorRules[rule.FromTable] = &MirrorRule{
				Error: vterrors.Errorf(
					vtrpcpb.Code_INVALID_ARGUMENT,
					"to table: tablet type may not be specified: '%s'",
					rule.ToTable,
				),
			}
			continue
		}

		// Escape and parse the table.
		toTable, err = escapeQualifiedTable(toTable)
		if err != nil {
			vschema.MirrorRules[rule.FromTable] = &MirrorRule{
				Error: vterrors.Errorf(
					vtrpcpb.Code_INVALID_ARGUMENT,
					"to table: %s",
					err.Error(),
				),
			}
			continue
		}
		toKeyspace, toTableName, err := parser.ParseTable(toTable)
		if err != nil {
			vschema.MirrorRules[rule.FromTable] = &MirrorRule{
				Error: vterrors.Errorf(
					vtrpcpb.Code_INVALID_ARGUMENT,
					"to table: invalid table name: '%s'",
					rule.ToTable,
				),
			}
			continue
		}

		// Forbid self-mirroring.
		if fromKeyspace == toKeyspace {
			vschema.MirrorRules[rule.FromTable] = &MirrorRule{
				Error: vterrors.Errorf(
					vtrpcpb.Code_INVALID_ARGUMENT,
					"to table: cannot reside in same keyspace as from table",
				),
			}
			continue
		}

		//
		// Find table in VSchema.
		//

		t, err := vschema.FindTable(toKeyspace, toTableName)
		if err != nil {
			vschema.MirrorRules[rule.FromTable] = &MirrorRule{
				Error: vterrors.Errorf(
					vtrpcpb.Code_INVALID_ARGUMENT,
					"to table: %s",
					err.Error(),
				),
			}
			continue
		}

		//
		// Return non-error mirror rule.
		//

		vschema.MirrorRules[rule.FromTable] = &MirrorRule{
			Table:   t,
			Percent: rule.Percent,
		}

		//
		// Save some info for validating no mirror chains exist
		//

		fromTableKeyspaces[rule.FromTable] = fromKeyspace
		toKeyspaces[toKeyspace] = struct{}{}
	}

	// Forbid mirror chains. Keyspaces which are the target of a mirror rule
	// may not be the source of another.
	for fromTable, rule := range vschema.MirrorRules {
		if rule.Error != nil {
			continue
		}
		fromKeyspace, ok := fromTableKeyspaces[fromTable]
		if !ok {
			rule.Error = vterrors.Errorf(
				vtrpcpb.Code_INTERNAL,
				"[BUG] from table: failed to determine keyspace",
			)
			continue
		}
		if _, ok := toKeyspaces[fromKeyspace]; ok {
			rule.Error = vterrors.Errorf(
				vtrpcpb.Code_INVALID_ARGUMENT,
				"mirror chaining is not allowed",
			)
		}
	}
}

// FindTable returns a pointer to the Table. If a keyspace is specified, only tables
// from that keyspace are searched. If the specified keyspace is unsharded
// and no tables matched, it's considered valid: FindTable will construct a table
// of that name and return it. If no keyspace is specified, then a table is returned
// only if its name is unique across all keyspaces. If there is only one
// keyspace in the vschema, and it's unsharded, then all table requests are considered
// valid and belonging to that keyspace.
// FindTable bypasses routing rules and returns at most one table.
func (vschema *VSchema) FindTable(keyspace, tablename string) (*BaseTable, error) {
	table, err := vschema.findTable(
		keyspace,
		tablename,
		true, /* constructUnshardedIfNotFound */
	)

	if table != nil || err != nil {
		return table, err
	}

	return nil, vterrors.NewErrorf(
		vtrpcpb.Code_NOT_FOUND,
		vterrors.UnknownTable,
		"table %s not found",
		tablename,
	)
}

// findGlobalTable looks for a table that is uniquely named across all
// keyspaces.
//
// If multiple tables with the requested tablename are found, an error
// indicating this ambiguity is returned.
//
// If no table matching requested table name is found, and:
//
//   - constructUnshardedIfNotFound is not requested, than no table is returned.
//   - constructUnshardedIfNotFound is requested, and there is only one keyspace,
//     and that keyspace is unsharded, then a BaseTable representing that table is
//     returned.
func (vschema *VSchema) findGlobalTable(
	tablename string,
	constructUnshardedIfNotFound bool,
) (Table, error) {
	table, ok := vschema.globalTables[tablename]
	if table != nil {
		return table, nil
	}

	if len(vschema.Keyspaces) == 1 {
		for _, ks := range vschema.Keyspaces {
			table := ks.findTable(tablename, constructUnshardedIfNotFound)
			return table, nil
		}
	}

	if ok {
		return nil, vterrors.Errorf(
			vtrpcpb.Code_FAILED_PRECONDITION,
			"ambiguous table reference: %s",
			tablename,
		)
	}

	return nil, nil
}

// findTable looks for a keyspace matching the provided keyspace, and then
// looks for a table in that keyspace using the provided tablename.
//
// If the requested keyspace is "", then (*VSchema).findGlobalTable is used to
// find a global table.
//
// Otherwise:
//
//   - If no matching keyspace is found, an error is returned.
//   - If a matching keyspace is found, (*Keyspace).findTable is used to find a
//     matching table.
//
// constructUnshardedIfNotFound is passed to (*VSchema).findGlobalTable or
// (*Keyspace).findTable, and is used to construct a *Table representing a
// table present in an unsharded keyspace but not defined in the vschema.
func (vschema *VSchema) findTable(
	keyspace,
	tablename string,
	constructUnshardedIfNotFound bool,
) (*BaseTable, error) {
	if keyspace == "" {
		tbl, err := vschema.findGlobalTable(tablename, constructUnshardedIfNotFound)
		if err != nil || tbl == nil {
			return nil, err
		}
		if tbl.IsBaseTable() {
			return tbl.(*BaseTable), nil
		}
		return nil, vterrors.VT13001(fmt.Sprintf("found view `%s`.`%s`, expecting table", tbl.GetKeyspace().Name, tablename))
	}
	ks, ok := vschema.Keyspaces[keyspace]
	if !ok {
		return nil, vterrors.VT05003(keyspace)
	}
	table := ks.findTable(tablename, constructUnshardedIfNotFound)
	return table, nil
}

func (vschema *VSchema) FirstKeyspace() *Keyspace {
	var first string
	for ksname := range vschema.Keyspaces {
		if first == "" || first > ksname {
			first = ksname
		}
	}
	ks := vschema.Keyspaces[first]

	return ks.Keyspace
}

// FindKeyspaceRoute returns the structured destination (local or external
// cluster) for keyspace and tabletType after applying KeyspaceRoutingRules.
func (vschema *VSchema) FindKeyspaceRoute(keyspace string, tabletType topodatapb.TabletType) topo.KeyspaceRoute {
	if keyspace == "" || (len(vschema.KeyspaceRoutingRules) == 0 && len(vschema.ExternalKeyspaceRoutes) == 0) {
		return topo.KeyspaceRoute{Keyspace: keyspace}
	}
	tabletTypeSuffix := TabletTypeSuffix[tabletType]
	if tabletTypeSuffix == "@primary" {
		tabletTypeSuffix = ""
	}
	if ext, ok := vschema.ExternalKeyspaceRoutes[keyspace+tabletTypeSuffix]; ok {
		return ext
	}
	if local, ok := vschema.KeyspaceRoutingRules[keyspace+tabletTypeSuffix]; ok {
		return topo.KeyspaceRoute{Keyspace: local}
	}
	if tabletTypeSuffix != "" {
		if ext, ok := vschema.ExternalKeyspaceRoutes[keyspace]; ok {
			return ext
		}
		if local, ok := vschema.KeyspaceRoutingRules[keyspace]; ok {
			return topo.KeyspaceRoute{Keyspace: local}
		}
	}
	return topo.KeyspaceRoute{Keyspace: keyspace}
}

// ResolveClusterForKeyspace maps a keyspace name seen during shard resolution
// to its (externalCluster, targetKeyspace) pair.
func (vschema *VSchema) ResolveClusterForKeyspace(keyspace string, tabletType topodatapb.TabletType) (cluster, targetKeyspace string) {
	route := vschema.FindKeyspaceRoute(keyspace, tabletType)
	if route.IsExternal() {
		return route.ExternalCluster, route.Keyspace
	}
	// If keyspace is already the renamed target keyspace of an active external
	// route (sourceKs != targetKs), resolve to that peer cluster when no local
	// keyspace with that name exists. Match tabletType strictly so @replica or
	// @rdonly rules never hijack PRIMARY writes, and iterate keys in sorted order
	// for deterministic routing.
	if _, isLocal := vschema.Keyspaces[keyspace]; !isLocal && len(vschema.ExternalKeyspaceRoutes) > 0 {
		tabletTypeSuffix := TabletTypeSuffix[tabletType]
		if tabletTypeSuffix == "@primary" {
			tabletTypeSuffix = ""
		}
		keys := make([]string, 0, len(vschema.ExternalKeyspaceRoutes))
		for from := range vschema.ExternalKeyspaceRoutes {
			keys = append(keys, from)
		}
		sort.Strings(keys)

		if tabletTypeSuffix != "" {
			for _, from := range keys {
				ext := vschema.ExternalKeyspaceRoutes[from]
				if ext.Keyspace == keyspace && strings.HasSuffix(from, tabletTypeSuffix) {
					return ext.ExternalCluster, ext.Keyspace
				}
			}
		}
		for _, from := range keys {
			ext := vschema.ExternalKeyspaceRoutes[from]
			if ext.Keyspace == keyspace && !strings.Contains(from, "@") {
				return ext.ExternalCluster, ext.Keyspace
			}
		}
	}
	return "", route.Keyspace
}

// FindExternalKeyspaceSchema returns the live KeyspaceSchema for a keyspace on
// a mounted peer cluster, or nil if the peer VSchema has not been loaded yet.
// Returning nil prevents planning a sharded peer keyspace as a fake unsharded
// placeholder during vtgate startup or peer reconnection.
func (vschema *VSchema) FindExternalKeyspaceSchema(cluster, keyspace string) *KeyspaceSchema {
	if clusterMap, ok := vschema.ExternalKeyspaces[cluster]; ok {
		if ks, ok := clusterMap[keyspace]; ok {
			return ks
		}
	}
	return nil
}

func (vschema *VSchema) findExternalTable(cluster, keyspace, tablename string) (*BaseTable, error) {
	kss := vschema.FindExternalKeyspaceSchema(cluster, keyspace)
	if kss == nil {
		return nil, vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE,
			"external cluster %q VSchema for keyspace %q is not loaded yet", cluster, keyspace)
	}
	if kss.Error != nil {
		return nil, kss.Error
	}
	if tbl, ok := kss.Tables[tablename]; ok {
		return tbl, nil
	}
	if !kss.Keyspace.Sharded {
		return &BaseTable{
			Name:     sqlparser.NewIdentifierCS(tablename),
			Keyspace: kss.Keyspace,
		}, nil
	}
	return nil, nil
}

// FindRoutedKeyspace returns the effective local keyspace for keyspace and
// tabletType after applying KeyspaceRoutingRules.
func (vschema *VSchema) FindRoutedKeyspace(keyspace string, tabletType topodatapb.TabletType) string {
	return vschema.FindKeyspaceRoute(keyspace, tabletType).Keyspace
}

// findRoutedKeyspace checks if there is a keyspace routing rule for the given keyspace and tablet type.
func (vschema *VSchema) findRoutedKeyspace(keyspace string, tabletType topodatapb.TabletType) string {
	return vschema.FindKeyspaceRoute(keyspace, tabletType).Keyspace
}

// FindRoutedTable finds a table checking the routing rules.
func (vschema *VSchema) FindRoutedTable(keyspace, tablename string, tabletType topodatapb.TabletType) (*BaseTable, error) {
	route := vschema.FindKeyspaceRoute(keyspace, tabletType)
	if route.IsExternal() {
		return vschema.findExternalTable(route.ExternalCluster, route.Keyspace, tablename)
	}
	keyspace = route.Keyspace
	qualified := tablename
	if keyspace != "" {
		qualified = keyspace + "." + tablename
	}
	fqtn := qualified + TabletTypeSuffix[tabletType]
	// First look for a fully qualified table name: keyspace.table@tablet_type.
	// Then look for one without tablet type: keyspace.table.
	for _, name := range []string{fqtn, qualified} {
		rr, ok := vschema.RoutingRules[name]
		if ok {
			if rr.Error != nil {
				return nil, rr.Error
			}
			if len(rr.Tables) == 0 {
				return nil, vterrors.Errorf(
					vtrpcpb.Code_FAILED_PRECONDITION,
					"table %s has been disabled",
					tablename,
				)
			}
			return rr.Tables[0], nil
		}
	}
	tbl, err := vschema.findTable(
		keyspace,
		tablename,
		true, /* constructUnshardedTableIfNotFound */
	)
	if err != nil || tbl == nil || keyspace != "" || tbl.Keyspace == nil {
		return tbl, err
	}
	unqualRoute := vschema.FindKeyspaceRoute(tbl.Keyspace.Name, tabletType)
	if unqualRoute.IsExternal() {
		return vschema.findExternalTable(unqualRoute.ExternalCluster, unqualRoute.Keyspace, tablename)
	}
	if unqualRoute.Keyspace == tbl.Keyspace.Name {
		return tbl, nil
	}
	return vschema.findTable(
		unqualRoute.Keyspace,
		tablename,
		true, /* constructUnshardedTableIfNotFound */
	)
}

// FindTableOrVindex finds a table or a Vindex by name using Find and FindVindex.
func (vschema *VSchema) FindTableOrVindex(keyspace, name string, tabletType topodatapb.TabletType) (*BaseTable, Vindex, error) {
	tables, err := vschema.FindRoutedTable(keyspace, name, tabletType)
	if err != nil {
		return nil, nil, err
	}
	if tables != nil {
		return tables, nil, nil
	}
	v, err := vschema.FindVindex(keyspace, name)
	if err != nil {
		return nil, nil, err
	}
	if v != nil {
		return nil, v, nil
	}
	return nil, nil, NotFoundError{TableName: name}
}

func (vschema *VSchema) FindView(keyspace, name string) sqlparser.TableStatement {
	if keyspace == "" {
		t, err := vschema.findGlobalTable(name, false)
		if err != nil || t == nil || t.IsBaseTable() {
			return nil
		}
		return t.(*View).Statement
	}

	ks := vschema.Keyspaces[keyspace]
	if ks == nil {
		return nil
	}

	view, ok := ks.Views[name]
	if !ok {
		return nil
	}

	// We do this to make sure there is no shared state between uses of this AST
	return sqlparser.CopyOnRewrite(view.Statement, nil, func(cursor *sqlparser.CopyOnWriteCursor) {
		col, ok := cursor.Node().(*sqlparser.ColName)
		if ok {
			cursor.Replace(sqlparser.NewColNameWithQualifier(col.Name.String(), col.Qualifier))
		}
	}, nil).(sqlparser.TableStatement)
}

// FindRoutedView finds a view, checking the view routing rules first. Returns the view's definition
// if found, along with the target view name if a routing rule matched.
func (vschema *VSchema) FindRoutedView(keyspace, viewName string, tabletType topodatapb.TabletType) (sqlparser.TableStatement, *sqlparser.TableName) {
	// Apply keyspace routing rules first.
	keyspace = vschema.findRoutedKeyspace(keyspace, tabletType)

	// Build lookup keys.
	qualified := viewName
	if keyspace != "" {
		qualified = keyspace + "." + viewName
	}
	fqvn := qualified + TabletTypeSuffix[tabletType]

	// Check view routing rules.
	for _, name := range []string{fqvn, qualified} {
		if rr, ok := vschema.ViewRoutingRules[name]; ok {
			routedView := vschema.FindView(rr.TargetKeyspace, rr.TargetViewName)
			routedViewName := sqlparser.NewTableNameWithQualifier(rr.TargetViewName, rr.TargetKeyspace)

			return routedView, &routedViewName
		}
	}

	// No routing rule matched, lookup view normally.
	return vschema.FindView(keyspace, viewName), nil
}

// NotFoundError represents the error where the table name was not found
type NotFoundError struct {
	TableName string
}

func (n NotFoundError) Error() string {
	return fmt.Sprintf("table %s not found", n.TableName)
}

// FindVindex finds a vindex by name. If a keyspace is specified, only vindexes
// from that keyspace are searched. If no kesypace is specified, then a vindex
// is returned only if its name is unique across all keyspaces. The function
// returns an error only if the vindex name is ambiguous.
func (vschema *VSchema) FindVindex(keyspace, name string) (Vindex, error) {
	if keyspace == "" {
		vindex, ok := vschema.uniqueVindexes[name]
		if vindex == nil && ok {
			return nil, vterrors.Errorf(
				vtrpcpb.Code_FAILED_PRECONDITION,
				"ambiguous vindex reference: %s",
				name,
			)
		}
		return vindex, nil
	}
	if route := vschema.FindKeyspaceRoute(keyspace, topodatapb.TabletType_PRIMARY); route.IsExternal() {
		kss := vschema.FindExternalKeyspaceSchema(route.ExternalCluster, route.Keyspace)
		if kss == nil {
			return nil, vterrors.Errorf(vtrpcpb.Code_UNAVAILABLE,
				"external cluster %q VSchema for keyspace %q is not loaded yet", route.ExternalCluster, route.Keyspace)
		}
		return kss.Vindexes[name], nil
	}
	ks, ok := vschema.Keyspaces[keyspace]
	if !ok {
		return nil, vterrors.VT05003(keyspace)
	}
	return ks.Vindexes[name], nil
}

func getShardRoutingRulesKey(keyspace, shard string) string {
	return fmt.Sprintf("%s.%s", keyspace, shard)
}

// FindRoutedShard looks up shard routing rules and returns the target keyspace if applicable
func (vschema *VSchema) FindRoutedShard(keyspace, shard string) (string, error) {
	if len(vschema.ShardRoutingRules) == 0 {
		return keyspace, nil
	}
	if ks, ok := vschema.ShardRoutingRules[getShardRoutingRulesKey(keyspace, shard)]; ok {
		return ks, nil
	}
	return keyspace, nil
}

// GetCreated returns the time when the VSchema was created.
func (vschema *VSchema) GetCreated() time.Time {
	return vschema.created
}

// ResetCreated resets the created time to zero value.
// Used only in tests where vschema protos are compared.
func (vschema *VSchema) ResetCreated() {
	vschema.created = time.Time{}
}

func (vschema *VSchema) GetAggregateUDFs() (udfs []string) {
	seen := make(map[string]bool)
	for _, ks := range vschema.Keyspaces {
		for _, udf := range ks.AggregateUDFs {
			if seen[udf] {
				continue
			}
			seen[udf] = true
			udfs = append(udfs, udf)
		}
	}
	return
}

// FindMirrorRule finds a mirror rule from the keyspace, table name and
// tablet type.
func (vschema *VSchema) FindMirrorRule(keyspace, tablename string, tabletType topodatapb.TabletType) (*MirrorRule, error) {
	qualified := tablename
	if keyspace != "" {
		qualified = keyspace + "." + tablename
	}
	fqtn := qualified + TabletTypeSuffix[tabletType]
	// First look for a fully qualified table name: keyspace.table@tablet_type.
	// Then look for one without tablet type: keyspace.table.
	for _, name := range []string{fqtn, qualified} {
		mr, ok := vschema.MirrorRules[name]
		if ok {
			if mr.Error != nil {
				return nil, mr.Error
			}
			return mr, nil
		}
	}
	return nil, nil
}

// ByCost provides the interface needed for ColumnVindexes to
// be sorted by cost order.
type ByCost []*ColumnVindex

func (bc ByCost) Len() int           { return len(bc) }
func (bc ByCost) Swap(i, j int)      { bc[i], bc[j] = bc[j], bc[i] }
func (bc ByCost) Less(i, j int) bool { return bc[i].Cost() < bc[j].Cost() }

func colVindexSorted(cvs []*ColumnVindex) (sorted []*ColumnVindex) {
	sorted = append(sorted, cvs...)
	sort.Sort(ByCost(sorted))
	return sorted
}

// LoadFormal loads the JSON representation of VSchema from a file.
func LoadFormal(filename string) (*vschemapb.SrvVSchema, error) {
	formal := &vschemapb.SrvVSchema{}
	if filename == "" {
		return formal, nil
	}
	data, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}
	err = json2.UnmarshalPB(data, formal)
	if err != nil {
		return nil, err
	}
	return formal, nil
}

// LoadFormalKeyspace loads the JSON representation of VSchema from a file,
// for a single keyspace.
func LoadFormalKeyspace(filename string) (*vschemapb.Keyspace, error) {
	formal := &vschemapb.Keyspace{}
	if filename == "" {
		return formal, nil
	}
	data, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}
	err = json2.UnmarshalPB(data, formal)
	if err != nil {
		return nil, err
	}
	return formal, nil
}

// ChooseVindexForType chooses the most appropriate vindex type for
// the given SQL data type.
func ChooseVindexForType(typ querypb.Type) (string, error) {
	switch {
	case sqltypes.IsIntegral(typ) || sqltypes.IsBinary(typ):
		return "xxhash", nil
	case sqltypes.IsText(typ):
		return "unicode_loose_xxhash", nil
	}
	return "", vterrors.Errorf(
		vtrpcpb.Code_INVALID_ARGUMENT,
		"type %v is not recommended for a vindex",
		typ,
	)
}

// FindBestColVindex finds the best ColumnVindex for VReplication.
func FindBestColVindex(table *BaseTable) (*ColumnVindex, error) {
	if len(table.ColumnVindexes) == 0 {
		return nil, vterrors.Errorf(
			vtrpcpb.Code_INVALID_ARGUMENT,
			"table %s has no vindex",
			table.Name.String(),
		)
	}
	var result *ColumnVindex
	for _, cv := range table.ColumnVindexes {
		if cv.Vindex.NeedsVCursor() {
			continue
		}
		if !cv.IsUnique() {
			continue
		}
		if result == nil || result.Cost() > cv.Cost() {
			result = cv
		}
	}
	if result == nil {
		return nil, vterrors.Errorf(
			vtrpcpb.Code_NOT_FOUND,
			"could not find a vindex to compute keyspace id for table %v",
			table.Name.String(),
		)
	}
	return result, nil
}

// FindVindexForSharding searches through the given slice
// to find the lowest cost unique vindex
// primary vindex is always unique
// if two have the same cost, use the one that occurs earlier in the definition
// if the final result is too expensive, return nil
func FindVindexForSharding(tableName string, colVindexes []*ColumnVindex) (*ColumnVindex, error) {
	if len(colVindexes) == 0 {
		return nil, vterrors.Errorf(
			vtrpcpb.Code_NOT_FOUND,
			"no vindex definition for table %v",
			tableName,
		)
	}
	result := colVindexes[0]
	for _, colVindex := range colVindexes {
		// Only allow SingleColumn for legacy resharding.
		if _, ok := colVindex.Vindex.(SingleColumn); !ok {
			continue
		}
		if colVindex.Cost() < result.Cost() && colVindex.IsUnique() {
			result = colVindex
		}
	}
	if result.Cost() > 1 || !result.IsUnique() {
		return nil, vterrors.Errorf(
			vtrpcpb.Code_NOT_FOUND,
			"could not find a vindex to use for sharding table %v",
			tableName,
		)
	}
	return result, nil
}

// String prints the (possibly qualified) table name
func (t *BaseTable) String() string {
	res := ""
	if t == nil {
		return res
	}
	if t.Keyspace != nil {
		res = t.Keyspace.Name + "."
	}
	return res + t.Name.String()
}

func (t *BaseTable) addReferenceInKeyspace(keyspace string, table *BaseTable) {
	if t.ReferencedBy == nil {
		t.ReferencedBy = make(map[string]*BaseTable)
	}
	t.ReferencedBy[keyspace] = table
}

func (t *BaseTable) getReferenceInKeyspace(keyspace string) *BaseTable {
	if t.ReferencedBy == nil {
		return nil
	}
	t, ok := t.ReferencedBy[keyspace]
	if !ok {
		return nil
	}
	return t
}

type Table interface {
	IsBaseTable() bool
	GetKeyspace() *Keyspace
	GetName() string
}

func (v *View) IsBaseTable() bool {
	return false
}

func (t *BaseTable) IsBaseTable() bool {
	return true
}

func (v *View) GetKeyspace() *Keyspace {
	return v.Keyspace
}

func (t *BaseTable) GetKeyspace() *Keyspace {
	return t.Keyspace
}

func (v *View) GetName() string {
	return v.Name
}

func (t *BaseTable) GetName() string {
	return t.Name.String()
}
