/*
Copyright 2020 The Vitess Authors.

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

package sysvars

import (
	"slices"
	"strings"
	"sync"

	"vitess.io/vitess/go/mysql/sqlmode"
)

// This information lives here, because it's needed from the vtgate planbuilder, the vtgate engine,
// and the AST rewriter, that happens to live in sqlparser.

// SystemVariable is a system variable that Vitess handles in queries such as:
// select @@sql_mode
// set skip_query_plan_cache = true
type SystemVariable struct {
	// IsBoolean is used to signal necessary type coercion so that strings
	// and numbers can be evaluated to a boolean value
	IsBoolean bool

	// IdentifierAsString allows identifiers (a.k.a. ColName) from the AST to be handled as if they are strings.
	// SET transaction_mode = two_pc => SET transaction_mode = 'two_pc'
	IdentifierAsString bool

	// Default is the default value, if none is given
	Default string

	Name string

	SupportSetVar bool

	Case StorageCase

	// Flags marks a variable whose value is a list of flags, such as
	// optimizer_switch. MySQL merges an assigned list into the current one.
	Flags bool
}

type StorageCase int

const (
	SCSame StorageCase = iota
	SCUpper
	SCLower
)

// System Settings
var (
	on      = "1"
	off     = "0"
	utf8mb4 = "'utf8mb4'"

	ForeignKeyChecks = "foreign_key_checks"
	UniqueChecks     = "unique_checks"

	Autocommit                  = SystemVariable{Name: "autocommit", IsBoolean: true, Default: on}
	SQLMode                     = SystemVariable{Name: "sql_mode", SupportSetVar: true}
	Charset                     = SystemVariable{Name: "charset", Default: utf8mb4, IdentifierAsString: true}
	ClientFoundRows             = SystemVariable{Name: "client_found_rows", IsBoolean: true, Default: off}
	SessionEnableSystemSettings = SystemVariable{Name: "enable_system_settings", IsBoolean: true, Default: on}
	Names                       = SystemVariable{Name: "names", Default: utf8mb4, IdentifierAsString: true}
	SessionUUID                 = SystemVariable{Name: "session_uuid", IdentifierAsString: true}
	SkipQueryPlanCache          = SystemVariable{Name: "skip_query_plan_cache", IsBoolean: true, Default: off}
	Socket                      = SystemVariable{Name: "socket", Default: off}
	SQLSelectLimit              = SystemVariable{Name: "sql_select_limit", Default: off, SupportSetVar: true}
	TransactionMode             = SystemVariable{Name: "transaction_mode", IdentifierAsString: true}
	TransactionReadOnly         = SystemVariable{Name: "transaction_read_only", IsBoolean: true, Default: off}
	TxReadOnly                  = SystemVariable{Name: "tx_read_only", IsBoolean: true, Default: off}
	Workload                    = SystemVariable{Name: "workload", IdentifierAsString: true}
	QueryTimeout                = SystemVariable{Name: "query_timeout"}
	TransactionTimeout          = SystemVariable{Name: "transaction_timeout"}

	// Online DDL
	DDLStrategy      = SystemVariable{Name: "ddl_strategy", IdentifierAsString: true}
	MigrationContext = SystemVariable{Name: "migration_context", IdentifierAsString: true}

	// Version
	Version        = SystemVariable{Name: "version"}
	VersionComment = SystemVariable{Name: "version_comment"}

	// Read After Write settings
	ReadAfterWriteGTID    = SystemVariable{Name: "read_after_write_gtid"}
	ReadAfterWriteTimeOut = SystemVariable{Name: "read_after_write_timeout"}
	SessionTrackGTIDs     = SystemVariable{Name: "session_track_gtids", IdentifierAsString: true}

	// Filled in from VitessAware, ReadOnly, IgnoreThese, NotSupported, UseReservedConn, CheckAndIgnore
	AllSystemVariables map[string]SystemVariable

	VitessAware = []SystemVariable{
		Autocommit,
		ClientFoundRows,
		SkipQueryPlanCache,
		TxReadOnly,
		TransactionReadOnly,
		SQLSelectLimit,
		TransactionMode,
		DDLStrategy,
		Workload,
		Charset,
		Names,
		SessionUUID,
		MigrationContext,
		SessionEnableSystemSettings,
		ReadAfterWriteGTID,
		ReadAfterWriteTimeOut,
		SessionTrackGTIDs,
		QueryTimeout,
		TransactionTimeout,
	}

	ReadOnly = []SystemVariable{
		Socket,
		Version,
		VersionComment,
	}

	IgnoreThese = []SystemVariable{
		{Name: "big_tables", IsBoolean: true, SupportSetVar: true},
		{Name: "bulk_insert_buffer_size", SupportSetVar: true},
		{Name: "debug"},
		{Name: "default_storage_engine"},
		{Name: "default_tmp_storage_engine", SupportSetVar: true},
		{Name: "innodb_strict_mode", IsBoolean: true},
		{Name: "innodb_support_xa", IsBoolean: true},
		{Name: "innodb_table_locks", IsBoolean: true},
		{Name: "innodb_tmpdir"},
		{Name: "join_buffer_size", SupportSetVar: true},
		{Name: "keep_files_on_create", IsBoolean: true},
		{Name: "lc_messages"},
		{Name: "long_query_time"},
		{Name: "low_priority_updates", IsBoolean: true},
		{Name: "max_delayed_threads"},
		{Name: "max_insert_delayed_threads"},
		{Name: "multi_range_count"},
		{Name: "net_buffer_length"},
		{Name: "new", IsBoolean: true},
		{Name: "query_cache_type"},
		{Name: "query_cache_wlock_invalidate", IsBoolean: true},
		{Name: "query_prealloc_size"},
		{Name: "sql_buffer_result", IsBoolean: true, SupportSetVar: true},
		{Name: "transaction_alloc_block_size"},
		{Name: "wait_timeout"},
	}

	NotSupported = []SystemVariable{
		{Name: "audit_log_read_buffer_size"},
		{Name: "auto_increment_increment", SupportSetVar: true},
		{Name: "auto_increment_offset", SupportSetVar: true},
		{Name: "binlog_direct_non_transactional_updates"},
		{Name: "binlog_row_image"},
		{Name: "binlog_rows_query_log_events"},
		{Name: "innodb_ft_enable_stopword"},
		{Name: "innodb_ft_user_stopword_table"},
		{Name: "max_points_in_geometry", SupportSetVar: true},
		{Name: "max_sp_recursion_depth"},
		{Name: "myisam_repair_threads"},
		{Name: "myisam_sort_buffer_size"},
		{Name: "myisam_stats_method"},
		{Name: "ndb_allow_copying_alter_table"},
		{Name: "ndb_autoincrement_prefetch_sz"},
		{Name: "ndb_blob_read_batch_bytes"},
		{Name: "ndb_blob_write_batch_bytes"},
		{Name: "ndb_deferred_constraints"},
		{Name: "ndb_force_send"},
		{Name: "ndb_fully_replicated"},
		{Name: "ndb_index_stat_enable"},
		{Name: "ndb_index_stat_option"},
		{Name: "ndb_join_pushdown"},
		{Name: "ndb_log_bin"},
		{Name: "ndb_log_exclusive_reads"},
		{Name: "ndb_row_checksum"},
		{Name: "ndb_use_exact_count"},
		{Name: "ndb_use_transactions"},
		{Name: "ndbinfo_max_bytes"},
		{Name: "ndbinfo_max_rows"},
		{Name: "ndbinfo_show_hidden"},
		{Name: "ndbinfo_table_prefix"},
		{Name: "old_alter_table"},
		{Name: "preload_buffer_size"},
		{Name: "rbr_exec_mode"},
		{Name: "sql_log_off"},
		{Name: "thread_pool_high_priority_connection"},
		{Name: "thread_pool_prio_kickup_timer"},
		{Name: "transaction_write_set_extraction"},
	}
	UseReservedConn = []SystemVariable{
		{Name: "default_week_format"},
		{Name: "end_markers_in_json", IsBoolean: true, SupportSetVar: true},
		{Name: "eq_range_index_dive_limit", SupportSetVar: true},
		{Name: "explicit_defaults_for_timestamp"},
		{Name: ForeignKeyChecks, IsBoolean: true, SupportSetVar: true},
		{Name: "group_concat_max_len", SupportSetVar: true},
		{Name: "information_schema_stats_expiry"},
		{Name: "innodb_lock_wait_timeout"},
		{Name: "max_heap_table_size", SupportSetVar: true},
		{Name: "max_seeks_for_key", SupportSetVar: true},
		{Name: "max_tmp_tables"},
		{Name: "min_examined_row_limit"},
		{Name: "old_passwords"},
		{Name: "optimizer_prune_level", SupportSetVar: true},
		{Name: "optimizer_search_depth", SupportSetVar: true},
		{Name: "optimizer_switch", SupportSetVar: true, Flags: true},
		{Name: "optimizer_trace", Flags: true},
		{Name: "optimizer_trace_features", Flags: true},
		{Name: "optimizer_trace_limit"},
		{Name: "optimizer_trace_max_mem_size"},
		{Name: "optimizer_trace_offset"},
		{Name: "parser_max_mem_size"},
		{Name: "profiling", IsBoolean: true},
		{Name: "profiling_history_size"},
		{Name: "query_alloc_block_size"},
		{Name: "range_alloc_block_size", SupportSetVar: true},
		{Name: "range_optimizer_max_mem_size", SupportSetVar: true},
		{Name: "read_buffer_size", SupportSetVar: true},
		{Name: "read_rnd_buffer_size", SupportSetVar: true},
		{Name: "show_create_table_verbosity", IsBoolean: true},
		{Name: "show_old_temporals", IsBoolean: true},
		{Name: "sort_buffer_size", SupportSetVar: true},
		{Name: "sql_big_selects", IsBoolean: true, SupportSetVar: true},
		SQLMode,
		{Name: "sql_notes", IsBoolean: true},
		{Name: "sql_quote_show_create", IsBoolean: true},
		{Name: "sql_safe_updates", IsBoolean: true, SupportSetVar: true},
		{Name: "sql_warnings", IsBoolean: true},
		{Name: "time_zone"},
		{Name: "tmp_table_size", SupportSetVar: true},
		{Name: "transaction_isolation", Case: SCUpper},
		{Name: "transaction_prealloc_size"},
		{Name: "tx_isolation", Case: SCUpper},
		{Name: UniqueChecks, IsBoolean: true, SupportSetVar: true},
		{Name: "updatable_views_with_limit", IsBoolean: true, SupportSetVar: true},
	}
	CheckAndIgnore = []SystemVariable{
		// TODO: Most of these settings should be moved into SysSetOpAware, and change Vitess behaviour.
		// Until then, SET statements against these settings are allowed
		// as long as they have the same value as the underlying database
		{Name: "binlog_format"},
		{Name: "block_encryption_mode"},
		{Name: "character_set_client"},
		{Name: "character_set_connection"},
		{Name: "character_set_database"},
		{Name: "character_set_filesystem"},
		{Name: "character_set_results"},
		{Name: "character_set_server"},
		{Name: "collation_connection"},
		{Name: "collation_database"},
		{Name: "collation_server"},
		{Name: "completion_type"},
		{Name: "div_precision_increment", SupportSetVar: true},
		{Name: "interactive_timeout"},
		{Name: "lc_time_names"},
		{Name: "lock_wait_timeout", SupportSetVar: true},
		{Name: "max_allowed_packet"},
		{Name: "max_error_count", SupportSetVar: true},
		{Name: "max_execution_time", SupportSetVar: true},
		{Name: "max_join_size", SupportSetVar: true},
		{Name: "max_length_for_sort_data", SupportSetVar: true},
		{Name: "max_sort_length", SupportSetVar: true},
		{Name: "max_user_connections"},
		{Name: "net_read_timeout"},
		{Name: "net_retry_count"},
		{Name: "net_write_timeout"},
		{Name: "session_track_schema", IsBoolean: true},
		{Name: "session_track_state_change", IsBoolean: true},
		{Name: "session_track_system_variables"},
		{Name: "session_track_transaction_info"},
		{Name: "sql_auto_is_null", IsBoolean: true, SupportSetVar: true},
		{Name: "version_tokens_session"},
	}
)

func init() {
	AllSystemVariables = make(map[string]SystemVariable)
	for _, set := range [][]SystemVariable{
		VitessAware,
		ReadOnly,
		IgnoreThese,
		NotSupported,
		UseReservedConn,
		CheckAndIgnore,
	} {
		for _, v := range set {
			AllSystemVariables[v.Name] = v
		}
	}
}

func SupportsSetVar(name string) bool {
	sys, ok := AllSystemVariables[name]
	if !ok {
		return false
	}

	return sys.SupportSetVar
}

// IsSafeSetVarValue reports whether a system variable value can be carried
// in a SET_VAR optimizer hint. The hint lives inside a /*+ ... */ comment and
// nothing inside a block comment can escape the sequence that terminates it,
// so such a value has to be applied through a reserved connection instead.
func IsSafeSetVarValue(value string) bool {
	return !strings.Contains(value, "*/")
}

// GetInterestingVariables returns the variables whose values VTGate substitutes in the
// output of a SHOW VARIABLES command: the server identity VTGate advertises and, for the
// session scope, the variables whose session values may not have reached the MySQL
// connection. A SHOW GLOBAL VARIABLES reports the global values, which the session's
// values must not replace.
func GetInterestingVariables(global bool) []string {
	// version, version comment and socket describe the server VTGate presents itself as
	res := []string{Version.Name, VersionComment.Name, Socket.Name}
	if global {
		return res
	}
	// Add all the vitess aware variables
	for _, variable := range VitessAware {
		res = append(res, variable.Name)
	}
	for _, variable := range UseReservedConn {
		if variable.SupportSetVar {
			res = append(res, variable.Name)
		}
	}
	return res
}

var (
	vitessAwareVariableNames map[string]struct{}
	vitessAwareInit          sync.Once
)

func IsVitessAware(sysv string) bool {
	vitessAwareInit.Do(func() {
		vitessAwareVariableNames = make(map[string]struct{}, len(VitessAware))
		for _, v := range VitessAware {
			vitessAwareVariableNames[v.Name] = struct{}{}
		}
	})
	_, found := vitessAwareVariableNames[sysv]
	return found
}

var flagVariableNames = sync.OnceValue(func() map[string]bool {
	names := map[string]bool{}
	for _, v := range UseReservedConn {
		if v.Flags {
			names[v.Name] = true
		}
	}
	return names
})

// MergeFlags returns the value a reserved session stores for the variable
// name after assigned is set over stored. Both are SQL string literals. MySQL merges a
// list of flags into the current one, so for a variable with Flags the result
// keeps each stored flag that assigned doesn't name, and an empty list
// changes nothing. A list with the default command resets every flag first,
// so it replaces the stored one.
func MergeFlags(name, stored, assigned string) string {
	if !flagVariableNames()[name] {
		return assigned
	}
	storedFlags, ok := flagList(stored)
	if !ok {
		return assigned
	}
	assignedFlags, ok := flagList(assigned)
	switch {
	case !ok || slices.ContainsFunc(assignedFlags, isDefaultFlag):
		return assigned
	case len(assignedFlags) == 0:
		return stored
	}
	named := make(map[string]bool, len(assignedFlags))
	for _, flag := range assignedFlags {
		named[flagName(flag)] = true
	}
	merged := slices.DeleteFunc(storedFlags, func(flag string) bool { return named[flagName(flag)] })
	// MySQL accepts a prefix of the default command, or of a flag's value,
	// only at the end of a list, so a stored one is written out in full
	// before flags follow it.
	for i, flag := range merged {
		if isDefaultFlag(flag) {
			merged[i] = "default"
		} else {
			merged[i] = fullFlagValue(flag)
		}
	}
	return "'" + strings.Join(append(merged, assignedFlags...), ",") + "'"
}

// flagList splits a quoted list of flags, which may be a binary string. It
// reports false for a list it can't split without unescaping.
func flagList(literal string) ([]string, bool) {
	inner, ok := strings.CutPrefix(strings.TrimPrefix(literal, "_binary"), "'")
	if !ok {
		return nil, false
	}
	inner, ok = strings.CutSuffix(inner, "'")
	if !ok || strings.ContainsAny(inner, `'\`) {
		return nil, false
	}
	if inner == "" {
		return nil, true
	}
	return strings.Split(inner, ","), true
}

// fullFlagValue writes a flag whose value is a prefix of off, on or default,
// ignoring case, with the value MySQL reads it as in full. MySQL reads a
// prefix of exactly one as that one, and o, a prefix of both off and on, as
// default.
func fullFlagValue(flag string) string {
	name, value, _ := strings.Cut(flag, "=")
	var starts []string
	for _, full := range []string{"off", "on", "default"} {
		if value != "" && strings.HasPrefix(full, strings.ToLower(value)) {
			starts = append(starts, full)
		}
	}
	switch {
	case len(starts) > 1:
		return name + "=default"
	case len(starts) == 0 || len(value) == len(starts[0]):
		return flag
	}
	return name + "=" + starts[0]
}

// flagName returns a flag's name. MySQL ignores case and trailing spaces in
// flag names.
func flagName(flag string) string {
	name, _, _ := strings.Cut(flag, "=")
	return strings.ToLower(strings.TrimRight(name, " "))
}

// isDefaultFlag reports whether flag is the default command. MySQL reads a
// flag with no value as the default command, or as a prefix of it, such as
// def, and refuses any other.
func isDefaultFlag(flag string) bool {
	return !strings.Contains(flag, "=")
}

// ResetValue returns the SQL that resets the session variable name to the
// value a new connection has. foreign_key_checks and unique_checks read the
// global, because MySQL Bug#121262 makes `default` set the opposite of the
// global value. sql_mode reads the global with the lexer modes stripped, the
// value every connection Vitess creates starts with.
func ResetValue(name string) string {
	switch name {
	case ForeignKeyChecks, UniqueChecks:
		return "@@global." + name
	case SQLMode.Name:
		return sqlmode.NeutralizedGlobalExpr
	}
	return "default"
}

// FlagsReset returns a list of flags, an SQL string literal, with the
// default command first. MySQL merges an assigned list into the current one,
// and the default command resets every flag first, so the result sets the
// variable to the list over the global value. A literal FlagsReset can't
// split is returned unchanged.
func FlagsReset(value string) string {
	prefix := ""
	if strings.HasPrefix(value, "_binary") {
		prefix = "_binary"
	}
	flags, ok := flagList(value)
	if !ok {
		return value
	}
	if slices.ContainsFunc(flags, isDefaultFlag) {
		return value
	}
	return prefix + "'" + strings.Join(append([]string{"default"}, flags...), ",") + "'"
}

// IsFlags reports whether name is a variable whose value is a list of flags.
func IsFlags(name string) bool {
	return flagVariableNames()[name]
}
