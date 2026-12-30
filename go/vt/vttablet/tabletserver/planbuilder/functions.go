/*
Copyright 2026 The Vitess Authors.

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

package planbuilder

import (
	"vitess.io/vitess/go/vt/sqlparser"
)

// FunctionCall names a function that a statement calls and that MySQL may not have built
// in: it can also be a loadable function or a stored function.
type FunctionCall struct {
	// Qualifier is the database that the call names, or "" when it names none.
	Qualifier string
	// Name is the function's name, unescaped and in the client's case.
	Name string
	// Quoted and Spaced say how a connection setting spells the call: with the name in
	// backquotes, and with a space or a comment before the parenthesis. Then MySQL takes
	// some of its own functions, such as now, for a stored one. Statements don't need
	// them, since sqlparser prints neither.
	Quoted, Spaced bool
}

// FunctionsCalled returns the distinct function calls in a statement, in the order that
// the walk visits them. It leaves out the calls that can't be to a user's stored function:
//   - A function that sqlparser has its own node for, such as count or st_endpoint,
//     except for the GTID ones. sqlparser prints the name that MySQL has built in, so
//     the caller must send MySQL the printed statement and not the client's text.
//     MySQL has all of them built in since 8.0.21. MySQL 5.7, which Vitess supports only
//     for imports, lacks some, such as regexp_replace, so a stored function can have such
//     a name there, and isn't found.
//   - A function qualified with the sys database, which MySQL ships. Database names
//     are case-sensitive, so SYS is another database.
//   - A function in a column's options or an index expression, which the walk doesn't
//     visit. MySQL refuses a stored function there.
func FunctionsCalled(node sqlparser.SQLNode) []FunctionCall {
	var calls []FunctionCall
	seen := make(map[FunctionCall]struct{})
	// The visitor returns no error, so neither does the walk.
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		switch node := node.(type) {
		case *sqlparser.FuncExpr:
			call := FunctionCall{Qualifier: node.Qualifier.String(), Name: node.Name.String()}
			calls = appendFunctionCall(calls, seen, call)
		case *sqlparser.GTIDFuncExpr:
			// MySQL 8.4 dropped wait_until_sql_thread_after_gtids, unlike every other
			// function that has its own node, so a stored function can have its name.
			calls = appendFunctionCall(calls, seen, FunctionCall{Name: node.Type.ToString()})
		case *sqlparser.Select:
			// MySQL 8 dropped this option, and calls a stored function of that name for
			// SELECT SQL_CACHE (1, 2).
			if node.Cache != nil && *node.Cache {
				calls = appendFunctionCall(calls, seen, FunctionCall{Name: "sql_cache"})
			}
		}
		return true, nil
	}, node)
	return calls
}

// SettingFunctionsCalled returns the distinct function calls in the text of connection
// settings, except to the sys database. A setting can reach MySQL as the client wrote it,
// so this lists each name before a parenthesis: sqlparser reads endpoint(x) as
// st_endpoint(x), where MySQL calls a stored function. That includes words of MySQL's
// grammar, such as IN.
func SettingFunctionsCalled(settings []string, parser *sqlparser.Parser) []FunctionCall {
	var calls []FunctionCall
	seen := make(map[FunctionCall]struct{})
	for _, setting := range settings {
		tokenizer := parser.NewStringTokenizer(setting)
		// call is what the last token is the name of. Its name is "" for punctuation.
		var call FunctionCall
		var beforeDot string
		nameEnd := 0
		for {
			kind, value := tokenizer.Scan()
			if kind == 0 || kind == sqlparser.LEX_ERROR {
				break
			}
			switch kind {
			case sqlparser.COMMENT:
			case '.':
				beforeDot, call = call.Name, FunctionCall{}
			case '(':
				if call.Name != "" {
					call.Spaced = tokenizer.Pos != nameEnd+1
					calls = appendFunctionCall(calls, seen, call)
				}
			default:
				nameEnd = tokenizer.Pos
				call = FunctionCall{
					Qualifier: beforeDot, Name: value, Quoted: setting[nameEnd-1] == '`',
				}
				beforeDot = ""
			}
		}
	}
	return calls
}

// appendFunctionCall appends a call that isn't in seen, and adds it there. The set keeps
// the work linear, since a client chooses how many names it sends.
func appendFunctionCall(
	calls []FunctionCall, seen map[FunctionCall]struct{}, call FunctionCall,
) []FunctionCall {
	if _, ok := seen[call]; ok || call.Qualifier == "sys" {
		return calls
	}
	seen[call] = struct{}{}
	return append(calls, call)
}
