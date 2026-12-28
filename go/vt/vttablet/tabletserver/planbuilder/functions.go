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
}

// FunctionsCalled returns the distinct function calls in a statement, in the order that
// the walk visits them. It leaves out the calls that can't be to a user's stored function:
//   - A function that sqlparser has its own node for, such as count or st_endpoint,
//     except for the GTID ones. sqlparser prints the name that MySQL has built in, so
//     the caller must send MySQL the printed statement and not the client's text.
//   - A function qualified with the sys database, which MySQL ships. Database names
//     are case-sensitive, so SYS is another database.
//   - A function in a column's options or an index expression, which the walk doesn't
//     visit. MySQL refuses a stored function there.
func FunctionsCalled(node sqlparser.SQLNode) []FunctionCall {
	return appendFunctionCalls(nil, make(map[FunctionCall]struct{}), node)
}

// SettingFunctionsCalled returns the distinct function calls in the connection
// settings, as FunctionsCalled does for a statement. A setting that doesn't parse as
// a SET statement is skipped, since the settings validation reports it.
func SettingFunctionsCalled(settings []string, parser *sqlparser.Parser) []FunctionCall {
	var calls []FunctionCall
	seen := make(map[FunctionCall]struct{})
	for _, setting := range settings {
		statement, err := parser.Parse(setting)
		if err != nil {
			continue
		}
		if set, ok := statement.(*sqlparser.Set); ok {
			calls = appendFunctionCalls(calls, seen, set)
		}
	}
	return calls
}

// appendFunctionCalls appends the calls in node that aren't in seen, and adds them to
// it. The set keeps the work linear, since a client chooses how many names it sends.
func appendFunctionCalls(
	calls []FunctionCall, seen map[FunctionCall]struct{}, node sqlparser.SQLNode,
) []FunctionCall {
	// The visitor returns no error, so neither does the walk.
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		var call FunctionCall
		switch node := node.(type) {
		case *sqlparser.FuncExpr:
			call = FunctionCall{Qualifier: node.Qualifier.String(), Name: node.Name.String()}
		case *sqlparser.GTIDFuncExpr:
			// MySQL 8.4 dropped wait_until_sql_thread_after_gtids, unlike every other
			// function that has its own node, so a stored function can have its name.
			call = FunctionCall{Name: node.Type.ToString()}
		default:
			return true, nil
		}
		if _, ok := seen[call]; ok || call.Qualifier == "sys" {
			return true, nil
		}
		seen[call] = struct{}{}
		calls = append(calls, call)
		return true, nil
	}, node)
	return calls
}
