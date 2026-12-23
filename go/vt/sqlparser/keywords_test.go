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

package sqlparser

import (
	"bufio"
	"fmt"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKeywordTable(t *testing.T) {
	for _, kw := range keywords {
		lookup, ok := keywordLookupTable.LookupString(kw.name)
		require.Truef(t, ok, "keyword %q failed to match", kw.name)
		require.Equalf(t, lookup, kw.id, "keyword %q matched to %d (expected %d)", kw.name, lookup, kw.id)
	}
}

var vitessReserved = map[string]bool{
	"ESCAPE":       true,
	"NEXT":         true,
	"OFF":          true,
	"SAVEPOINT":    true,
	"SQL_NO_CACHE": true,
}

// readMySQLKeywords returns the words in testdata/mysql_keywords.txt, in
// uppercase, and whether MySQL reserves them.
func readMySQLKeywords(t *testing.T) map[string]bool {
	t.Helper()
	file, err := os.Open(path.Join("testdata", "mysql_keywords.txt"))
	require.NoError(t, err)
	defer file.Close()

	words := make(map[string]bool)
	scanner := bufio.NewScanner(file)
	skipStep := 4
	for scanner.Scan() {
		if skipStep != 0 {
			skipStep--
			continue
		}

		afterSplit := strings.SplitN(scanner.Text(), "\t", 2)
		require.Lenf(t, afterSplit, 2, "unexpected line %q", scanner.Text())
		words[afterSplit[0]] = afterSplit[1] == "1"
	}
	require.NoError(t, scanner.Err())
	require.NotEmpty(t, words)
	return words
}

func TestCompatibility(t *testing.T) {
	parser := NewTestParser()
	for word, reserved := range readMySQLKeywords(t) {
		if reserved || vitessReserved[word] {
			word = "`" + word + "`"
		}
		sql := fmt.Sprintf("create table %s(c1 int)", word)
		_, err := parser.ParseStrictDDL(sql)
		assert.NoErrorf(t, err, "%s is not compatible with mysql", word)
	}
}
