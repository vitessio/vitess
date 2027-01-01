/*
Copyright 2023 The Vitess Authors.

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

package testcases

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"strings"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
)

var Cases = []TestCase{
	{Run: JSONExtract, Schema: JSONExtract_Schema},
	{Run: FnJSONKeys},
	{Run: FnJSONExtract},
	{Run: FnJSONRemove},
	{Run: FnJSONContainsPath},
	{Run: FnJSONUnquote},
	{Run: JSONArray},
	{Run: JSONObject},
	{Run: CharsetConversionOperators},
	{Run: IntroducerLiterals},
	{Run: CaseExprWithPredicate},
	{Run: CaseExprWithValue},
	{Run: If},
	{Run: Base64},
	{Run: Conversion},
	{Run: LargeDecimals},
	{Run: LargeIntegers},
	{Run: DecimalClamping},
	{Run: JSONNumberComparison},
	{Run: JSONStoredNumbers, Schema: JSONStoredNumbers_Schema},
	{Run: JSONStringComparison},
	{Run: JSONDoubleConversion},
	{Run: JSONTextDoubles},
	{Run: BitwiseOperatorsUnary},
	{Run: BitwiseOperators},
	{Run: WeightString},
	{Run: FloatFormatting},
	{Run: UnderscoreAndPercentage},
	{Run: Types},
	{Run: Arithmetic},
	{Run: HexArithmetic},
	{Run: NumericTypes},
	{Run: NegateArithmetic},
	{Run: CollationOperations},
	{Run: LikeComparison},
	{Run: StrcmpComparison},
	{Run: MultiComparisons},
	{Run: IntervalStatement},
	{Run: IsStatement},
	{Run: NotStatement},
	{Run: LogicalStatement},
	{Run: TupleComparisons},
	{Run: Comparisons},
	{Run: InStatement},
	{Run: JSONComparisonDomains},
	{Run: JSONComparisonDomainsTemporal},
	{Run: JSONComparisonDomainsColumns, Schema: JSONComparisonDomainsColumns_Schema},
	{Run: JSONComparisonDomainsNullColumns, Schema: JSONComparisonDomainsNullColumns_Schema},
	{Run: JSONComparisonDomainsCompositeColumns, Schema: JSONComparisonDomainsCompositeColumns_Schema},
	{Run: FnField},
	{Run: FnElt},
	{Run: FnInsert},
	{Run: FnLower},
	{Run: FnUpper},
	{Run: FnCharLength},
	{Run: FnLength},
	{Run: FnBitLength},
	{Run: FnAscii},
	{Run: FnReverse},
	{Run: FnSpace},
	{Run: FnOrd},
	{Run: FnRepeat},
	{Run: FnLeft},
	{Run: FnLpad},
	{Run: FnRight},
	{Run: FnRpad},
	{Run: FnLTrim},
	{Run: FnRTrim},
	{Run: FnTrim},
	{Run: FnSubstr},
	{Run: FnLocate},
	{Run: FnReplace},
	{Run: FnConcat},
	{Run: FnConcatWs},
	{Run: FnChar},
	{Run: FnHex},
	{Run: FnUnhex},
	{Run: FnCeil},
	{Run: FnFloor},
	{Run: FnAbs},
	{Run: FnPi},
	{Run: FnAcos},
	{Run: FnAsin},
	{Run: FnAtan},
	{Run: FnAtan2},
	{Run: FnCos},
	{Run: FnCot},
	{Run: FnSin},
	{Run: FnTan},
	{Run: FnDegrees},
	{Run: FnRadians},
	{Run: FnNow, Compare: &Comparison{LooseTime: true}},
	{Run: FnInfo},
	{Run: FnExp},
	{Run: FnLn},
	{Run: FnLog},
	{Run: FnLog10},
	{Run: FnMod},
	{Run: FnLog2},
	{Run: FnPow},
	{Run: FnSign},
	{Run: FnSqrt},
	{Run: FnRound},
	{Run: FnTruncate},
	{Run: FnCrc32},
	{Run: FnConv},
	{Run: FnBin},
	{Run: FnOct},
	{Run: FnMD5},
	{Run: FnSHA1},
	{Run: FnSHA2},
	{Run: FnRandomBytes},
	{Run: FnDateFormat},
	{Run: FnConvertTz},
	{Run: FnDate},
	{Run: FnDayOfMonth},
	{Run: FnDayOfWeek},
	{Run: FnDayOfYear},
	{Run: FnFromUnixtime},
	{Run: FnHour},
	{Run: FnMakedate},
	{Run: FnMaketime},
	{Run: FnMicroSecond},
	{Run: FnMinute},
	{Run: FnMonth},
	{Run: FnMonthName},
	{Run: FnLastDay},
	{Run: FnToDays},
	{Run: FnFromDays},
	{Run: FnSecToTime},
	{Run: FnTimeToSec},
	{Run: FnToSeconds},
	{Run: FnQuarter},
	{Run: FnSecond},
	{Run: FnTime},
	{Run: FnUnixTimestamp},
	{Run: FnWeek},
	{Run: FnWeekDay},
	{Run: FnWeekOfYear},
	{Run: FnYear},
	{Run: FnYearWeek},
	{Run: FnPeriodAdd},
	{Run: FnPeriodDiff},
	{Run: FnInetAton},
	{Run: FnInetNtoa},
	{Run: FnInet6Aton},
	{Run: FnInet6Ntoa},
	{Run: FnIsIPv4},
	{Run: FnIsIPv4Compat},
	{Run: FnIsIPv4Mapped},
	{Run: FnIsIPv6},
	{Run: FnBinToUUID},
	{Run: FnIsUUID},
	{Run: FnUUID},
	{Run: FnUUIDToBin},
	{Run: DateMath},
	{Run: RegexpLike},
	{Run: RegexpInstr},
	{Run: RegexpSubstr},
	{Run: RegexpReplace},
}

func FnJSONKeys(yield Query) {
	for _, obj := range inputJSONObjects {
		yield(fmt.Sprintf("JSON_KEYS(%s)", obj), nil, false)

		for _, path1 := range inputJSONPaths {
			yield(fmt.Sprintf("JSON_KEYS(%s, '%s')", obj, path1), nil, false)
		}
	}
}

func FnJSONExtract(yield Query) {
	for _, obj := range inputJSONObjects {
		for _, path1 := range inputJSONPaths {
			yield(fmt.Sprintf("JSON_EXTRACT(%s, '%s')", obj, path1), nil, false)

			for _, path2 := range inputJSONPaths {
				yield(fmt.Sprintf("JSON_EXTRACT(%s, '%s', '%s')", obj, path1, path2), nil, false)
			}
		}
	}

	yield(`JSON_EXTRACT('{"a": 1}', '$.a')`, nil, false)
	yield(`JSON_EXTRACT('{"a": 1}', '$.*')`, nil, false)
	yield(`JSON_EXTRACT('[1, 2, 3]', '$[0 to 2]')`, nil, false)
	yield(`JSON_EXTRACT('{"a": 1, "b": 2}', '$.a', '$.b')`, nil, false)
	yield(`JSON_EXTRACT('{"a": 1}', '$.a', '$.z')`, nil, false)

	yield(`JSON_EXTRACT(CONCAT('{', '"a"', ':', ' ', '1', '}'), '$.a')`, nil, false)
	yield(`JSON_EXTRACT('{"a": 1}', CONCAT('$', '.', 'a'))`, nil, false)

	yield(`JSON_EXTRACT(NULL, '$.a')`, nil, false)
	yield(`JSON_EXTRACT(NULL, NULL)`, nil, false)

	yield(`JSON_EXTRACT('{"a": 1}', NULL)`, nil, false)
	yield(`JSON_EXTRACT('{"a": 1}', '$.a', NULL)`, nil, false)
	yield(`JSON_EXTRACT('{"a": 1}', NULL, '$.a')`, nil, false)

	yield(`JSON_EXTRACT('{"a": 1}', '$.b')`, nil, false)
	yield(`JSON_EXTRACT('{"a": 1}', '$.b', '$.c')`, nil, false)
	yield(`JSON_EXTRACT('[1,2,3]', '$[10]')`, nil, false)

	yield(`JSON_EXTRACT('{invalid}', '$.a')`, nil, false)
	yield(`JSON_EXTRACT('not json', '$.a')`, nil, false)
	yield(`JSON_EXTRACT('', '$.a')`, nil, false)
	yield(`JSON_EXTRACT('{invalid}', NULL)`, nil, false)

	yield(`JSON_EXTRACT('{"a": 1}', '$.b[ 1 ].')`, nil, false)

	yield(`JSON_EXTRACT(NULL, 'invalid-path')`, nil, false)
	yield(`JSON_EXTRACT('{"a": 1}', NULL, 'invalid-path')`, nil, false)
	yield(`JSON_EXTRACT('{"a": 1}', 'invalid-path', NULL)`, nil, false)
	yield(`JSON_EXTRACT('{"a": 1}', '$.a', 'invalid')`, nil, false)
}

func FnJSONRemove(yield Query) {
	for _, obj := range inputJSONObjects {
		for _, path1 := range inputJSONPaths {
			yield(fmt.Sprintf("JSON_REMOVE(%s, '%s')", obj, path1), nil, false)
		}
	}
}

func FnJSONContainsPath(yield Query) {
	for _, obj := range inputJSONObjects {
		for _, path1 := range inputJSONPaths {
			yield(fmt.Sprintf("JSON_CONTAINS_PATH(%s, 'one', '%s')", obj, path1), nil, false)
			yield(fmt.Sprintf("JSON_CONTAINS_PATH(%s, 'all', '%s')", obj, path1), nil, false)

			for _, path2 := range inputJSONPaths {
				yield(fmt.Sprintf("JSON_CONTAINS_PATH(%s, 'one', '%s', '%s')", obj, path1, path2), nil, false)
				yield(fmt.Sprintf("JSON_CONTAINS_PATH(%s, 'all', '%s', '%s')", obj, path1, path2), nil, false)
			}
		}
	}
}

func FnJSONUnquote(yield Query) {
	yield("JSON_UNQUOTE(NULL)", nil, false)
}

func JSONArray(yield Query) {
	for _, a := range inputJSONPrimitives {
		yield(fmt.Sprintf("JSON_ARRAY(%s)", a), nil, false)
		for _, b := range inputJSONPrimitives {
			yield(fmt.Sprintf("JSON_ARRAY(%s, %s)", a, b), nil, false)
		}
	}
	for _, b := range inputJSONBinaryValues {
		yield(fmt.Sprintf("JSON_ARRAY(%s)", b), nil, false)
		yield(fmt.Sprintf("JSON_ARRAY('a', %s)", b), nil, false)
	}
	yield("JSON_ARRAY()", nil, false)
	yield("JSON_ARRAY(1 IN (2, NULL))", nil, false)
}

func JSONObject(yield Query) {
	for _, a := range inputJSONPrimitives {
		for _, b := range inputJSONPrimitives {
			yield(fmt.Sprintf("JSON_OBJECT(%s, %s)", a, b), nil, false)
		}
	}
	for _, b := range inputJSONBinaryValues {
		yield(fmt.Sprintf("JSON_OBJECT('k', %s)", b), nil, false)
	}
	yield("JSON_OBJECT()", nil, false)
	yield("JSON_OBJECT('k', 1 IN (2, NULL))", nil, false)
	yield("JSON_OBJECT(1 IN (2, NULL), 'v')", nil, false)
}

func CharsetConversionOperators(yield Query) {
	introducers := []string{
		"", "_latin1", "_utf8mb4", "_utf8", "_binary",
	}
	contents := []string{
		`"foobar"`, `X'4D7953514C'`,
	}
	charsets := []string{
		"utf8mb4", "utf8", "utf16", "utf32", "latin1", "ucs2",
	}

	for _, pfx := range introducers {
		for _, lhs := range contents {
			for _, rhs := range charsets {
				yield(fmt.Sprintf("HEX(CONVERT(%s %s USING %s))", pfx, lhs, rhs), nil, false)
			}
		}
	}
}

func IntroducerLiterals(yield Query) {
	introducers := []string{
		"_utf8mb4", "_utf8mb3", "_utf16", "_utf16le", "_utf32", "_ucs2", "_latin1", "_ascii",
		"_sjis", "_cp932", "_ujis", "_eucjpms", "_euckr", "_gb2312",
	}
	contents := []string{
		`X'4D7953514C'`, `X'C2'`, `X'41C2'`, `X'C2414243'`, `X'D800'`, `X'00D8'`, `X'00110000'`,
		`X'F09F9880'`, `X'8540'`, `X'8E'`, `X'8FA1'`, `0xC2`, `b'11000010'`,
		// These bytes sit on the edges of the byte ranges that introducer.go
		// ports from MySQL for the multi-byte East Asian character sets, so
		// widening or narrowing a range by one byte changes a result.
		`X'80'`, `X'E0'`, `X'A040'`, `X'FD40'`, `X'817F'`, `X'81FD'`, `X'8041'`, `X'815B'`,
		`X'817B'`, `X'F8A1'`, `X'8EE0'`, `X'A1FF'`, `X'8FA1A0'`, `X'A9A1'`, `X'AAA1'`,
	}

	for _, pfx := range introducers {
		for _, lit := range contents {
			yield(fmt.Sprintf("HEX(%s %s)", pfx, lit), nil, false)
		}
	}
}

func CaseExprWithPredicate(yield Query) {
	predicates := []string{
		"true",
		"false",
		"null",
		"1=1",
		"1=2",
	}

	elements := make([]string, 0, len(inputBitwise)+len(inputComparisonElement))
	elements = append(elements, inputBitwise...)
	elements = append(elements, inputComparisonElement...)

	for _, pred1 := range predicates {
		for _, val1 := range elements {
			for _, elseVal := range elements {
				yield(fmt.Sprintf("case when %s then %s else %s end", pred1, val1, elseVal), nil, false)
			}
		}
	}

	genSubsets(predicates, 3, func(predicates []string) {
		genSubsets(elements, 3, func(values []string) {
			yield(fmt.Sprintf(
				"case when %s then %s when %s then %s when %s then %s end",
				predicates[0], values[0], predicates[1], values[1], predicates[2], values[2],
			), nil, false)
		})
	})
}

func FnCeil(yield Query) {
	ceilInputs := []string{
		"0",
		"1",
		"-1",
		"'1.5'",
		"NULL",
		"'ABC'",
		"1.5e0",
		"-1.5e0",
		"9223372036854775810.4",
		"-9223372036854775810.4",
	}

	for _, num := range ceilInputs {
		yield(fmt.Sprintf("CEIL(%s)", num), nil, false)
		yield(fmt.Sprintf("CEILING(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("CEIL(%s)", num), nil, false)
		yield(fmt.Sprintf("CEILING(%s)", num), nil, false)
	}
}

func FnFloor(yield Query) {
	floorInputs := []string{
		"0",
		"1",
		"-1",
		"'1.5'",
		"NULL",
		"'ABC'",
		"1.5e0",
		"-1.5e0",
		"9223372036854775810.4",
		"-9223372036854775810.4",
	}

	for _, num := range floorInputs {
		yield(fmt.Sprintf("FLOOR(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("FLOOR(%s)", num), nil, false)
	}
}

func FnAbs(yield Query) {
	absInputs := []string{
		"0",
		"1",
		"-1",
		"'1.5'",
		"NULL",
		"'ABC'",
		"1.5e0",
		"-1.5e0",
		"9223372036854775810.4",
		"-9223372036854775810.4",
	}

	for _, num := range absInputs {
		yield(fmt.Sprintf("ABS(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("ABS(%s)", num), nil, false)
	}
}

func FnPi(yield Query) {
	yield("PI()+0.000000000000000000", nil, false)
}

func FnAcos(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("ACOS(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("ACOS(%s)", num), nil, false)
	}
}

func FnAsin(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("ASIN(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("ASIN(%s)", num), nil, false)
	}
}

func FnAtan(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("ATAN(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("ATAN(%s)", num), nil, false)
	}
}

func FnAtan2(yield Query) {
	for _, num1 := range radianInputs {
		for _, num2 := range radianInputs {
			yield(fmt.Sprintf("ATAN(%s, %s)", num1, num2), nil, false)
			yield(fmt.Sprintf("ATAN2(%s, %s)", num1, num2), nil, false)
		}
	}

	for _, num1 := range inputBitwise {
		for _, num2 := range inputBitwise {
			yield(fmt.Sprintf("ATAN(%s, %s)", num1, num2), nil, false)
			yield(fmt.Sprintf("ATAN2(%s, %s)", num1, num2), nil, false)
		}
	}
}

func FnCos(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("COS(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("COS(%s)", num), nil, false)
	}
}

func FnCot(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("COT(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("COT(%s)", num), nil, false)
	}
}

func FnSin(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("SIN(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("SIN(%s)", num), nil, false)
	}
}

func FnTan(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("TAN(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("TAN(%s)", num), nil, false)
	}
}

func FnDegrees(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("DEGREES(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("DEGREES(%s)", num), nil, false)
	}
}

func FnRadians(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("RADIANS(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("RADIANS(%s)", num), nil, false)
	}
}

func FnExp(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("EXP(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("EXP(%s)", num), nil, false)
	}
}

func FnLn(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("LN(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("LN(%s)", num), nil, false)
	}
}

func FnLog(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("LOG(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("LOG(%s)", num), nil, false)
	}

	for _, num1 := range radianInputs {
		for _, num2 := range radianInputs {
			yield(fmt.Sprintf("LOG(%s, %s)", num1, num2), nil, false)
		}
		for _, num2 := range inputBitwise {
			yield(fmt.Sprintf("LOG(%s, %s)", num1, num2), nil, false)
		}
	}

	for _, num1 := range inputBitwise {
		for _, num2 := range radianInputs {
			yield(fmt.Sprintf("LOG(%s, %s)", num1, num2), nil, false)
		}
		for _, num2 := range inputBitwise {
			yield(fmt.Sprintf("LOG(%s, %s)", num1, num2), nil, false)
		}
	}
}

func FnLog10(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("LOG10(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("LOG10(%s)", num), nil, false)
	}
}

func FnMod(yield Query) {
	for _, num1 := range radianInputs {
		for _, num2 := range radianInputs {
			yield(fmt.Sprintf("MOD(%s, %s)", num1, num2), nil, false)
		}
		for _, num2 := range inputBitwise {
			yield(fmt.Sprintf("MOD(%s, %s)", num1, num2), nil, false)
		}
	}

	for _, num1 := range inputBitwise {
		for _, num2 := range radianInputs {
			yield(fmt.Sprintf("MOD(%s, %s)", num1, num2), nil, false)
		}
		for _, num2 := range inputBitwise {
			yield(fmt.Sprintf("MOD(%s, %s)", num1, num2), nil, false)
		}
	}
}

func FnLog2(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("LOG2(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("LOG2(%s)", num), nil, false)
	}
}

func FnPow(yield Query) {
	for _, num1 := range radianInputs {
		for _, num2 := range radianInputs {
			yield(fmt.Sprintf("POW(%s, %s)", num1, num2), nil, false)
			yield(fmt.Sprintf("POWER(%s, %s)", num1, num2), nil, false)
		}
		for _, num2 := range inputBitwise {
			yield(fmt.Sprintf("POW(%s, %s)", num1, num2), nil, false)
			yield(fmt.Sprintf("POWER(%s, %s)", num1, num2), nil, false)
		}
	}

	for _, num1 := range inputBitwise {
		for _, num2 := range radianInputs {
			yield(fmt.Sprintf("POW(%s, %s)", num1, num2), nil, false)
			yield(fmt.Sprintf("POWER(%s, %s)", num1, num2), nil, false)
		}
		for _, num2 := range inputBitwise {
			yield(fmt.Sprintf("POW(%s, %s)", num1, num2), nil, false)
			yield(fmt.Sprintf("POWER(%s, %s)", num1, num2), nil, false)
		}
	}
}

func FnSign(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("SIGN(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("SIGN(%s)", num), nil, false)
	}
}

func FnSqrt(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("SQRT(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("SQRT(%s)", num), nil, false)
	}
}

func FnRound(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("ROUND(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("ROUND(%s)", num), nil, false)
	}
	yield("ROUND(CAST('12.5' AS JSON)) = CAST('12' AS JSON)", nil, false)
	yield("JSON_ARRAY(ROUND(1 = 1))", nil, false)

	for _, num1 := range radianInputs {
		for _, num2 := range radianInputs {
			yield(fmt.Sprintf("ROUND(%s, %s)", num1, num2), nil, false)
		}
		for _, num2 := range inputBitwise {
			yield(fmt.Sprintf("ROUND(%s, %s)", num1, num2), nil, false)
		}
	}

	for _, num1 := range inputBitwise {
		for _, num2 := range radianInputs {
			yield(fmt.Sprintf("ROUND(%s, %s)", num1, num2), nil, false)
		}
		for _, num2 := range inputBitwise {
			yield(fmt.Sprintf("ROUND(%s, %s)", num1, num2), nil, false)
		}
	}
	yield("ROUND(CAST('12.5' AS JSON), 1) = CAST('12.5' AS JSON)", nil, false)
	yield("JSON_ARRAY(ROUND(1 = 1, 0))", nil, false)
	yield("ROUND(1.5, NULL) = 1", nil, false)
}

func FnTruncate(yield Query) {
	for _, num1 := range radianInputs {
		for _, num2 := range radianInputs {
			yield(fmt.Sprintf("TRUNCATE(%s, %s)", num1, num2), nil, false)
		}
		for _, num2 := range inputBitwise {
			yield(fmt.Sprintf("TRUNCATE(%s, %s)", num1, num2), nil, false)
		}
	}

	for _, num1 := range inputBitwise {
		for _, num2 := range radianInputs {
			yield(fmt.Sprintf("TRUNCATE(%s, %s)", num1, num2), nil, false)
		}
		for _, num2 := range inputBitwise {
			yield(fmt.Sprintf("TRUNCATE(%s, %s)", num1, num2), nil, false)
		}
	}
	yield("TRUNCATE(CAST('12.5' AS JSON), 1) = CAST('12.5' AS JSON)", nil, false)
	yield("JSON_ARRAY(TRUNCATE(1 = 1, 0))", nil, false)
	yield("TRUNCATE(1.5, NULL) = 1", nil, false)
}

func FnCrc32(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("CRC32(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("CRC32(%s)", num), nil, false)
	}

	for _, num := range inputConversions {
		yield(fmt.Sprintf("CRC32(%s)", num), nil, false)
	}
	yield("CRC32(JSON_ARRAY()) = JSON_ARRAY()", nil, false)
}

func FnConv(yield Query) {
	for _, num1 := range radianInputs {
		for _, num2 := range radianInputs {
			for _, num3 := range radianInputs {
				yield(fmt.Sprintf("CONV(%s, %s, %s)", num1, num2, num3), nil, false)
			}
			for _, num3 := range inputBitwise {
				yield(fmt.Sprintf("CONV(%s, %s, %s)", num1, num2, num3), nil, false)
			}
		}
	}

	for _, num1 := range radianInputs {
		for _, num2 := range inputBitwise {
			for _, num3 := range radianInputs {
				yield(fmt.Sprintf("CONV(%s, %s, %s)", num1, num2, num3), nil, false)
			}
			for _, num3 := range inputBitwise {
				yield(fmt.Sprintf("CONV(%s, %s, %s)", num1, num2, num3), nil, false)
			}
		}
	}

	for _, num1 := range inputBitwise {
		for _, num2 := range inputBitwise {
			for _, num3 := range radianInputs {
				yield(fmt.Sprintf("CONV(%s, %s, %s)", num1, num2, num3), nil, false)
			}
			for _, num3 := range inputBitwise {
				yield(fmt.Sprintf("CONV(%s, %s, %s)", num1, num2, num3), nil, false)
			}
		}
	}
}

func FnBin(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("BIN(%s)", num), nil, false)
	}
	for _, num := range inputBitwise {
		yield(fmt.Sprintf("BIN(%s)", num), nil, false)
	}
}

func FnOct(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("OCT(%s)", num), nil, false)
	}
	for _, num := range inputBitwise {
		yield(fmt.Sprintf("OCT(%s)", num), nil, false)
	}
}

func FnMD5(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("MD5(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("MD5(%s)", num), nil, false)
	}

	for _, num := range inputConversions {
		yield(fmt.Sprintf("MD5(%s)", num), nil, false)
	}
}

func FnSHA1(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("SHA1(%s)", num), nil, false)
		yield(fmt.Sprintf("SHA(%s)", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("SHA1(%s)", num), nil, false)
		yield(fmt.Sprintf("SHA(%s)", num), nil, false)
	}

	for _, num := range inputConversions {
		yield(fmt.Sprintf("SHA1(%s)", num), nil, false)
		yield(fmt.Sprintf("SHA(%s)", num), nil, false)
	}
}

func FnSHA2(yield Query) {
	bitLengths := []string{"0", "224", "256", "384", "512", "1", "0.1", "256.1e0", "1-1", "128+128"}
	for _, bits := range bitLengths {
		for _, num := range radianInputs {
			yield(fmt.Sprintf("SHA2(%s, %s)", num, bits), nil, false)
		}

		for _, num := range inputBitwise {
			yield(fmt.Sprintf("SHA2(%s, %s)", num, bits), nil, false)
		}

		for _, num := range inputConversions {
			yield(fmt.Sprintf("SHA2(%s, %s)", num, bits), nil, false)
		}
	}
}

func FnRandomBytes(yield Query) {
	for _, num := range radianInputs {
		yield(fmt.Sprintf("LENGTH(RANDOM_BYTES(%s))", num), nil, false)
		yield(fmt.Sprintf("COLLATION(RANDOM_BYTES(%s))", num), nil, false)
	}

	for _, num := range inputBitwise {
		yield(fmt.Sprintf("LENGTH(RANDOM_BYTES(%s))", num), nil, false)
		yield(fmt.Sprintf("COLLATION(RANDOM_BYTES(%s))", num), nil, false)
	}
}

func CaseExprWithValue(yield Query) {
	elements := make([]string, 0, len(inputBitwise)+len(inputComparisonElement))
	elements = append(elements, inputBitwise...)
	elements = append(elements, inputComparisonElement...)

	for _, cmpbase := range elements {
		for _, val1 := range elements {
			if !(bugs{}).CanCompare(cmpbase, val1) {
				continue
			}
			yield(fmt.Sprintf("case %s when %s then 1 else 0 end", cmpbase, val1), nil, false)
		}
	}
}

func If(yield Query) {
	elements := make([]string, 0, len(inputBitwise)+len(inputComparisonElement))
	elements = append(elements, inputBitwise...)
	elements = append(elements, inputComparisonElement...)

	for _, cmpbase := range elements {
		for _, val1 := range elements {
			for _, val2 := range elements {
				yield(fmt.Sprintf("if(%s, %s, %s)", cmpbase, val1, val2), nil, false)
			}
		}
	}
}

func Base64(yield Query) {
	inputs := make([]string, 0, 4+len(inputConversions)*2)
	inputs = append(
		inputs,
		`'bGlnaHQgdw=='`,
		`'bGlnaHQgd28='`,
		`'bGlnaHQgd29y'`,
		// MySQL trims whitespace
		`'  \t\r\n  bGlnaHQgd28=  \n \t '`,
	)

	inputs = append(inputs, inputConversions...)
	for _, input := range inputConversions {
		inputs = append(inputs, "'"+base64.StdEncoding.EncodeToString([]byte(input))+"'")
	}

	for _, lhs := range inputs {
		yield(fmt.Sprintf("FROM_BASE64(%s)", lhs), nil, false)
		yield(fmt.Sprintf("TO_BASE64(%s)", lhs), nil, false)
	}
}

func Conversion(yield Query) {
	for _, lhs := range inputConversions {
		for _, rhs := range inputConversionTypes {
			yield(fmt.Sprintf("CAST(%s AS %s)", lhs, rhs), nil, false)
			yield(fmt.Sprintf("CONVERT(%s, %s)", lhs, rhs), nil, false)
			yield(fmt.Sprintf("CAST(CAST(%s AS JSON) AS %s)", lhs, rhs), nil, false)
		}
	}
}

func LargeDecimals(yield Query) {
	largepi := inputPi + inputPi

	for pos := 0; pos < len(largepi); pos++ {
		yield(fmt.Sprintf("%s.%s", largepi[:pos], largepi[pos:]), nil, false)
		yield(fmt.Sprintf("-%s.%s", largepi[:pos], largepi[pos:]), nil, false)
	}
}

func LargeIntegers(yield Query) {
	largepi := inputPi + inputPi

	for pos := 1; pos < len(largepi); pos++ {
		yield(largepi[:pos], nil, false)
		yield("-"+largepi[:pos], nil, false)
	}
}

func DecimalClamping(yield Query) {
	for pos := range len(inputPi) {
		for m := 0; m < min(len(inputPi), 67); m += 2 {
			for d := 0; d <= min(m, 33); d += 2 {
				yield(fmt.Sprintf("CAST(%s.%s AS DECIMAL(%d, %d))", inputPi[:pos], inputPi[pos:], m, d), nil, false)
			}
		}
	}
}

// JSONNumberComparison pins how JSON numbers compare. MySQL fixes a number's
// form when the document is built rather than when it is compared, so
// 9007199254740992.1 and 9007199254740993.0 are both the double
// 9007199254740992 and equal to that integer, while 9007199254740993 stayed an
// integer that no double holds and equals neither.
func JSONNumberComparison(yield Query) {
	numbers := []string{
		"1", "1.0", "1e0", "2", "0", "-0", "0.0", "-1", "-1.0",
		"9007199254740992", "9007199254740992.0", "9007199254740992.1", "9007199254740993", "9007199254740993.0",
		"0.1", "0.10000000000000000000001",
		"123456789012345678901234567890", "123456789012345678901234567891",
		"9223372036854775807", "9223372036854775808",
		"18446744073709551615", "18446744073709551616",
		"1e308", "1.5", "1.50",
		"9.373401039503115", "9.373401039503114", "7.952458273698010123097", "7.95245827369801",
		"1.0000000000000002", "1.0000000000000003", "1.0000000000000004", "1.00000000000000030000",
		"10000000000000003e-16", "0.12345678901234567", "1.4334335999999999", "1.4334336",
		"5.6843418860808027e-14", "5.684341886080803e-14",
	}

	for _, lhs := range numbers {
		for _, rhs := range numbers {
			yield(fmt.Sprintf("CAST('%s' AS JSON) = CAST('%s' AS JSON)", lhs, rhs), nil, false)
			yield(fmt.Sprintf("CAST('%s' AS JSON) < CAST('%s' AS JSON)", lhs, rhs), nil, false)
		}
	}
}

// JSONStoredNumbers covers numbers in documents MySQL builds and stores, read
// as MySQL prints them. A stored decimal prints digit for digit, so its text
// can carry digits no double holds and must not be read as a double.
func JSONStoredNumbers(yield Query) {
	numbers := []string{
		"CAST(1000000000000000 AS DECIMAL(17,1))",
		"9007199254740992", "9007199254740992e0", "9007199254740993", "CAST(9007199254740993.0 AS DECIMAL(17,1))",
		"1152921504606846976", "1152921504606846976e0", "CAST(1152921504606846976 AS DECIMAL(20,1))",
		"CAST(18446744073709551616 AS DECIMAL(20))", "1.5e0", "CAST(1.5 AS DECIMAL(3,2))",
		"1.7976931348623157e308", "1.7976931348623155e308", "-1.7976931348623157e308",
	}

	for _, lhs := range numbers {
		for _, rhs := range numbers {
			row := []sqltypes.Value{
				sqltypes.MakeTrusted(sqltypes.Expression, []byte("JSON_ARRAY("+lhs+")")),
				sqltypes.MakeTrusted(sqltypes.Expression, []byte("JSON_ARRAY("+rhs+")")),
			}
			yield("column0 = column1", row, false)
			yield("column0 < column1", row, false)
			yield(fmt.Sprintf("column0 = JSON_ARRAY(%s)", rhs), row, false)
			yield(fmt.Sprintf("column0 < JSON_ARRAY(%s)", rhs), row, false)
			yield(fmt.Sprintf("column0 IN (JSON_ARRAY(%s))", rhs), row, false)
			if rhs == lhs {
				yield("column0->'$[0]' + 0", row, false)
				yield("CAST(column0 AS CHAR)", row, false)
			}
		}
	}
}

var JSONStoredNumbers_Schema = []*querypb.Field{
	{
		Name:       "column0",
		Type:       sqltypes.TypeJSON,
		ColumnType: "JSON",
	},
	{
		Name:       "column1",
		Type:       sqltypes.TypeJSON,
		ColumnType: "JSON",
	},
}

// JSONStringComparison pins how JSON strings compare. MySQL compares their
// UTF-8 bytes, so a control character sorts before a space whatever its
// escape looks like, a quote sorts by its own byte rather than the backslash
// that escapes it, and a trailing space is never padded away.
func JSONStringComparison(yield Query) {
	strings := []string{
		`""`, `" "`, `"a"`, `"a "`, `"A"`, `"b"`, `"ab"`,
		`"\\n"`, `"\\t"`, `"\\u0001"`, `"\\\\"`, `"]"`, `"a\\"b"`, `"a#b"`,
		`"é"`, `"z"`, `"\\u00e9"`, `"日本"`,
	}

	for _, lhs := range strings {
		for _, rhs := range strings {
			yield(fmt.Sprintf("CAST('%s' AS JSON) = CAST('%s' AS JSON)", lhs, rhs), nil, false)
			yield(fmt.Sprintf("CAST('%s' AS JSON) < CAST('%s' AS JSON)", lhs, rhs), nil, false)
		}
	}
}

// JSONDoubleConversion covers doubles that the conversion to JSON prints in
// exponent form, which MySQL keeps as doubles that compare by value.
func JSONDoubleConversion(yield Query) {
	for _, d := range []string{"1e20", "1.5e15", "1e15", "1e-20", "123456789012345678e0", "-1e20"} {
		yield(fmt.Sprintf("CAST(%s AS JSON)", d), nil, false)
		yield(fmt.Sprintf("CAST(%s AS JSON) = CAST(%s AS JSON)", d, d), nil, false)
		yield(fmt.Sprintf("JSON_ARRAY(%s)", d), nil, false)
	}
	yield("CAST(1e20 AS JSON) = CAST(100000000000000000000 AS JSON)", nil, false)
	yield("CAST(1e20 AS JSON) = CAST('100000000000000000000' AS JSON)", nil, false)
}

// JSONTextDoubles covers doubles written out in JSON text. MySQL often reads
// them to a double other than the correctly rounded one, and then prints and
// compares the double it read, while a double written as SQL is read
// correctly: the same spelling can hold two different values. UNHEX reads the
// document's text, which is the double as MySQL prints it.
func JSONTextDoubles(yield Query) {
	for _, num := range []string{
		"9.373401039503115", "907820456.6878871", "-97850197.21336927", "22323.780221271709",
		"7.952458273698010123097", "-5001678.8730277932907349979", "32682596125924014.99384040696476537",
		"0.00000000000056378173515265162148", "-85542944950666963514162118608", "9495784086192452298075156",
		"685276831e210", "4.54827886204e-225", "9.755003974708891e271", "0.00000000000000000000021059834276",
		"-682093.3194e-224", "0.00000000000009739818150763633668228E+293", "4107408810066.08607026258e-01",
		"18446744073709551616", "1.0", "1e2", "-0.0", "0.1", "9007199254740992.1", "92851060.59457423",
		"0.9999999999999999", "0.9999999999999999e5",
	} {
		double := num
		if !strings.ContainsAny(num, "eE") {
			double += "e0"
		}
		yield(fmt.Sprintf("CAST('[%s]' AS JSON)", num), nil, false)
		yield(fmt.Sprintf("JSON_EXTRACT('[%s]', '$[0]') + 0", num), nil, false)
		yield(fmt.Sprintf("CAST('%s' AS JSON) = CAST(%s AS JSON)", num, double), nil, false)
		yield(fmt.Sprintf("JSON_EXTRACT('[%s]', '$[0]') = %s", num, double), nil, false)
		yield(fmt.Sprintf("UNHEX(CAST('%s' AS JSON))", num), nil, false)
	}
}

func BitwiseOperatorsUnary(yield Query) {
	for _, op := range []string{"~", "BIT_COUNT"} {
		for _, rhs := range inputBitwise {
			yield(fmt.Sprintf("%s(%s)", op, rhs), nil, false)
		}
	}
}

func BitwiseOperators(yield Query) {
	for _, op := range []string{"&", "|", "^", "<<", ">>"} {
		for _, lhs := range inputBitwise {
			for _, rhs := range inputBitwise {
				yield(fmt.Sprintf("%s %s %s", lhs, op, rhs), nil, false)
			}
		}

		for _, lhs := range inputConversions {
			for _, rhs := range inputConversions {
				yield(fmt.Sprintf("%s %s %s", lhs, op, rhs), nil, false)
			}
		}
	}
}

func WeightString(yield Query) {
	inputs := []string{
		`'foobar'`, `_latin1 'foobar'`,
		`'foobar' as char(12)`, `'foobar' as char(3)`, `'foobar' as binary(12)`, `'foobar' as binary(3)`,
		`'foobar' collate utf8mb4_bin as char(12)`, `'foobar' collate utf8mb4_bin as char(3)`,
		`'foobar' collate binary as char(12)`, `'foobar' collate binary as char(3)`,
		`_latin1 'foobar' as char(12)`, `_latin1 'foobar' as binary(12)`,
		`_binary 'foobar' as char(12)`, `_binary 'foobar' as binary(12)`,
		`1`, `-1`, `9223372036854775807`, `18446744073709551615`, `-9223372036854775808`,
		`1 as char(1)`, `-1 as char(1)`, `9223372036854775807 as char(1)`, `18446744073709551615 as char(1)`, `-9223372036854775808 as char(1)`,
		`1 as char(32)`, `-1 as char(32)`, `9223372036854775807 as char(32)`, `18446744073709551615 as char(32)`, `-9223372036854775808 as char(32)`,
		`1 as binary(1)`, `-1 as binary(1)`, `9223372036854775807 as binary(1)`, `18446744073709551615 as binary(1)`, `-9223372036854775808 as binary(1)`,
		`1 as binary(32)`, `-1 as binary(32)`, `9223372036854775807 as binary(32)`, `18446744073709551615 as binary(32)`, `-9223372036854775808 as binary(32)`,
		`1234.0`, `12340e0`,
		`0x1234`, `0x1234 as char(12)`, `0x1234 as char(2)`,
		`date'2000-01-01'`, `date'2000-01-01' as char(12)`, `date'2000-01-01' as char(2)`, `date'2000-01-01' as binary(12)`, `date'2000-01-01' as binary(2)`,
		`timestamp'2000-01-01 11:22:33'`, `timestamp'2000-01-01 11:22:33' as char(12)`, `timestamp'2000-01-01 11:22:33' as char(2)`, `timestamp'2000-01-01 11:22:33' as binary(12)`, `timestamp'2000-01-01 11:22:33' as binary(2)`,
		`timestamp'2000-01-01 11:22:33.123456'`, `timestamp'2000-01-01 11:22:33.123456' as char(12)`, `timestamp'2000-01-01 11:22:33.123456' as char(2)`, `timestamp'2000-01-01 11:22:33.123456' as binary(12)`, `timestamp'2000-01-01 11:22:33.123456' as binary(2)`,
		`time'-11:22:33'`, `time'-11:22:33' as char(12)`, `time'-11:22:33' as char(2)`, `time'-11:22:33' as binary(12)`, `time'-11:22:33' as binary(2)`,
		`time'11:22:33'`, `time'11:22:33' as char(12)`, `time'11:22:33' as char(2)`, `time'11:22:33' as binary(12)`, `time'11:22:33' as binary(2)`,
		`time'101:22:33'`, `time'101:22:33' as char(12)`, `time'101:22:33' as char(2)`, `time'101:22:33' as binary(12)`, `time'101:22:33' as binary(2)`,
		"cast(0 as json)", "cast(1 as json)",
		"cast(true as json)", "cast(false as json)",
		"cast('{}' as json)", "cast('[]' as json)",
		"cast('null' as json)", "cast('true' as json)", "cast('false' as json)",
		"cast('1' as json)", "cast('2' as json)", "cast('1.1' as json)", "cast('-1.1' as json)",
		"cast('9223372036854775807' as json)", "cast('18446744073709551615' as json)",
		// JSON strings
		"cast('\"foo\"' as json)", "cast('\"bar\"' as json)", "cast('invalid' as json)",
		// JSON binary values
		"cast(_binary' \"foo\"' as json)", "cast(_binary '\"bar\"' as json)",
		"cast(0xFF666F6F626172FF as json)", "cast(0x666F6F626172FF as json)",
		"cast(0b01 as json)", "cast(0b001 as json)",
		// JSON arrays
		"cast('[\"a\"]' as json)", "cast('[\"ab\"]' as json)",
		"cast('[\"ab\", \"cd\", \"ef\"]' as json)", "cast('[\"ab\", \"ef\"]' as json)",
		// JSON objects
		"cast('{\"a\": 1, \"b\": 2}' as json)", "cast('{\"b\": 2, \"a\": 1}' as json)",
		"cast('{\"c\": 1, \"b\": 2}' as json)", "cast('{\"b\": 2, \"c\": 1}' as json)",
		"cast(' \"b\": 2}' as json)", "cast('\"a\": 1' as json)",
		// JSON date, datetime & time
		"cast(date '2000-01-01' as json)", "cast(date '2000-01-02' as json)",
		"cast(timestamp '2000-01-01 12:34:58' as json)",
		"cast(time '12:34:56' as json)", "cast(time '12:34:58' as json)", "cast(time '5 12:34:58' as json)",
	}

	for _, i := range inputs {
		yield(fmt.Sprintf("WEIGHT_STRING(%s)", i), nil, false)
	}
}

func FloatFormatting(yield Query) {
	floats := []string{
		`18446744073709551615`,
		`9223372036854775807`,
		`0xff`, `0xffff`, `0xffffffff`,
		`0xffffffffffffffff`,
		`0xfffffffffffffffe`,
		`0xffffffffffffffff0`,
		`0x1fffffffffffffff`,
		"18446744073709540000e0",
	}

	for _, f := range floats {
		yield(f+" + 0.0e0", nil, false)
		yield("-"+f, nil, false)
	}

	for i := range 64 {
		v := uint64(1) << i
		yield(fmt.Sprintf("%d + 0.0e0", v), nil, false)
		yield(fmt.Sprintf("%d + 0.0e0", v+1), nil, false)
		yield(fmt.Sprintf("%d + 0.0e0", ^v), nil, false)
		yield(fmt.Sprintf("-%de0", v), nil, false)
		yield(fmt.Sprintf("-%de0", v+1), nil, false)
		yield(fmt.Sprintf("-%de0", ^v), nil, false)
	}
}

func UnderscoreAndPercentage(yield Query) {
	queries := []string{
		`'pokemon' LIKE 'poke%'`,
		`'pokemon' LIKE 'poke\%'`,
		`'poke%mon' LIKE 'poke\%mon'`,
		`'pokemon' LIKE 'poke\%mon'`,
		`'poke%mon' = 'poke%mon'`,
		`'poke\%mon' = 'poke%mon'`,
		`'poke%mon' = 'poke\%mon'`,
		`'poke\%mon' = 'poke\%mon'`,
		`'pokemon' LIKE 'poke_on'`,
		`'pokemon' LIKE 'poke\_on'`,
		`'poke_mon' LIKE 'poke\_mon'`,
		`'pokemon' LIKE 'poke\_mon'`,
		`'poke_mon' = 'poke_mon'`,
		`'poke\_mon' = 'poke_mon'`,
		`'poke_mon' = 'poke\_mon'`,
		`'poke\_mon' = 'poke\_mon'`,
	}
	for _, query := range queries {
		yield(query, nil, false)
	}
}

func Types(yield Query) {
	queries := []string{
		"1 > 3",
		"3 > 1",
		"-1 > -1",
		"1 = 1",
		"-1 = 1",
		"1 IN (1, -2, 3)",
		"1 LIKE 1",
		"-1 LIKE -1",
		"-1 LIKE 1",
		`"foo" IN ("bar", "FOO", "baz")`,
		`'pokemon' LIKE 'poke%'`,
		`(1, 2) = (1, 2)`,
		`1 = 'sad'`,
		`(1, 2) = (1, 3)`,
		`LEAST(0,0.0)`,
		`LEAST(0,1,0.0)`,
		`LEAST(0.0,0)`,
		`LEAST(0, 8446744073709551614)`,
		`"foobar"`,
		`X'444444'`,
		`_binary "foobar"`,
		`-0x0`,
	}

	for _, query := range queries {
		yield(query, nil, false)
	}
}

func Arithmetic(yield Query) {
	operators := []string{"+", "-", "*", "/", "DIV", "%", "MOD"}

	for _, op := range operators {
		for _, lhs := range inputConversions {
			for _, rhs := range inputConversions {
				yield(fmt.Sprintf("%s %s %s", lhs, op, rhs), nil, false)
			}
		}

		for _, lhs := range inputBitwise {
			for _, rhs := range inputBitwise {
				yield(fmt.Sprintf("%s %s %s", lhs, op, rhs), nil, false)
			}
		}
	}

	// DIV at the int64/uint64 boundaries. inputConversions has no unsigned
	// value at 2^63-1 or 2^63, and MySQL rejects -2^63 DIV -1 and -2^63 DIV 1.
	boundaries := []string{
		`CAST(9223372036854775807 AS UNSIGNED)`,
		`CAST(9223372036854775808 AS UNSIGNED)`,
		`-9223372036854775807`,
		`-9223372036854775808`,
		`-1`,
		`1`,
	}
	for _, lhs := range boundaries {
		for _, rhs := range boundaries {
			yield(fmt.Sprintf("%s DIV %s", lhs, rhs), nil, false)
		}
	}
}

func HexArithmetic(yield Query) {
	cases := []string{
		`0`, `1`, `1.0`, `0.0`, `1.0e0`, `0.0e0`,
		`X'00'`, `X'1234'`, `X'ff'`,
		`0x00`, `0x1`, `0x1234`,
		`0xff`, `0xffff`, `0xffffffff`, `0xffffffffffffffff`,
	}

	for _, lhs := range cases {
		for _, rhs := range cases {
			yield(fmt.Sprintf("%s + %s", lhs, rhs), nil, false)
			// compare with negative values too
			yield(fmt.Sprintf("-%s + -%s", lhs, rhs), nil, false)
		}
	}
}

func NumericTypes(yield Query) {
	numbers := []string{
		`1234`, `-1234`,
		`18446744073709551614`,
		`18446744073709551615`, // MaxUint64
		`18446744073709551616`,
		`-18446744073709551614`,
		`-18446744073709551615`, // -MaxUint64
		`-18446744073709551616`,
		`9223372036854775805`,
		`9223372036854775806`,
		`9223372036854775807`, // MaxInt64
		`9223372036854775808`, // -MinInt64
		`9223372036854775809`,
		`-9223372036854775805`,
		`-9223372036854775806`,
		`-9223372036854775807`, // -MaxInt64
		`-9223372036854775808`, // MinInt64
		`-9223372036854775809`,
		`18446744073709540000e0`,
	}

	for _, rhs := range numbers {
		yield(rhs, nil, false)
	}
}

func NegateArithmetic(yield Query) {
	cases := []string{
		`0`, `1`, `1.0`, `0.0`, `1.0e0`, `0.0e0`,
		`X'00'`, `X'1234'`, `X'ff'`,
		`0x00`, `0x1`, `0x1234`,
		`0xff`, `0xffff`, `0xffffffff`, `0xffffffffffffffff`,
		strconv.FormatUint(math.MaxUint64, 10),
		strconv.FormatUint(math.MaxInt64, 10),
		strconv.FormatInt(math.MinInt64, 10),
		`'foobar'`, `'FOOBAR'`,
	}

	for _, rhs := range cases {
		yield("- "+rhs, nil, false)
		yield("-"+rhs, nil, false)
	}

	for _, rhs := range inputConversions {
		yield("- "+rhs, nil, false)
		yield("-"+rhs, nil, false)
	}
}

func CollationOperations(yield Query) {
	cases := []string{
		"COLLATION('foobar')",
		"COLLATION(_latin1 'foobar')",
		"COLLATION(_utf8mb4 'foobar' COLLATE utf8mb4_general_ci)",
		"COLLATION('foobar' COLLATE utf8mb4_general_ci)",
		"COLLATION(_latin1 'foobar' COLLATE utf8mb4_general_ci)",
	}

	for _, expr := range cases {
		yield(expr, nil, false)
	}
}

func LikeComparison(yield Query) {
	left := append(inputConversions,
		`'foobar'`, `'FOOBAR'`,
		`'1234'`, `1234`,
		`_utf8mb4 'foobar' COLLATE utf8mb4_0900_as_cs`,
		`_utf8mb4 'FOOBAR' COLLATE utf8mb4_0900_as_cs`)

	right := append(left,
		`NULL`, `1`, `0`,
		`'foo%'`, `'FOO%'`, `'foo_ar'`, `'FOO_AR'`,
		`'12%'`, `'12_4'`,
		`_utf8mb4 'foo%' COLLATE utf8mb4_0900_as_cs`,
		`_utf8mb4 'FOO%' COLLATE utf8mb4_0900_as_cs`,
		`_utf8mb4 'foo_ar' COLLATE utf8mb4_0900_as_cs`,
		`_utf8mb4 'FOO_AR' COLLATE utf8mb4_0900_as_cs`)

	for _, lhs := range left {
		for _, rhs := range right {
			for _, op := range []string{"LIKE", "NOT LIKE"} {
				yield(fmt.Sprintf("%s %s %s", lhs, op, rhs), nil, false)
			}
		}
	}
}

func StrcmpComparison(yield Query) {
	inputs := append([]string{
		`'foobar'`, `'FOOBAR'`,
		`'1234'`, `1234`,
		`_utf8mb4 'foobar' COLLATE utf8mb4_0900_as_cs`,
		`_utf8mb4 'FOOBAR' COLLATE utf8mb4_0900_as_cs`,
		`_utf8mb4 'foobar' COLLATE utf8mb4_0900_as_ci`,
		`_utf8mb4 'FOOBAR' COLLATE utf8mb4_0900_as_ci`,
		`'foo%'`, `'FOO%'`, `'foo_ar'`, `'FOO_AR'`,
		`'12%'`, `'12_4'`, `'12x4'`, `'12$4'`,
		`_utf8mb4 '12_4' COLLATE utf8mb4_0900_as_cs`,
		`_utf8mb4 '12_4' COLLATE utf8mb4_0900_ai_ci`,
		`_utf8mb4 '12x4' COLLATE utf8mb4_0900_as_cs`,
		`_utf8mb4 '12x4' COLLATE utf8mb4_0900_ai_ci`,
		`_utf8mb4 '12$4' COLLATE utf8mb4_0900_as_cs`,
		`_utf8mb4 '12$4' COLLATE utf8mb4_0900_ai_ci`,
		`_utf8mb4 'foo%' COLLATE utf8mb4_0900_as_cs`,
		`_utf8mb4 'FOO%' COLLATE utf8mb4_0900_as_cs`,
		`_utf8mb4 'foo_ar' COLLATE utf8mb4_0900_as_cs`,
		`_utf8mb4 'FOO_AR' COLLATE utf8mb4_0900_as_cs`,
		`_utf8mb4 'foo%' COLLATE utf8mb4_0900_as_ci`,
		`_utf8mb4 'FOO%' COLLATE utf8mb4_0900_as_ci`,
		`_utf8mb4 'foo_ar' COLLATE utf8mb4_0900_as_ci`,
		`_utf8mb4 'FOO_AR' COLLATE utf8mb4_0900_as_ci`,
	}, inputConversions...)

	for _, lhs := range inputs {
		for _, rhs := range inputs {
			yield(fmt.Sprintf("STRCMP(%s, %s)", lhs, rhs), nil, false)
		}
	}
}

func MultiComparisons(yield Query) {
	numbers := []string{
		`NULL`, `0`, `-1`, `1`, `0.0`, `1.0`, `-1.0`, `1.0E0`, `-1.0E0`, `0.0E0`,
		strconv.FormatUint(math.MaxUint64, 10),
		strconv.FormatUint(math.MaxInt64, 10),
		strconv.FormatInt(math.MinInt64, 10),
		`CAST(0 AS UNSIGNED)`,
		`CAST(1 AS UNSIGNED)`,
		`CAST(2 AS UNSIGNED)`,
		`CAST(420 AS UNSIGNED)`,
		`'foobar'`, `'FOOBAR'`,
		`"0"`, `"-1"`, `"1"`,
		`_utf8mb4 'foobar'`, `_utf8mb4 'FOOBAR'`,
		`_binary '0'`, `_binary '-1'`, `_binary '1'`,
		`0x0`, `0x1`,
		"_utf8mb4 'Abc' COLLATE utf8mb4_0900_as_ci",
		"_utf8mb4 'aBC' COLLATE utf8mb4_0900_as_ci",
		"_utf8mb4 'ǍḄÇ' COLLATE utf8mb4_0900_as_ci",
		"_utf8mb4 'ÁḆĈ' COLLATE utf8mb4_0900_as_ci",
		"_utf8mb4 '\uA73A' COLLATE utf8mb4_0900_as_ci",
		"_utf8mb4 '\uA738' COLLATE utf8mb4_0900_as_ci",
		"_utf8mb4 '\uAC00' COLLATE utf8mb4_0900_as_ci",
		"_utf8mb4 '\u326E' COLLATE utf8mb4_0900_as_ci",
		"_utf8mb4 'の東京ノ' COLLATE utf8mb4_0900_as_cs",
		"_utf8mb4 'ノ東京の' COLLATE utf8mb4_0900_as_cs",
		"_utf8mb4 'の東京ノ' COLLATE utf8mb4_ja_0900_as_cs",
		"_utf8mb4 'ノ東京の' COLLATE utf8mb4_ja_0900_as_cs",
		"_utf8mb4 'の東京ノ' COLLATE utf8mb4_ja_0900_as_cs_ks",
		"_utf8mb4 'ノ東京の' COLLATE utf8mb4_ja_0900_as_cs_ks",
		`date'2024-02-18'`,
		`date'2023-02-01'`,
		`date'2100-02-01'`,
		`timestamp'2020-12-31 23:59:59'`,
		`timestamp'2025-01-01 00:00:00.123456'`,
		`time'23:59:59.5432'`,
		`time'120:59:59'`,
	}

	for _, method := range []string{"LEAST", "GREATEST"} {
		skip := func(arg []string) bool {
			skipCollations := false
			for _, a := range arg {
				if strings.Contains(a, "date'") || strings.Contains(a, "time'") || strings.Contains(a, "timestamp'") {
					skipCollations = true
					break
				}
			}
			return skipCollations
		}

		genSubsets(numbers, 2, func(arg []string) {
			skipCollations := skip(arg)
			yield(fmt.Sprintf("%s(%s, %s)", method, arg[0], arg[1]), nil, skipCollations)
			yield(fmt.Sprintf("%s(%s, %s)", method, arg[1], arg[0]), nil, skipCollations)
		})

		genSubsets(numbers, 3, func(arg []string) {
			skipCollations := skip(arg)
			yield(fmt.Sprintf("%s(%s, %s, %s)", method, arg[0], arg[1], arg[2]), nil, skipCollations)
			yield(fmt.Sprintf("%s(%s, %s, %s)", method, arg[2], arg[1], arg[0]), nil, skipCollations)
		})
	}
}

func IntervalStatement(yield Query) {
	inputs := []string{
		"-1", "0", "1", "2", "3", "0xFF", "1.1", "1.9", "1.1e0", "1.9e0",
		strconv.FormatUint(math.MaxUint64, 10),
		strconv.FormatUint(math.MaxInt64, 10),
		strconv.FormatUint(math.MaxInt64+1, 10),
		strconv.FormatInt(math.MinInt64, 10),
		"18446744073709551616",
		"-9223372036854775809",
		`"foobar"`, "NULL", "cast('invalid' as json)",
	}
	for _, base := range inputs {
		for _, arg1 := range inputs {
			for _, arg2 := range inputs {
				for _, arg3 := range inputs {
					yield(fmt.Sprintf("INTERVAL(%s, %s, %s, %s)", base, arg1, arg2, arg3), nil, false)
				}
			}
		}
	}
}

func IsStatement(yield Query) {
	left := []string{
		"NULL", "TRUE", "FALSE",
		`1`, `0`, `1.0`, `0.0`, `-1`, `666`,
		`"1"`, `"0"`, `"1.0"`, `"0.0"`, `"-1"`, `"666"`,
		`"POTATO"`, `""`, `" "`, `"    "`,
	}
	right := []string{
		"NULL",
		"NOT NULL",
		"TRUE",
		"NOT TRUE",
		"FALSE",
		"NOT FALSE",
	}

	for _, l := range left {
		for _, r := range right {
			yield(fmt.Sprintf("%s IS %s", l, r), nil, false)
		}
	}
}

func NotStatement(yield Query) {
	ops := []string{"NOT", "!"}
	for _, op := range ops {
		for _, i := range inputConversions {
			yield(fmt.Sprintf("%s %s", op, i), nil, false)
		}
	}
}

func LogicalStatement(yield Query) {
	ops := []string{"AND", "&&", "OR", "||", "XOR"}
	for _, op := range ops {
		for _, l := range inputConversions {
			for _, r := range inputConversions {
				yield(fmt.Sprintf("%s %s %s", l, op, r), nil, false)
			}
		}
	}
}

func TupleComparisons(yield Query) {
	elems := []string{"NULL", "-1", "0", "1"}
	operators := []string{"=", "!=", "<=>", "<", "<=", ">", ">="}

	var tuples []string
	perm(elems, func(t []string) {
		tuples = append(tuples, "("+strings.Join(t, ", ")+")")
	})

	for _, op := range operators {
		for i := 0; i < len(tuples); i++ {
			for j := 0; j < len(tuples); j++ {
				yield(fmt.Sprintf("%s %s %s", tuples[i], op, tuples[j]), nil, false)
			}
		}
	}
}

func Comparisons(yield Query) {
	operators := []string{"=", "!=", "<=>", "<", "<=", ">", ">="}
	for _, op := range operators {
		for _, l := range inputComparisonElement {
			for _, r := range inputComparisonElement {
				yield(fmt.Sprintf("%s %s %s", l, op, r), nil, false)
			}
		}

		for _, l := range inputConversions {
			for _, r := range inputConversions {
				yield(fmt.Sprintf("%s %s %s", l, op, r), nil, false)
			}
		}
	}
}

func JSONExtract(yield Query) {
	cases := []struct {
		Operator string
		Path     string
	}{
		{Operator: `->>`, Path: "$**.b"},
		{Operator: `->>`, Path: "$.c"},
		{Operator: `->>`, Path: "$.b[1].c"},
		{Operator: `->`, Path: "$.b[1].c"},
		{Operator: `->>`, Path: "$.b[1]"},
		{Operator: `->>`, Path: "$[0][0]"},
		{Operator: `->>`, Path: "$**[0]"},
		{Operator: `->>`, Path: "$.a[0]"},
		{Operator: `->>`, Path: "$[0].a[0]"},
		{Operator: `->>`, Path: "$**.a"},
		{Operator: `->>`, Path: "$[0][0][0].a"},
		{Operator: `->>`, Path: "$[*].b"},
		{Operator: `->>`, Path: "$[*].a"},
	}

	rows := []sqltypes.Value{
		mustJSON(`[ { "a": 1 }, { "a": 2 } ]`),
		mustJSON(`{ "a" : "foo", "b" : [ true, { "c" : 123, "c" : 456 } ] }`),
		mustJSON(`{ "a" : "foo", "b" : [ true, { "c" : "123" } ] }`),
		mustJSON(`{ "a" : "foo", "b" : [ true, { "c" : 123 } ] }`),
	}

	for _, tc := range cases {
		expr0 := fmt.Sprintf("column0%s'%s'", tc.Operator, tc.Path)
		expr1 := fmt.Sprintf("cast(json_unquote(json_extract(column0, '%s')) as char)", tc.Path)
		expr2 := fmt.Sprintf("cast(%s as char) <=> %s", expr0, expr1)

		for _, row := range rows {
			yield(expr0, []sqltypes.Value{row}, false)
			yield(expr1, []sqltypes.Value{row}, false)
			yield(expr2, []sqltypes.Value{row}, false)
		}
	}
}

var JSONExtract_Schema = []*querypb.Field{
	{
		Name:       "column0",
		Type:       sqltypes.TypeJSON,
		ColumnType: "JSON",
	},
}

func FnField(yield Query) {
	for _, s1 := range inputStrings {
		for _, s2 := range inputStrings {
			for _, s3 := range inputStrings {
				yield(fmt.Sprintf("FIELD(%s, %s, %s)", s1, s2, s3), nil, false)
			}
		}
	}

	for _, s1 := range radianInputs {
		for _, s2 := range radianInputs {
			for _, s3 := range radianInputs {
				yield(fmt.Sprintf("FIELD(%s, %s, %s)", s1, s2, s3), nil, false)
			}
		}
	}

	// Contains failing testcases
	for _, s1 := range inputStrings {
		for _, s2 := range radianInputs {
			for _, s3 := range inputStrings {
				yield(fmt.Sprintf("FIELD(%s, %s, %s)", s1, s2, s3), nil, false)
			}
		}
	}

	// Contains failing testcases
	for _, s1 := range inputBitwise {
		for _, s2 := range inputBitwise {
			for _, s3 := range inputBitwise {
				yield(fmt.Sprintf("FIELD(%s, %s, %s)", s1, s2, s3), nil, false)
			}
		}
	}

	mysqlDocSamples := []string{
		"FIELD('Bb', 'Aa', 'Bb', 'Cc', 'Dd', 'Ff')",
		"FIELD('Gg', 'Aa', 'Bb', 'Cc', 'Dd', 'Ff')",
	}
	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}
}

func FnElt(yield Query) {
	for _, s1 := range inputStrings {
		for _, n := range inputBitwise {
			yield(fmt.Sprintf("ELT(%s, %s)", n, s1), nil, false)
		}
	}

	for _, s1 := range inputStrings {
		for _, s2 := range inputStrings {
			for _, n := range inputBitwise {
				yield(fmt.Sprintf("ELT(%s, %s, %s)", n, s1, s2), nil, false)
			}
		}
	}

	validIndex := []string{
		"1",
		"2",
		"3",
	}
	for _, s1 := range inputStrings {
		for _, s2 := range inputStrings {
			for _, s3 := range inputStrings {
				for _, n := range validIndex {
					yield(fmt.Sprintf("ELT(%s, %s, %s, %s)", n, s1, s2, s3), nil, false)
				}
			}
		}
	}

	mysqlDocSamples := []string{
		"ELT(1, 'Aa', 'Bb', 'Cc', 'Dd')",
		"ELT(4, 'Aa', 'Bb', 'Cc', 'Dd')",
	}

	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}
}

func FnInsert(yield Query) {
	for _, s := range insertStrings {
		for _, ns := range insertStrings {
			for _, l := range inputBitwise {
				for _, p := range inputBitwise {
					yield(fmt.Sprintf("INSERT(%s, %s, %s, %s)", s, p, l, ns), nil, false)
				}
			}
		}
	}

	mysqlDocSamples := []string{
		"INSERT('Quadratic', 3, 4, 'What')",
		"INSERT('Quadratic', -1, 4, 'What')",
		"INSERT('Quadratic', 3, 100, 'What')",
	}

	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}
}

func FnLower(yield Query) {
	for _, str := range inputStrings {
		yield(fmt.Sprintf("LOWER(%s)", str), nil, false)
		yield(fmt.Sprintf("LCASE(%s)", str), nil, false)
	}
	yield(`LOWER(JSON_OBJECT('A', 'B')) = '{"a": "b"}'`, nil, false)
	yield(`LOWER(UPPER(JSON_ARRAY('a'))) = '["a"]'`, nil, false)
	// MySQL sets the binary flag on _bin results, so HEX compares the bytes. MySQL's
	// utf8mb4_bin lowercases KELVIN SIGN, but not capital ẞ or DESERET 𐐀.
	yield("HEX(LOWER(_utf8mb4 'A\u0178\u212a\u1e9e\U00010400' COLLATE utf8mb4_bin))", nil, false)
}

func FnUpper(yield Query) {
	for _, str := range inputStrings {
		yield(fmt.Sprintf("UPPER(%s)", str), nil, false)
		yield(fmt.Sprintf("UCASE(%s)", str), nil, false)
	}
	yield(`UPPER(JSON_OBJECT('a', 'b')) = '{"A": "B"}'`, nil, false)
	yield(`UPPER(JSON_OBJECT('a', 'b')) = '{"a": "b"}'`, nil, false)
	yield("UPPER(1) = '1.0'", nil, false)
	yield(`UPPER(LOWER(JSON_OBJECT('A', 'B'))) = '{"A": "B"}'`, nil, false)
	// MySQL sets the binary flag on _bin results, so HEX compares the bytes. MySQL's
	// utf8mb4_bin uppercases ÿ, dotless ı and final ς, but not ⱥ, ɐ, Georgian ა
	// or DESERET 𐐨.
	const binSample = "a\u00ff\u0131\u03c2\u2c65\u0250\u10d0\U00010428"
	const binSampleUpper = "A\u0178I\u03a3\u2c65\u0250\u10d0\U00010428"
	yield("HEX(UPPER(_utf8mb4 '"+binSample+"' COLLATE utf8mb4_bin))", nil, false)
	yield("UPPER(JSON_ARRAY('"+binSample+"')) = '[\""+binSampleUpper+"\"]'", nil, false)
}

func FnCharLength(yield Query) {
	for _, str := range inputStrings {
		yield(fmt.Sprintf("CHAR_LENGTH(%s)", str), nil, false)
		yield(fmt.Sprintf("CHARACTER_LENGTH(%s)", str), nil, false)
	}
}

func FnLength(yield Query) {
	for _, str := range inputStrings {
		yield(fmt.Sprintf("LENGTH(%s)", str), nil, false)
		yield(fmt.Sprintf("OCTET_LENGTH(%s)", str), nil, false)
	}
}

func FnBitLength(yield Query) {
	for _, str := range inputStrings {
		yield(fmt.Sprintf("BIT_LENGTH(%s)", str), nil, false)
	}
}

func FnAscii(yield Query) {
	for _, str := range inputStrings {
		yield(fmt.Sprintf("ASCII(%s)", str), nil, false)
	}
}

func FnReverse(yield Query) {
	for _, str := range inputStrings {
		yield(fmt.Sprintf("REVERSE(%s)", str), nil, false)
	}
}

func FnSpace(yield Query) {
	counts := []string{
		"0",
		"12",
		"23",
		"-1",
		"-12393128120",
		"-432766734237843674326423876243876234786",
		"'-432766734237843674326423876243876234786'",
		"432766734237843674326423876243876234786",
		"1073741825",
		"1.5",
		"-3.2",
		"'jhgjhg'",
		"6",
	}

	for _, c := range counts {
		yield(fmt.Sprintf("SPACE(%s)", c), nil, false)
	}
}

func FnOrd(yield Query) {
	for _, str := range inputStrings {
		yield(fmt.Sprintf("ORD(%s)", str), nil, false)
	}
}

func FnRepeat(yield Query) {
	counts := []string{"-1", "1.9", "3", "1073741825", "'1.9'"}
	for _, str := range inputStrings {
		for _, cnt := range counts {
			yield(fmt.Sprintf("REPEAT(%s, %s)", str, cnt), nil, false)
		}
	}
}

func FnLeft(yield Query) {
	counts := []string{"-1", "1.9", "3", "10", "'1.9'"}
	for _, str := range inputStrings {
		for _, cnt := range counts {
			yield(fmt.Sprintf("LEFT(%s, %s)", str, cnt), nil, false)
		}
	}
}

func FnLpad(yield Query) {
	counts := []string{"-1", "1.9", "3", "10", "'1.9'"}
	for _, str := range inputStrings {
		for _, cnt := range counts {
			for _, pad := range inputStrings {
				yield(fmt.Sprintf("LPAD(%s, %s, %s)", str, cnt, pad), nil, false)
			}
		}
	}
}

func FnRight(yield Query) {
	counts := []string{"-1", "1.9", "3", "10", "'1.9'"}
	for _, str := range inputStrings {
		for _, cnt := range counts {
			yield(fmt.Sprintf("RIGHT(%s, %s)", str, cnt), nil, false)
		}
	}
}

func FnRpad(yield Query) {
	counts := []string{"-1", "1.9", "3", "10", "'1.9'"}
	for _, str := range inputStrings {
		for _, cnt := range counts {
			for _, pad := range inputStrings {
				yield(fmt.Sprintf("RPAD(%s, %s, %s)", str, cnt, pad), nil, false)
			}
		}
	}
}

func FnLTrim(yield Query) {
	for _, str := range inputTrimStrings {
		yield(fmt.Sprintf("LTRIM(%s)", str), nil, false)
	}
}

func FnRTrim(yield Query) {
	for _, str := range inputTrimStrings {
		yield(fmt.Sprintf("RTRIM(%s)", str), nil, false)
	}
}

func FnTrim(yield Query) {
	for _, str := range inputTrimStrings {
		yield(fmt.Sprintf("TRIM(%s)", str), nil, false)
	}

	modes := []string{"LEADING", "TRAILING", "BOTH"}
	for _, str := range inputTrimStrings {
		for _, mode := range modes {
			yield(fmt.Sprintf("TRIM(%s FROM %s)", mode, str), nil, false)
		}
	}

	for _, str := range inputTrimStrings {
		for _, pat := range inputTrimStrings {
			yield(fmt.Sprintf("TRIM(%s FROM %s)", pat, str), nil, false)
			for _, mode := range modes {
				yield(fmt.Sprintf("TRIM(%s %s FROM %s)", mode, pat, str), nil, false)
			}
		}
	}
}

func FnSubstr(yield Query) {
	mysqlDocSamples := []string{
		`SUBSTRING('Quadratically',5)`,
		`SUBSTRING('foobarbar' FROM 4)`,
		`SUBSTRING('Quadratically',5,6)`,
		`SUBSTRING('Sakila', -3)`,
		`SUBSTRING('Sakila', -5, 3)`,
		`SUBSTRING('Sakila' FROM -4 FOR 2)`,
		`SUBSTR('Quadratically',5)`,
		`SUBSTR('foobarbar' FROM 4)`,
		`SUBSTR('Quadratically',5,6)`,
		`SUBSTR('Sakila', -3)`,
		`SUBSTR('Sakila', -5, 3)`,
		`SUBSTR('Sakila' FROM -4 FOR 2)`,
		`MID('Quadratically',5,6)`,
		`MID('Sakila', -5, 3)`,
	}

	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}

	for _, str := range inputStrings {
		for _, i := range radianInputs {
			yield(fmt.Sprintf("SUBSTRING(%s, %s)", str, i), nil, false)

			for _, j := range radianInputs {
				yield(fmt.Sprintf("SUBSTRING(%s, %s, %s)", str, i, j), nil, false)
			}
		}
	}
}

func FnLocate(yield Query) {
	mysqlDocSamples := []string{
		`LOCATE('bar', 'foobarbar')`,
		`LOCATE('xbar', 'foobar')`,
		`LOCATE('bar', 'foobarbar', 5)`,
		`INSTR('foobarbar', 'bar')`,
		`INSTR('xbar', 'foobar')`,
		`POSITION('bar' IN 'foobarbar')`,
		`POSITION('xbar' IN 'foobar')`,
	}

	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}

	for _, substr := range locateStrings {
		for _, str := range locateStrings {
			yield(fmt.Sprintf("LOCATE(%s, %s)", substr, str), nil, false)
			yield(fmt.Sprintf("INSTR(%s, %s)", str, substr), nil, false)
			yield(fmt.Sprintf("POSITION(%s IN %s)", str, substr), nil, false)

			for _, i := range radianInputs {
				yield(fmt.Sprintf("LOCATE(%s, %s, %s)", substr, str, i), nil, false)
			}
		}
	}
}

func FnReplace(yield Query) {
	cases := []string{
		`REPLACE('www.mysql.com', 'w', 'Ww')`,
		// MySQL doesn't do collation matching for replace, only
		// byte equivalence, but make sure to check.
		`REPLACE('straße', 'ss', 'b')`,
		`REPLACE('straße', 'ß', 'b')`,
		// From / to strings are converted into the collation of
		// the input string.
		`REPLACE('fooÿbar', _latin1 0xFF, _latin1 0xFE)`,
		// First occurrence is replaced
		`replace('fff', 'ff', 'gg')`,
	}

	for _, q := range cases {
		yield(q, nil, false)
	}

	for _, substr := range inputStrings {
		for _, str := range inputStrings {
			for _, i := range inputStrings {
				yield(fmt.Sprintf("REPLACE(%s, %s, %s)", substr, str, i), nil, false)
			}
		}
	}
}

func FnConcat(yield Query) {
	for _, str := range inputStrings {
		yield(fmt.Sprintf("CONCAT(%s)", str), nil, false)
	}

	for _, str1 := range inputConversions {
		for _, str2 := range inputConversions {
			yield(fmt.Sprintf("CONCAT(%s, %s)", str1, str2), nil, false)
		}
	}

	for _, str1 := range inputStrings {
		for _, str2 := range inputStrings {
			for _, str3 := range inputStrings {
				yield(fmt.Sprintf("CONCAT(%s, %s, %s)", str1, str2, str3), nil, false)
			}
		}
	}
}

func FnConcatWs(yield Query) {
	for _, str := range inputStrings {
		yield(fmt.Sprintf("CONCAT_WS(%s, NULL)", str), nil, false)
	}

	for _, str1 := range inputConversions {
		for _, str2 := range inputStrings {
			for _, str3 := range inputStrings {
				yield(fmt.Sprintf("CONCAT_WS(%s, %s, %s)", str1, str2, str3), nil, false)
			}
		}
	}

	for _, str1 := range inputStrings {
		for _, str2 := range inputConversions {
			for _, str3 := range inputStrings {
				yield(fmt.Sprintf("CONCAT_WS(%s, %s, %s)", str1, str2, str3), nil, false)
			}
		}
	}

	for _, str1 := range inputStrings {
		for _, str2 := range inputStrings {
			for _, str3 := range inputConversions {
				yield(fmt.Sprintf("CONCAT_WS(%s, %s, %s)", str1, str2, str3), nil, false)
			}
		}
	}
}

func FnChar(yield Query) {
	mysqlDocSamples := []string{
		`CHAR(77,121,83,81,'76')`,
		`CHAR(77,77.3,'77.3')`,
		`CHAR(77,121,83,81,'76' USING utf8mb4)`,
		`CHAR(77,77.3,'77.3' USING utf8mb4)`,
		`HEX(CHAR(1,0))`,
		`HEX(CHAR(256))`,
		`HEX(CHAR(1,0,0))`,
		`HEX(CHAR(256*256)`,
	}

	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}

	for _, i1 := range radianInputs {
		for _, i2 := range inputBitwise {
			for _, i3 := range inputConversions {
				yield(fmt.Sprintf("CHAR(%s, %s, %s)", i1, i2, i3), nil, false)
			}
		}
	}
}

func FnHex(yield Query) {
	for _, str := range inputStrings {
		yield(fmt.Sprintf("hex(%s)", str), nil, false)
	}

	for _, str := range inputConversions {
		yield(fmt.Sprintf("hex(%s)", str), nil, false)
	}

	for _, str := range inputBitwise {
		yield(fmt.Sprintf("hex(%s)", str), nil, false)
	}
}

func FnUnhex(yield Query) {
	inputs := make([]string, 0, 5+len(inputConversions)*2)
	inputs = append(
		inputs,
		`'f'`,
		`'fe'`,
		`'fea'`,
		`'666F6F626172'`,
		// MySQL trims whitespace
		`'  \t\r\n  4f  \n \t '`,
	)

	inputs = append(inputs, inputConversions...)
	for _, input := range inputConversions {
		inputs = append(inputs, "'"+hex.EncodeToString([]byte(input))+"'")
	}

	for _, lhs := range inputs {
		yield(fmt.Sprintf("UNHEX(%s)", lhs), nil, false)
	}
}

func InStatement(yield Query) {
	roots := append([]string(nil), inputBitwise...)
	roots = append(roots, inputComparisonElement...)

	genSubsets(roots, 3, func(inputs []string) {
		if !(bugs{}).CanCompare(inputs...) {
			return
		}
		yield(fmt.Sprintf("%s IN (%s, %s)", inputs[0], inputs[1], inputs[2]), nil, false)
		yield(fmt.Sprintf("%s IN (%s, %s)", inputs[2], inputs[1], inputs[0]), nil, false)
		yield(fmt.Sprintf("%s IN (%s, %s)", inputs[1], inputs[0], inputs[2]), nil, false)
		yield(fmt.Sprintf("%s IN (%s, %s, %s)", inputs[0], inputs[1], inputs[2], inputs[0]), nil, false)

		yield(fmt.Sprintf("%s NOT IN (%s, %s)", inputs[0], inputs[1], inputs[2]), nil, false)
		yield(fmt.Sprintf("%s NOT IN (%s, %s)", inputs[2], inputs[1], inputs[0]), nil, false)
		yield(fmt.Sprintf("%s NOT IN (%s, %s)", inputs[1], inputs[0], inputs[2]), nil, false)
		yield(fmt.Sprintf("%s NOT IN (%s, %s, %s)", inputs[0], inputs[1], inputs[2], inputs[0]), nil, false)
	})
}

func JSONComparisonDomains(yield Query) {
	domain := make([]string, 0, len(inputJSONComparisonDomainJSON)+len(inputJSONComparisonDomainScalars))
	domain = append(domain, inputJSONComparisonDomainJSON...)
	domain = append(domain, inputJSONComparisonDomainScalars...)

	for i, l := range domain {
		for j, a := range domain {
			for k, b := range domain {
				// Only yield combinations in which a JSON value participates:
				// the JSON-free ones are covered by the other generators.
				jsons := len(inputJSONComparisonDomainJSON)
				if i >= jsons && j >= jsons && k >= jsons {
					continue
				}
				yield(fmt.Sprintf("%s IN (%s, %s)", l, a, b), nil, false)
				yield(fmt.Sprintf("%s NOT IN (%s, %s)", l, a, b), nil, false)
				yield(fmt.Sprintf("%s BETWEEN %s AND %s", l, a, b), nil, false)
				yield(fmt.Sprintf("%s NOT BETWEEN %s AND %s", l, a, b), nil, false)
				yield(fmt.Sprintf("CASE %s WHEN %s THEN 1 WHEN %s THEN 2 ELSE 3 END", l, a, b), nil, false)
			}
		}
	}
}

func JSONComparisonDomainsTemporal(yield Query) {
	// Only constant operands here; JSONComparisonDomainsColumns covers the
	// column-position rules with a schema.
	dates := []string{
		`CAST('2020-01-01' AS DATE)`,
		`CAST('2020-01-01 12:00:00' AS DATETIME)`,
	}
	jsons := []string{`JSON_ARRAY()`, `JSON_OBJECT()`, `CAST('[]' AS JSON)`}

	for _, l := range dates {
		for _, j := range jsons {
			yield(fmt.Sprintf("%s BETWEEN %s AND '2021-01-01'", l, j), nil, false)
			yield(fmt.Sprintf("%s NOT BETWEEN %s AND '2021-01-01'", l, j), nil, false)
			yield(fmt.Sprintf("%s BETWEEN '2019-01-01' AND %s", l, j), nil, false)
			yield(fmt.Sprintf("'2020-01-01' BETWEEN %s AND %s", j, l), nil, false)
		}

		// A numeric operand moves the whole comparison off the DATETIME
		// domain onto DOUBLE, in any position.
		yield(l+" BETWEEN JSON_ARRAY() AND 99999999", nil, false)
		yield(l+" NOT BETWEEN JSON_ARRAY() AND 99999999", nil, false)
		yield(l+` BETWEEN 0 AND CAST('"2021-06-06"' AS JSON)`, nil, false)
		yield(l+` BETWEEN CAST(NULL AS SIGNED) AND CAST('"2021-06-06"' AS JSON)`, nil, false)
		yield(l+` BETWEEN 0.5 AND CAST('"2021-06-06"' AS JSON)`, nil, false)
		yield(l+` BETWEEN 0e0 AND CAST('"2021-06-06"' AS JSON)`, nil, false)
	}
	yield(`1 BETWEEN CAST('"2"' AS JSON) AND 5`, nil, false)
	yield(`0 BETWEEN CAST('true' AS JSON) AND 5`, nil, false)
	yield(`2020 BETWEEN CAST(CAST('2020-01-01' AS DATE) AS JSON) AND 99999999`, nil, false)

	// In the DATETIME domain a JSON operand converts from its serialized
	// text, quotes included: JSON numbers parse, JSON strings and JSON date
	// scalars fail to the zero date.
	yield(`CAST('2020-01-01' AS DATE) BETWEEN JSON_ARRAY() AND CAST('20210101' AS JSON)`, nil, false)
	yield(`CAST('2020-01-01' AS DATE) BETWEEN CAST('20200606' AS JSON) AND '2021-01-01'`, nil, false)
	yield(`CAST('2020-01-01' AS DATE) BETWEEN JSON_ARRAY() AND CAST(CAST('2021-01-01' AS DATE) AS JSON)`, nil, false)
	yield(`CAST('2020-01-01' AS DATE) BETWEEN JSON_ARRAY() AND CAST('"2021-06-06"' AS JSON)`, nil, false)

	// A declared JSON type participates in domain selection even when the
	// value is SQL NULL; an untyped NULL stays neutral. A DATE left operand
	// with a NULL bound is absent here: 8.0.28 answers it differently from
	// 8.0.34+, and TestJSONComparisonDomains pins the modern behavior.
	yield(`0 IN (CAST(NULL AS JSON), '0')`, nil, false)
	yield(`'a' BETWEEN CAST(NULL AS JSON) AND 'A'`, nil, false)
	yield(`'a' BETWEEN NULL AND 'A'`, nil, false)
	yield(`'a' BETWEEN CAST(NULL AS CHAR) AND 'A'`, nil, false)
	yield(`CAST('2020-01-01' AS DATE) BETWEEN CAST(NULL AS JSON) AND 0`, nil, false)
	yield(`CAST('2020-01-01' AS DATE) IN (CAST(NULL AS JSON), '2020-01-01')`, nil, false)

	// The IN domain compares every pair with genuine JSON semantics.
	yield(`0 IN (JSON_ARRAY(), '0.0')`, nil, false)
	yield(`0.0 IN (CAST('0' AS JSON))`, nil, false)
	yield(`'2020-1-1' IN (CAST('"2020-1-1"' AS JSON))`, nil, false)
	yield(`'B' IN (JSON_ARRAY(), 'b')`, nil, false)
	yield(`CAST('2020-01-01' AS DATE) IN (JSON_ARRAY(), CAST('2020-01-01' AS DATETIME))`, nil, false)
	yield(`CAST('2020-01-01' AS DATE) IN (CAST('2020-01-01' AS DATE), JSON_ARRAY())`, nil, false)
	yield(`(JSON_ARRAY(), 0) IN ((JSON_ARRAY(), '0'))`, nil, false)
	yield(`YEAR(CAST('2020-01-01' AS DATE)) IN ('2020', JSON_ARRAY())`, nil, false)
	yield(`YEAR(CAST('2020-01-01' AS DATE)) IN (2020, JSON_ARRAY())`, nil, false)

	// 0 is not '0' as JSON, so an element that returns NULL decides the IN.
	for _, null := range []string{
		"LENGTH(NULL)", "LOG(0, 1)", "POW(0, -1)", "FROM_BASE64('!')", "SHA2('a', 1)", "REGEXP_SUBSTR('abc', 'x')",
		"_binary 'a' << NULL", "UNHEX('z') << 1", "_binary 'a' & UNHEX('z')", "UNHEX('z') & _binary 'a'",
	} {
		yield(fmt.Sprintf(`(0 IN ('0', JSON_ARRAY(), %s)) + 1`, null), nil, false)
	}

	// A row that holds such an IN makes the IN of the rows NULL.
	yield(`((0 IN ('0', JSON_ARRAY(), NULL), 1) IN ((1, 1))) + 1`, nil, false)
	yield(`((1, 1) IN ((0 IN ('0', JSON_ARRAY(), NULL), 1))) + 1`, nil, false)

	// A simple CASE takes its comparison from the base.
	yield(`CASE CAST('20200101' AS JSON) WHEN CAST('2020-01-01' AS DATE) THEN 1 ELSE 0 END`, nil, false)
	yield(`CASE CAST('2020-01-01' AS DATE) WHEN CAST('20200101' AS JSON) THEN 1 ELSE 0 END`, nil, false)
	yield(`CASE CAST('2020-01-01' AS DATE) WHEN CAST('"20200101"' AS JSON) THEN 1 ELSE 0 END`, nil, false)
	yield(`CASE CAST('2020-01-01 00:00:00' AS DATETIME) WHEN CAST('20200101' AS JSON) THEN 1 ELSE 0 END`, nil, false)
	yield(`CASE CAST('10:00:00' AS TIME) WHEN CAST('100000' AS JSON) THEN 1 ELSE 0 END`, nil, false)
	yield(`(CASE CAST('"a"' AS JSON) WHEN 'a' THEN 1 END) + 1`, nil, false)

	// A DATE-typed composite operand selects the DATETIME domain. Only
	// DATE_ADD is exercised here: 8.0.x constant-folds COALESCE/IF/CASE/
	// GREATEST composites before selecting the domain while 8.4.x does not;
	// TestJSONComparisonDomains pins those to the 8.4.x behavior.
	yield(`DATE_ADD(CAST('2020-01-01' AS DATE), INTERVAL 0 DAY) BETWEEN JSON_ARRAY() AND '2021-01-01'`, nil, false)
	yield(`DATE_ADD(CAST('2020-01-01' AS DATE), INTERVAL 0 DAY) NOT BETWEEN JSON_ARRAY() AND '2021-01-01'`, nil, false)

	// A TIME expression does not select a temporal domain: with only JSON
	// and textual participants left, the domain falls back to strings.
	for _, j := range jsons {
		yield(fmt.Sprintf("CAST('12:00:00' AS TIME) BETWEEN %s AND '13:00:00'", j), nil, false)
		yield(fmt.Sprintf("CAST('12:00:00' AS TIME) NOT BETWEEN %s AND '13:00:00'", j), nil, false)
	}

	// TIME-typed composites do not select a temporal domain either.
	yield(`COALESCE(CAST('12:00:00' AS TIME), NULL) BETWEEN JSON_ARRAY() AND '13:00:00'`, nil, false)
	yield(`COALESCE(CAST('12:00:00' AS TIME), NULL) NOT BETWEEN JSON_ARRAY() AND '13:00:00'`, nil, false)
	yield(`GREATEST(CAST('12:00:00' AS TIME), CAST('11:00:00' AS TIME)) BETWEEN JSON_ARRAY() AND '13:00:00'`, nil, false)
	yield(`DATE_ADD(CAST('12:00:00' AS TIME), INTERVAL 0 SECOND) BETWEEN JSON_ARRAY() AND '13:00:00'`, nil, false)
}

// JSONComparisonDomainsColumns exercises the column-position rules of the
// comparison domains.
func JSONComparisonDomainsColumns(yield Query) {
	row := []sqltypes.Value{
		sqltypes.MakeTrusted(sqltypes.Time, []byte(`12:00:00`)),
		sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[]`)),
		sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)),
		sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`12:00:00`)),
		sqltypes.MakeTrusted(sqltypes.Int64, []byte(`0`)),
		sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`99999999`)),
		sqltypes.MakeTrusted(sqltypes.Int64, []byte(`99999999`)),
	}

	// A convertible constant bound activates the TIME column's per-pair
	// paths; without one the whole predicate compares as strings.
	yield(`column0 BETWEEN column1 AND '13:00:00'`, row, false)
	yield(`column0 NOT BETWEEN column1 AND '13:00:00'`, row, false)
	yield(`column0 BETWEEN column1 AND '99999999'`, row, false)
	yield(`column0 BETWEEN '11:00:00' AND column1`, row, false)
	yield(`column0 BETWEEN column1 AND 130000`, row, false)
	yield(`column0 BETWEEN 'zz' AND column1`, row, false)
	yield(`column0 BETWEEN column3 AND column1`, row, false)

	// A TIME column in a bound position gets no TIME treatment.
	yield(`column3 BETWEEN column1 AND column0`, row, false)

	// A DATE column selects the DATETIME domain for all pairs without a
	// numeric operand, and the per-pair field path with one.
	yield(`column2 BETWEEN column1 AND '2021-01-01'`, row, false)
	yield(`column2 NOT BETWEEN column1 AND '2021-01-01'`, row, false)
	yield(`column2 BETWEEN column1 AND 99999999`, row, false)
	yield(`column2 BETWEEN column1 AND column4`, row, false)

	// A temporal column with a row-dependent JSON bound and a numeric
	// participant compares numerically: the field-store and TIME
	// conversions apply only to bounds that are constant for one
	// execution, never to column bounds.
	yield(`column2 BETWEEN column5 AND 99999999`, row, false)
	yield(`column2 BETWEEN column5 AND column6`, row, false)
	yield(`column0 BETWEEN column1 AND 99999999`, row, false)
	yield(`column0 BETWEEN column1 AND column6`, row, false)
	yield(`column0 BETWEEN JSON_ARRAY() AND 18446744073709551615`, row, false)

	// IN with a JSON column compares every pair with JSON semantics.
	yield(`column4 IN (column1, '0')`, row, false)
	yield(`column2 IN (column1, '2020-1-1')`, row, false)
	yield(`column0 IN (column1, '12:00:00.0')`, row, false)
	yield(`column3 IN (column1, '12:00:00')`, row, false)

	// The IN type scan stops at the first element that is not constant for
	// one execution: a JSON element behind the stopper never selects JSON
	// comparison, and the stopper's own type still joins the scan.
	yield(`'12:00:00' IN (column0, JSON_ARRAY())`, row, false)
	yield(`'12:00:00' IN (JSON_ARRAY(), column0)`, row, false)
	yield(`'2020-1-1' IN (column2, JSON_ARRAY())`, row, false)
	yield(`'2020-01-01' IN (JSON_ARRAY(), column2)`, row, false)
	yield(`0 IN (column6, '0', JSON_ARRAY())`, row, false)

	// A typed JSON SQL NULL keeps steering the domain when child folding
	// erases the cast.
	yield(`column4 IN (CAST(NULL AS JSON), '0')`, row, false)
	yield(`column0 BETWEEN CAST(NULL AS JSON) AND 'A'`, row, false)

	// REGEXP_SUBSTR is NULL where nothing matches, whatever its arguments
	// declare.
	yield(`(0 IN ('0', JSON_ARRAY(), REGEXP_SUBSTR('abc', ISNULL(column3)))) + 1`, row, false)
}

// JSONComparisonDomainsNullColumns exercises declared types of columns and
// composites whose row values are SQL NULL: only the declaration can steer
// the comparison domain.
func JSONComparisonDomainsNullColumns(yield Query) {
	row := []sqltypes.Value{sqltypes.NULL, sqltypes.NULL}

	yield(`0 IN (column0, '0')`, row, false)
	yield(`'a' BETWEEN column0 AND 'A'`, row, false)
	yield(`0 IN (COALESCE(column0, NULL), '0')`, row, false)
	yield(`'a' BETWEEN COALESCE(column0, NULL) AND 'A'`, row, false)
	yield(`JSON_ARRAY() BETWEEN COALESCE(column1, NULL) AND '2021-01-01'`, row, false)
}

var JSONComparisonDomainsNullColumns_Schema = []*querypb.Field{
	{Name: "column0", Type: sqltypes.TypeJSON, ColumnType: "JSON"},
	{Name: "column1", Type: sqltypes.Date, ColumnType: "DATE"},
}

// JSONComparisonDomainsCompositeColumns exercises composites whose declared
// result type differs from the selected child's runtime representation.
func JSONComparisonDomainsCompositeColumns(yield Query) {
	row := []sqltypes.Value{
		sqltypes.MakeTrusted(sqltypes.TypeJSON, []byte(`[1]`)),
		sqltypes.NULL,
		sqltypes.MakeTrusted(sqltypes.Date, []byte(`2020-01-01`)),
		sqltypes.MakeTrusted(sqltypes.VarChar, []byte(`one`)),
	}

	yield(`0 IN (COALESCE(column0, column1), '0')`, row, false)
	yield(`COALESCE(column2, column1) BETWEEN JSON_ARRAY() AND '2021-01-01'`, row, false)
	yield(`0 IN (COALESCE(column0, JSON_CONTAINS_PATH(column0, column3, '$')), '0')`, row, false)
}

var JSONComparisonDomainsCompositeColumns_Schema = []*querypb.Field{
	{Name: "column0", Type: sqltypes.TypeJSON, ColumnType: "JSON"},
	{Name: "column1", Type: sqltypes.VarChar, ColumnType: "VARCHAR(64)", Charset: uint32(collations.CollationUtf8mb4ID)},
	{Name: "column2", Type: sqltypes.Date, ColumnType: "DATE"},
	{Name: "column3", Type: sqltypes.VarChar, ColumnType: "VARCHAR(16)", Charset: uint32(collations.CollationUtf8mb4ID)},
}

var JSONComparisonDomainsColumns_Schema = []*querypb.Field{
	{Name: "column0", Type: sqltypes.Time, ColumnType: "TIME"},
	{Name: "column1", Type: sqltypes.TypeJSON, ColumnType: "JSON"},
	{Name: "column2", Type: sqltypes.Date, ColumnType: "DATE"},
	{Name: "column3", Type: sqltypes.VarChar, ColumnType: "VARCHAR(64)", Charset: uint32(collations.CollationUtf8mb4ID)},
	{Name: "column4", Type: sqltypes.Int64, ColumnType: "BIGINT"},
	{Name: "column5", Type: sqltypes.TypeJSON, ColumnType: "JSON"},
	{Name: "column6", Type: sqltypes.Int64, ColumnType: "BIGINT"},
}

func FnNow(yield Query) {
	fns := []string{
		"NOW()", "CURRENT_TIMESTAMP()", "CURRENT_TIMESTAMP",
		"NOW(1)", "CURRENT_TIMESTAMP(1)",
		"LOCALTIME()", "LOCALTIME", "LOCALTIMESTAMP()", "LOCALTIMESTAMP",
		"LOCALTIME(1)", "LOCALTIMESTAMP(1)",
		"UTC_TIMESTAMP()", "UTC_TIMESTAMP",
		"UTC_TIMESTAMP(1)",
		"CURDATE()", "CURRENT_DATE()", "CURRENT_DATE",
		"UTC_TIME()", "UTC_TIME",
		"UTC_DATE()", "UTC_DATE",
		"UTC_TIME(1)",
		"CURTIME()", "CURRENT_TIME()", "CURRENT_TIME",
		"CURTIME(1)", "CURRENT_TIME(1)",
		"SYSDATE()", "SYSDATE(1)",
		"NOW(1)", "NOW(2)", "NOW(3)", "NOW(4)", "NOW(5)",
		"SYSDATE(1)", "SYSDATE(2)", "SYSDATE(3)", "SYSDATE(4)", "SYSDATE(5)",
	}
	for _, fn := range fns {
		yield(fn, nil, false)
	}
}

func FnInfo(yield Query) {
	fns := []string{
		"USER()", "CURRENT_USER()", "CURRENT_USER",
		"SESSION_USER()", "SYSTEM_USER()",
		"DATABASE()", "SCHEMA()",
		"VERSION()",
	}
	for _, fn := range fns {
		yield(fn, nil, false)
	}
}

func FnDateFormat(yield Query) {
	var buf strings.Builder
	for _, f := range dateFormats {
		buf.WriteByte('%')
		buf.WriteByte(f.c)
		buf.WriteByte(' ')
	}
	format := buf.String()

	for _, d := range inputConversions {
		yield(fmt.Sprintf("DATE_FORMAT(%s, %q)", d, format), nil, false)
	}
}

func FnConvertTz(yield Query) {
	timezoneInputs := []string{
		"UTC",
		"GMT",
		"America/New_York",
		"America/Los_Angeles",
		"Europe/London",
		"Europe/Amsterdam",
		"+00:00",
		"-00:00",
		"+01:00",
		"-01:00",
		"+02:00",
		"-02:00",
		"+14:00",
		"-13:00",
		"bogus",
	}
	for _, num1 := range inputConversions {
		for _, tzFrom := range timezoneInputs {
			for _, tzTo := range timezoneInputs {
				q := fmt.Sprintf("CONVERT_TZ(%s, '%s', '%s')", num1, tzFrom, tzTo)
				yield(q, nil, false)
			}
		}
	}
}

func FnDate(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("DATE(%s)", d), nil, false)
	}
}

func FnDayOfMonth(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("DAYOFMONTH(%s)", d), nil, false)
		yield(fmt.Sprintf("DAY(%s)", d), nil, false)
	}
}

func FnDayOfWeek(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("DAYOFWEEK(%s)", d), nil, false)
	}
}

func FnDayOfYear(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("DAYOFYEAR(%s)", d), nil, false)
	}
}

func FnFromUnixtime(yield Query) {
	var buf strings.Builder
	for _, f := range dateFormats {
		buf.WriteByte('%')
		buf.WriteByte(f.c)
		buf.WriteByte(' ')
	}
	format := buf.String()

	for _, d := range inputConversions {
		yield(fmt.Sprintf("FROM_UNIXTIME(%s)", d), nil, false)
		yield(fmt.Sprintf("FROM_UNIXTIME(%s, %q)", d, format), nil, false)
	}
}

func FnHour(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("HOUR(%s)", d), nil, false)
	}
}

func FnMakedate(yield Query) {
	for _, y := range inputConversions {
		for _, d := range inputConversions {
			yield(fmt.Sprintf("MAKEDATE(%s, %s)", y, d), nil, false)
		}
	}
}

func FnMaketime(yield Query) {
	// Don't use inputConversions for minutes as those are simplest
	// and otherwise we explode in test runtime.
	minutes := []string{
		"''", "0", "'3'", "59", "60", "0xFF666F6F626172FF", "18446744073709551615",
	}
	for _, h := range inputConversions {
		if !(bugs{}).MakeTimeValidHours(h) {
			continue
		}
		for _, m := range minutes {
			for _, s := range inputConversions {
				yield(fmt.Sprintf("MAKETIME(%s, %s, %s)", h, m, s), nil, false)
			}
		}
	}
}

func FnMicroSecond(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("MICROSECOND(%s)", d), nil, false)
	}
}

func FnMinute(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("MINUTE(%s)", d), nil, false)
	}
}

func FnMonth(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("MONTH(%s)", d), nil, false)
	}
}

func FnMonthName(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("MONTHNAME(%s)", d), nil, false)
	}
}

func FnLastDay(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("LAST_DAY(%s)", d), nil, false)
	}

	dates := []string{
		`DATE'2024-02-18'`,
		`DATE'2023-02-01'`,
		`DATE'2100-02-01'`,
		`TIMESTAMP'2020-12-31 23:59:59'`,
		`TIMESTAMP'2025-01-01 00:00:00'`,
		`'2000-02-01'`,
		`'2020-12-31 23:59:59'`,
		`'2025-01-01 00:00:00'`,
		`20250101`,
		`'20250101'`,
	}

	for _, d := range dates {
		yield(fmt.Sprintf("LAST_DAY(%s)", d), nil, false)
	}
}

func FnToDays(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("TO_DAYS(%s)", d), nil, false)
	}

	dates := []string{
		`DATE'0000-00-00'`,
		`0`,
		`'0000-00-00'`,
		`DATE'2023-09-03 00:00:00'`,
		`DATE'2023-09-03 07:00:00'`,
		`DATE'0000-00-00 00:00:00'`,
		`950501`,
		`'2007-10-07'`,
		`'2008-10-07'`,
		`'08-10-07'`,
		`'0000-01-01'`,
	}

	for _, d := range dates {
		yield(fmt.Sprintf("TO_DAYS(%s)", d), nil, false)
	}
}

func FnFromDays(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("FROM_DAYS(%s)", d), nil, false)
	}

	days := []string{
		"0",
		"1",
		"366",
		"365242",
		"3652424",
		"3652425",
		"3652500",
		"3652499",
		"730669",
	}

	for _, d := range days {
		yield(fmt.Sprintf("FROM_DAYS(%s)", d), nil, false)
	}
}

func FnSecToTime(yield Query) {
	for _, s := range inputConversions {
		yield(fmt.Sprintf("SEC_TO_TIME(%s)", s), nil, false)
	}

	mysqlDocSamples := []string{
		`SEC_TO_TIME(2378)`,
		`SEC_TO_TIME(2378) + 0`,
	}

	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}
}

func FnTimeToSec(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("TIME_TO_SEC(%s)", d), nil, false)
	}

	time := []string{
		`0`,
		`'00:00:00'`,
		`'22:23:00'`,
		`'00:39:38'`,
		`TIME'00:39:38'`,
		`TIME'102:39:38'`,
		`TIME'838:59:59'`,
		`TIME'-838:59:59'`,
		`'000220`,
		`'2003-09-03 00:39:38'`,
		`'2003-09-03'`,
	}

	for _, t := range time {
		yield(fmt.Sprintf("TIME_TO_SEC(%s)", t), nil, false)
	}
}

func FnToSeconds(yield Query) {
	for _, t := range inputConversions {
		yield(fmt.Sprintf("TO_SECONDS(%s)", t), nil, false)
	}

	timeInputs := []string{
		`DATE'0000-00-00'`,
		`0`,
		`'0000-00-00'`,
		`'00:00:00'`,
		`DATE'2023-09-03 00:00:00'`,
		`DATE'0000-00-00 00:00:00'`,
		`950501`,
		`'2007-10-07'`,
		`'0000-01-01'`,
		`TIME'00:00:00'`,
		`TIME'120:01:12'`,
	}

	for _, t := range timeInputs {
		yield(fmt.Sprintf("TO_SECONDS(%s)", t), nil, false)
	}

	mysqlDocSamples := []string{
		`TO_SECONDS(950501)`,
		`TO_SECONDS('2009-11-29')`,
		`TO_SECONDS('2009-11-29 13:43:32')`,
	}

	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}
}

func FnQuarter(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("QUARTER(%s)", d), nil, false)
	}
}

func FnSecond(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("SECOND(%s)", d), nil, false)
	}
}

func FnTime(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("TIME(%s)", d), nil, false)
	}
	times := []string{
		"'00:00:00'",
		"'asdadsasd'",
		"'312sadd'",
		"'11-12-23'",
		"'0000-11-23'",
		"'0-0-0'",
		"00:00",
		"00:00-00",
		"00:00:0:0:0:0",
		"00::00",
		"12::00",
		"'00000001'",
		"'11116656'",
	}

	for _, d := range times {
		yield(fmt.Sprintf("TIME(%s)", d), nil, false)
	}
}

func FnUnixTimestamp(yield Query) {
	yield("UNIX_TIMESTAMP()", nil, false)

	for _, d := range inputConversions {
		yield(fmt.Sprintf("UNIX_TIMESTAMP(%s)", d), nil, false)
		yield(fmt.Sprintf("UNIX_TIMESTAMP(%s) + 1", d), nil, false)
	}
}

func FnWeek(yield Query) {
	for i := range 16 {
		for _, d := range inputConversions {
			yield(fmt.Sprintf("WEEK(%s, %d)", d, i), nil, false)
		}
	}
	for _, d := range inputConversions {
		yield(fmt.Sprintf("WEEK(%s)", d), nil, false)
	}
}

func FnWeekDay(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("WEEKDAY(%s)", d), nil, false)
	}
}

func FnWeekOfYear(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("WEEKOFYEAR(%s)", d), nil, false)
	}
}

func FnYear(yield Query) {
	for _, d := range inputConversions {
		yield(fmt.Sprintf("YEAR(%s)", d), nil, false)
	}
}

func FnYearWeek(yield Query) {
	for i := range 8 {
		for _, d := range inputConversions {
			yield(fmt.Sprintf("YEARWEEK(%s, %d)", d, i), nil, false)
		}
	}
	for _, d := range inputConversions {
		yield(fmt.Sprintf("YEARWEEK(%s)", d), nil, false)
	}
}

func FnPeriodAdd(yield Query) {
	for _, p := range inputBitwise {
		for _, m := range inputBitwise {
			yield(fmt.Sprintf("PERIOD_ADD(%s, %s)", p, m), nil, false)
		}
	}
	for _, p := range inputPeriods {
		for _, m := range inputBitwise {
			yield(fmt.Sprintf("PERIOD_ADD(%s, %s)", p, m), nil, false)
		}
	}

	mysqlDocSamples := []string{
		`PERIOD_ADD(200801,2)`,
	}

	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}
}

func FnPeriodDiff(yield Query) {
	for _, p1 := range inputBitwise {
		for _, p2 := range inputBitwise {
			yield(fmt.Sprintf("PERIOD_DIFF(%s, %s)", p1, p2), nil, false)
		}
	}
	for _, p1 := range inputPeriods {
		for _, p2 := range inputPeriods {
			yield(fmt.Sprintf("PERIOD_DIFF(%s, %s)", p1, p2), nil, false)
		}
	}

	mysqlDocSamples := []string{
		`PERIOD_DIFF(200802,200703)`,
	}

	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}
}

func FnInetAton(yield Query) {
	for _, d := range ipInputs {
		yield(fmt.Sprintf("INET_ATON(%s)", d), nil, false)
	}
}

func FnInetNtoa(yield Query) {
	for _, d := range ipInputs {
		yield(fmt.Sprintf("INET_NTOA(%s)", d), nil, false)
		yield(fmt.Sprintf("INET_NTOA(INET_ATON(%s))", d), nil, false)
	}
}

func FnInet6Aton(yield Query) {
	for _, d := range ipInputs {
		yield(fmt.Sprintf("INET6_ATON(%s)", d), nil, false)
	}
}

func FnInet6Ntoa(yield Query) {
	for _, d := range ipInputs {
		yield(fmt.Sprintf("INET6_NTOA(%s)", d), nil, false)
		yield(fmt.Sprintf("INET6_NTOA(INET6_ATON(%s))", d), nil, false)
	}
}

func FnIsIPv4(yield Query) {
	for _, d := range ipInputs {
		yield(fmt.Sprintf("IS_IPV4(%s)", d), nil, false)
	}
}

func FnIsIPv4Compat(yield Query) {
	for _, d := range ipInputs {
		yield(fmt.Sprintf("IS_IPV4_COMPAT(%s)", d), nil, false)
		yield(fmt.Sprintf("IS_IPV4_COMPAT(INET6_ATON(%s))", d), nil, false)
	}
}

func FnIsIPv4Mapped(yield Query) {
	for _, d := range ipInputs {
		yield(fmt.Sprintf("IS_IPV4_MAPPED(%s)", d), nil, false)
		yield(fmt.Sprintf("IS_IPV4_MAPPED(INET6_ATON(%s))", d), nil, false)
	}
}

func FnIsIPv6(yield Query) {
	for _, d := range ipInputs {
		yield(fmt.Sprintf("IS_IPV6(%s)", d), nil, false)
	}
}

func FnBinToUUID(yield Query) {
	args := []string{
		"NULL",
		"-1",
		"0",
		"1",
		"2",
		"''",
		"'-1'",
		"'0'",
		"'1'",
		"'2'",
	}
	for _, d := range uuidInputs {
		yield(fmt.Sprintf("BIN_TO_UUID(%s)", d), nil, false)
	}

	for _, d := range uuidInputs {
		for _, a := range args {
			yield(fmt.Sprintf("BIN_TO_UUID(%s, %s)", d, a), nil, false)
		}
	}
}

func FnIsUUID(yield Query) {
	for _, d := range uuidInputs {
		yield(fmt.Sprintf("IS_UUID(%s)", d), nil, false)
	}
}

func FnUUID(yield Query) {
	yield("LENGTH(UUID())", nil, false)
	yield("COLLATION(UUID())", nil, false)
	yield("IS_UUID(UUID())", nil, false)
	yield("LENGTH(UUID_TO_BIN(UUID())", nil, false)
}

func FnUUIDToBin(yield Query) {
	args := []string{
		"NULL",
		"-1",
		"0",
		"1",
		"2",
		"''",
		"'-1'",
		"'0'",
		"'1'",
		"'2'",
	}
	for _, d := range uuidInputs {
		yield(fmt.Sprintf("UUID_TO_BIN(%s)", d), nil, false)
	}

	for _, d := range uuidInputs {
		for _, a := range args {
			yield(fmt.Sprintf("UUID_TO_BIN(%s, %s)", d, a), nil, false)
		}
	}
}

func DateMath(yield Query) {
	dates := []string{
		`DATE'2018-05-01'`,
		`TIMESTAMP'2020-12-31 23:59:59'`,
		`TIMESTAMP'2025-01-01 00:00:00'`,
		`'2018-05-01'`,
		`'2020-12-31 23:59:59'`,
		`'2025-01-01 00:00:00'`,
		`20250101`,
		`'pokemon trainers'`,
		`'20250101'`,
	}
	intervalValues := []string{
		`1`, `'1:1'`, `'1 1:1:1'`, `'-1 10'`, `'1 10'`, `31`, `30`, `'1.999999'`, `1.999`, `'1.999'`,
		`'1:1:1:1'`, `'1:1 1:1'`, `'-1:10'`, `'1:10'`, `1.5`, `1.5000`, `6/4`, `'6/4'`, `1.5e0`, `1.5000e0`,
		`CAST(6/4 AS DECIMAL(3,1))`, `CAST(6/4 AS DECIMAL(3,0))`, `1e0`, `'1.0'`, `'1.0foobar'`,
	}
	mysqlDocSamples := []string{
		`DATE_ADD(DATE'2018-05-01',INTERVAL 1 DAY)`,
		`DATE_SUB(DATE'2018-05-01',INTERVAL 1 YEAR)`,
		`DATE_ADD(TIMESTAMP'2020-12-31 23:59:59', INTERVAL 1 SECOND)`,
		`DATE_ADD(TIMESTAMP'2018-12-31 23:59:59', INTERVAL 1 DAY)`,
		`DATE_ADD(TIMESTAMP'2100-12-31 23:59:59', INTERVAL '1:1' MINUTE_SECOND)`,
		`DATE_SUB(TIMESTAMP'2025-01-01 00:00:00', INTERVAL '1 1:1:1' DAY_SECOND)`,
		`DATE_ADD(TIMESTAMP'1900-01-01 00:00:00', INTERVAL '-1 10' DAY_HOUR)`,
		`DATE_SUB(DATE'1998-01-02', INTERVAL 31 DAY)`,
		`DATE_ADD(TIMESTAMP'1992-12-31 23:59:59.000002', INTERVAL '1.999999' SECOND_MICROSECOND)`,
		`DATE_ADD(DATE'2024-03-30', INTERVAL 1 MONTH)`,
		`DATE_ADD(DATE'2024-03-31', INTERVAL 1 MONTH)`,
		`TIMESTAMPADD(MINUTE, 1, '2003-01-02')`,
		`TIMESTAMPADD(WEEK,1,'2003-01-02')`,
		`TIMESTAMPADD(MONTH, 1, DATE '2024-03-30')`,
		`TIMESTAMPADD(MONTH, 1, DATE '2024-03-31')`,
	}

	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}

	for _, d := range dates {
		for _, i := range inputIntervals {
			for _, v := range intervalValues {
				yield(fmt.Sprintf("DATE_ADD(%s, INTERVAL %s %s)", d, v, i), nil, false)
				yield(fmt.Sprintf("DATE_SUB(%s, INTERVAL %s %s)", d, v, i), nil, false)
				yield(fmt.Sprintf("TIMESTAMPADD(%v, %s, %s)", i, v, d), nil, false)
			}
		}
	}
}

func RegexpLike(yield Query) {
	mysqlDocSamples := []string{
		`'Michael!' REGEXP '.*'`,
		`'Michael!' RLIKE '.*'`,
		`'Michael!' NOT REGEXP '.*'`,
		`'Michael!' NOT RLIKE '.*'`,
		`'new*\n*line' REGEXP 'new\\*.\\*line'`,
		`'a' REGEXP '^[a-d]'`,
		`REGEXP_LIKE('CamelCase', 'CAMELCASE')`,
		`REGEXP_LIKE('CamelCase', 'CAMELCASE' COLLATE utf8mb4_0900_as_cs)`,
		`REGEXP_LIKE('abc', 'ABC'`,
		`REGEXP_LIKE('abc', 'ABC', 'c')`,
		`REGEXP_LIKE(1234, 12)`,
		`REGEXP_LIKE(1234, 12, 'c')`,
		`' '  REGEXP '[[:blank:]]'`,
		`'\t' REGEXP '[[:blank:]]'`,
		`' '  REGEXP '[[:space:]]'`,
		`'\t' REGEXP '[[:space:]]'`,
		`_latin1 0xFF regexp _latin1 '[[:lower:]]' COLLATE latin1_bin`,
		`_koi8r  0xFF regexp _koi8r  '[[:lower:]]' COLLATE koi8r_bin`,
		`_latin1 0xFF regexp _latin1 '[[:upper:]]' COLLATE latin1_bin`,
		`_koi8r  0xFF regexp _koi8r  '[[:upper:]]' COLLATE koi8r_bin`,
		`_latin1 0xF7 regexp _latin1 '[[:alpha:]]'`,
		`_koi8r  0xF7 regexp _koi8r  '[[:alpha:]]'`,
		`_latin1'a' regexp _latin1'A' collate latin1_general_ci`,
		`_latin1'a' regexp _latin1'A' collate latin1_bin`,

		`_latin1 'ÿ' regexp _utf8mb4 'ÿ'`,
		`_utf8mb4 'ÿ' regexp _latin1 'ÿ'`,
		`convert('ÿ' as char character set latin1) regexp _utf8mb4 'ÿ'`,
		`_utf8mb4 'ÿ' regexp convert('ÿ' as char character set latin1)`,

		`'a' regexp '\\p{alphabetic}'`,
		`'a' regexp '\\P{alphabetic}'`,
		`'👌🏾regexp '\\p{Emoji}\\p{Emoji_modifier}'`,
		`'a' regexp '\\p{Lowercase_letter}'`,
		`'a' regexp '\\p{Uppercase_letter}'`,
		`'A' regexp '\\p{Lowercase_letter}'`,
		`'A' regexp '\\p{Uppercase_letter}'`,
		`'a' collate utf8mb4_0900_as_cs regexp '\\p{Lowercase_letter}'`,
		`'A' collate utf8mb4_0900_as_cs regexp '\\p{Lowercase_letter}'`,
		`'a' collate utf8mb4_0900_as_cs regexp '\\p{Uppercase_letter}'`,
		`'A' collate utf8mb4_0900_as_cs regexp '\\p{Uppercase_letter}'`,
		`0xff REGEXP 0xff`,
		`0xff REGEXP 0xfe`,
		`cast(time '12:34:58' as json) REGEXP 0xff`,
	}

	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}

	for _, i := range regexInputs {
		for _, p := range regexInputs {
			yield(fmt.Sprintf("%s REGEXP %s", i, p), nil, false)
			yield(fmt.Sprintf("%s NOT REGEXP %s", i, p), nil, false)
			for _, m := range regexMatchStrings {
				yield(fmt.Sprintf("REGEXP_LIKE(%s, %s, %s)", i, p, m), nil, false)
			}
		}
	}
}

func RegexpInstr(yield Query) {
	mysqlDocSamples := []string{
		`REGEXP_INSTR('Michael!', '.*')`,
		`REGEXP_INSTR('new*\n*line', 'new\\*.\\*line')`,
		`REGEXP_INSTR('a', '^[a-d]')`,
		`REGEXP_INSTR('CamelCase', 'CAMELCASE')`,
		`REGEXP_INSTR('CamelCase', 'CAMELCASE' COLLATE utf8mb4_0900_as_cs)`,
		`REGEXP_INSTR('abc', 'ABC'`,
		`REGEXP_INSTR('abc', 'ABC', 'c')`,
		`REGEXP_INSTR('0', '0', 1, 0)`,
		`REGEXP_INSTR(' ', '[[:blank:]]')`,
		`REGEXP_INSTR('\t', '[[:blank:]]')`,
		`REGEXP_INSTR(' ', '[[:space:]]')`,
		`REGEXP_INSTR('\t', '[[:space:]]')`,
		`REGEXP_INSTR(_latin1 0xFF, _latin1 '[[:lower:]]' COLLATE latin1_bin)`,
		`REGEXP_INSTR(_koi8r  0xFF, _koi8r  '[[:lower:]]' COLLATE koi8r_bin)`,
		`REGEXP_INSTR(_latin1 0xFF, _latin1 '[[:upper:]]' COLLATE latin1_bin)`,
		`REGEXP_INSTR(_koi8r  0xFF, _koi8r  '[[:upper:]]' COLLATE koi8r_bin)`,
		`REGEXP_INSTR(_latin1 0xF7, _latin1 '[[:alpha:]]')`,
		`REGEXP_INSTR(_koi8r  0xF7, _koi8r  '[[:alpha:]]')`,
		`REGEXP_INSTR(_latin1'a', _latin1'A' collate latin1_general_ci)`,
		`REGEXP_INSTR(_latin1'a', _latin1'A' collate latin1_bin)`,
		`REGEXP_INSTR('a', '\\p{alphabetic}')`,
		`REGEXP_INSTR('a', '\\P{alphabetic}')`,
		`REGEXP_INSTR('👌🏾, '\\p{Emoji}\\p{Emoji_modifier}')`,
		`REGEXP_INSTR('a', '\\p{Lowercase_letter}')`,
		`REGEXP_INSTR('a', '\\p{Uppercase_letter}')`,
		`REGEXP_INSTR('A', '\\p{Lowercase_letter}')`,
		`REGEXP_INSTR('A', '\\p{Uppercase_letter}')`,
		`REGEXP_INSTR('a', collate utf8mb4_0900_as_cs regexp '\\p{Lowercase_letter}')`,
		`REGEXP_INSTR('A', collate utf8mb4_0900_as_cs regexp '\\p{Lowercase_letter}')`,
		`REGEXP_INSTR('a', collate utf8mb4_0900_as_cs regexp '\\p{Uppercase_letter}')`,
		`REGEXP_INSTR('A', collate utf8mb4_0900_as_cs regexp '\\p{Uppercase_letter}')`,
		`REGEXP_INSTR('dog cat dog', 'dog')`,
		`REGEXP_INSTR('dog cat dog', 'dog', 2)`,
		`REGEXP_INSTR('dog cat dog', 'dog', 1, 1)`,
		`REGEXP_INSTR('dog cat dog', 'dog', 1, 1, 0)`,
		`REGEXP_INSTR('dog cat dog', 'dog', 1, 1, 1)`,
		`REGEXP_INSTR('dog cat dog', 'DOG', 1, 1, 1, 'i')`,
		`REGEXP_INSTR('dog cat dog', 'DOG', 1, 1, 1, 'c')`,
		`REGEXP_INSTR('dog cat dog', 'dog', 1, 2)`,
		`REGEXP_INSTR('dog cat dog', 'dog', 1, 2, 0)`,
		`REGEXP_INSTR('dog cat dog', 'dog', 1, 2, 1)`,
		`REGEXP_INSTR('dog cat dog', 'DOG', 1, 2, 1, 'i')`,
		`REGEXP_INSTR('dog cat dog', 'DOG', 1, 2, 1, 'c')`,
		`REGEXP_INSTR('aa aaa aaaa', 'a{2}')`,
		`REGEXP_INSTR('aa aaa aaaa', 'a{4}')`,
		`REGEXP_INSTR(1234, 12)`,
		`REGEXP_INSTR(1234, 12, 1)`,
		`REGEXP_INSTR(1234, 12, 100)`,
		`REGEXP_INSTR(1234, 12, 1, 1)`,
		`REGEXP_INSTR(1234, 12, 1, 1, 1)`,
		`REGEXP_INSTR(1234, 12, 1, 1, 1, 'c')`,
		`REGEXP_INSTR('', ' ', 1000)`,
		`REGEXP_INSTR(' ', ' ', 1000)`,
		`REGEXP_INSTR(NULL, 'DOG', 1, 2, 1, 'c')`,
		`REGEXP_INSTR('dog cat dog', NULL, 1, 2, 1, 'c')`,
		`REGEXP_INSTR('dog cat dog', 'DOG', NULL, 2, 1, 'c')`,
		`REGEXP_INSTR('dog cat dog', 'DOG', 1, NULL, 1, 'c')`,
		`REGEXP_INSTR('dog cat dog', 'DOG', 1, 2, NULL, 'c')`,
		`REGEXP_INSTR('dog cat dog', 'DOG', 1, 2, 1, NULL)`,

		`REGEXP_INSTR('dog cat dog', NULL, 1, 2, 1, 'c')`,
		`REGEXP_INSTR('dog cat dog', _latin1 'DOG', NULL, 2, 1, 'c')`,
		`REGEXP_INSTR('dog cat dog', _latin1 'DOG', 1, NULL, 1, 'c')`,
		`REGEXP_INSTR('dog cat dog', _latin1 'DOG', 1, 2, NULL, 'c')`,
		`REGEXP_INSTR('dog cat dog', _latin1 'DOG', 1, 2, 1, NULL)`,
	}

	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}
}

func RegexpSubstr(yield Query) {
	mysqlDocSamples := []string{
		`REGEXP_SUBSTR('Michael!', '.*')`,
		`REGEXP_SUBSTR('new*\n*line', 'new\\*.\\*line')`,
		`REGEXP_SUBSTR('a', '^[a-d]')`,
		`REGEXP_SUBSTR('CamelCase', 'CAMELCASE')`,
		`REGEXP_SUBSTR('CamelCase', 'CAMELCASE' COLLATE utf8mb4_0900_as_cs)`,
		`REGEXP_SUBSTR('abc', 'ABC'`,
		`REGEXP_SUBSTR(' ', '[[:blank:]]')`,
		`REGEXP_SUBSTR('\t', '[[:blank:]]')`,
		`REGEXP_SUBSTR(' ', '[[:space:]]')`,
		`REGEXP_SUBSTR('\t', '[[:space:]]')`,
		`REGEXP_SUBSTR(_latin1'a', _latin1'A' collate latin1_general_ci)`,
		`REGEXP_SUBSTR(_latin1'a', _latin1'A' collate latin1_bin)`,
		`REGEXP_SUBSTR('a', '\\p{alphabetic}')`,
		`REGEXP_SUBSTR('a', '\\P{alphabetic}')`,
		`REGEXP_SUBSTR('👌🏾, '\\p{Emoji}\\p{Emoji_modifier}')`,
		`REGEXP_SUBSTR('a', '\\p{Lowercase_letter}')`,
		`REGEXP_SUBSTR('a', '\\p{Uppercase_letter}')`,
		`REGEXP_SUBSTR('A', '\\p{Lowercase_letter}')`,
		`REGEXP_SUBSTR('A', '\\p{Uppercase_letter}')`,
		`REGEXP_SUBSTR('a', collate utf8mb4_0900_as_cs regexp '\\p{Lowercase_letter}')`,
		`REGEXP_SUBSTR('A', collate utf8mb4_0900_as_cs regexp '\\p{Lowercase_letter}')`,
		`REGEXP_SUBSTR('a', collate utf8mb4_0900_as_cs regexp '\\p{Uppercase_letter}')`,
		`REGEXP_SUBSTR('A', collate utf8mb4_0900_as_cs regexp '\\p{Uppercase_letter}')`,
		`REGEXP_SUBSTR('dog cat dog', 'dog')`,
		`REGEXP_SUBSTR('dog cat dog', 'dog', 2)`,
		`REGEXP_SUBSTR('dog cat dog', 'dog', 1, 1)`,
		`REGEXP_SUBSTR('dog cat dog', 'DOG', 1, 1, 'i')`,
		`REGEXP_SUBSTR('dog cat dog', 'DOG', 1, 1, 'c')`,
		`REGEXP_SUBSTR('dog cat dog', 'dog', 1, 2)`,
		`REGEXP_SUBSTR('dog cat dog', 'DOG', 1, 2, 'i')`,
		`REGEXP_SUBSTR('dog cat dog', 'DOG', 1, 2, 'c')`,
		`REGEXP_SUBSTR('aa aaa aaaa', 'a{2}')`,
		`REGEXP_SUBSTR('aa aaa aaaa', 'a{4}')`,
		`REGEXP_SUBSTR(1234, 12)`,
		`REGEXP_SUBSTR(1234, 12, 1)`,
		`REGEXP_SUBSTR(1234, 12, 100)`,
		`REGEXP_SUBSTR(1234, 12, 1, 1)`,
		`REGEXP_SUBSTR(1234, 12, 1, 1, 'c')`,

		`REGEXP_SUBSTR(NULL, 'DOG', 1, 1, 'i')`,
		`REGEXP_SUBSTR('dog cat dog', NULL, 1, 1, 'i')`,
		`REGEXP_SUBSTR('dog cat dog', 'DOG', NULL, 1, 'i')`,
		`REGEXP_SUBSTR('dog cat dog', 'DOG', 1, NULL, 'i')`,
		`REGEXP_SUBSTR('dog cat dog', 'DOG', 1, 1, NULL)`,

		`REGEXP_SUBSTR(NULL, '[', 1, 1, 'i')`,
		`REGEXP_SUBSTR('dog cat dog', '[', NULL, 1, 'i')`,
		`REGEXP_SUBSTR('dog cat dog', '[', 1, NULL, 'i')`,
		`REGEXP_SUBSTR('dog cat dog', '[', 1, 1, NULL)`,

		`REGEXP_SUBSTR('dog cat dog', 'DOG', 0, 1, 'i')`,
		`REGEXP_SUBSTR('dog cat dog', 'DOG', -1, 1, 'i')`,
		`REGEXP_SUBSTR('dog cat dog', 'DOG', 100, 1, 'i')`,
		`REGEXP_SUBSTR('dog cat dog', 'DOG', 1, 1, 0)`,

		`REGEXP_SUBSTR(' ', ' ', 1)`,
		`REGEXP_SUBSTR(' ', ' ', 2)`,
		`REGEXP_SUBSTR(' ', ' ', 3)`,
	}

	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}
}

func RegexpReplace(yield Query) {
	mysqlDocSamples := []string{
		`REGEXP_REPLACE('a b c', 'b', 'X')`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 1, 0)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 1, 1)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 1, 2)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 1, 3)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 2, 0)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 2, 1)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 2, 2)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 2, 3)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 3, 0)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 3, 1)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 3, 2)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 3, 3)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 4, 0)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 4, 1)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 4, 2)`,
		`REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 4, 3)`,
		`REGEXP_REPLACE('a', '\\p{Lowercase_letter}', 'X')`,
		`REGEXP_REPLACE('a', '\\p{Uppercase_letter}', 'X')`,
		`REGEXP_REPLACE('A', '\\p{Lowercase_letter}', 'X')`,
		`REGEXP_REPLACE('A', '\\p{Uppercase_letter}', 'X')`,
		`REGEXP_REPLACE(1234, 12, 6)`,
		`REGEXP_REPLACE(1234, 12, 6, 1)`,
		`REGEXP_REPLACE(1234, 12, 6, 100)`,
		`REGEXP_REPLACE(1234, 12, 6, 1, 1)`,
		`REGEXP_REPLACE(1234, 12, 6, 1, 1, 'c')`,

		`REGEXP_REPLACE(NULL, 'DOG', 'bar', 1, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', NULL, 'bar', 1, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', 'DOG', NULL, 1, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', 'DOG', 'bar', 1, NULL, 'i')`,
		`REGEXP_REPLACE('dog cat dog', 'DOG', 'bar', 1, 1, NULL)`,
		`REGEXP_REPLACE('dog cat dog', 'DOG', 'bar', '1', '1', 0)`,

		`REGEXP_REPLACE(NULL, _latin1'DOG', 'bar', 1, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', _latin1'DOG', NULL, 1, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', _latin1'DOG', 'bar', 1, NULL, 'i')`,
		`REGEXP_REPLACE('dog cat dog', _latin1'DOG', 'bar', 1, 1, NULL)`,
		`REGEXP_REPLACE('dog cat dog', _latin1'DOG', 'bar', '1', '1', 0)`,

		`REGEXP_REPLACE(NULL, '[', 'bar', 1, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', '[', NULL, 1, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', '[', 'bar', 1, NULL, 'i')`,
		`REGEXP_REPLACE('dog cat dog', '[', 'bar', 1, 1, NULL)`,

		`REGEXP_REPLACE(NULL, _latin1'[', 'bar', 1, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', _latin1'[', NULL, 1, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', _latin1'[', 'bar', 1, NULL, 'i')`,
		`REGEXP_REPLACE('dog cat dog', _latin1'[', 'bar', 1, 1, NULL)`,

		`REGEXP_REPLACE('dog cat dog', 'DOG', 'bar', 0, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', 'DOG', 'bar', -1, 1, 'i')`,
		`REGEXP_REPLACE('', 'DOG', 'bar', -1, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', 'DOG', 'bar', 100, 1, 'i')`,
		`REGEXP_REPLACE('', 'DOG', 'bar', 100, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', 'DOG', 'bar', 1, 1, 0)`,

		`REGEXP_REPLACE('dog cat dog', _latin1'DOG', 'bar', 0, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', _latin1'DOG', 'bar', -1, 1, 'i')`,
		`REGEXP_REPLACE('', _latin1'DOG', 'bar', -1, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', _latin1'DOG', 'bar', 100, 1, 'i')`,
		`REGEXP_REPLACE('', _latin1'DOG', 'bar', 100, 1, 'i')`,
		`REGEXP_REPLACE('dog cat dog', _latin1'DOG', 'bar', 1, 1, 0)`,

		`REGEXP_REPLACE(' ', ' ', 'x', 1)`,
		`REGEXP_REPLACE(' ', ' ', 'x', 2)`,
		`REGEXP_REPLACE(' ', ' ', 'x', 3)`,

		`REGEXP_REPLACE(' ', _latin1' ', 'x', 1)`,
		`REGEXP_REPLACE(' ', _latin1' ', 'x', 2)`,
		`REGEXP_REPLACE(' ', _latin1' ', 'x', 3)`,
	}

	for _, q := range mysqlDocSamples {
		yield(q, nil, false)
	}
}
