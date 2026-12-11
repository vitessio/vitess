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

package checksum

// The matrix is a copy of vstreamer's row-image matrix (rowimage_matrix_test.go),
// which a test of another package can't import. Keep the two in step.

// matrixColumn is one column of the row-image type matrix, with the literal
// values inserted into it.
type matrixColumn struct {
	name   string
	def    string
	values []string
}

// rowImageMatrix lists the column types whose values must read identically, or
// canonicalize identically, from a snapshot SELECT and from a binlog row image.
var rowImageMatrix = []matrixColumn{
	{"c_tinyint", "tinyint", []string{"-128", "0", "127"}},
	{"c_utinyint", "tinyint unsigned", []string{"0", "255", "7"}},
	{"c_smallint", "smallint", []string{"-32768", "0", "32767"}},
	{"c_mediumint", "mediumint", []string{"-8388608", "1", "8388607"}},
	{"c_int", "int", []string{"-2147483648", "0", "2147483647"}},
	{"c_uint", "int unsigned", []string{"0", "4294967295", "1"}},
	{"c_bigint", "bigint", []string{"-9223372036854775808", "0", "9223372036854775807"}},
	{"c_ubigint", "bigint unsigned", []string{"0", "18446744073709551615", "1"}},
	{"c_float", "float", []string{"1.5", "-0.1", "3.4028234e38"}},
	{"c_double", "double", []string{"1.5", "-0.1", "1e-300"}},
	{"c_decimal", "decimal(10,3)", []string{"1.5", "-0.001", "1234567.000"}},
	{"c_decimal0", "decimal(20,0)", []string{"0", "-99999999999999999999", "42"}},
	{"c_bit", "bit(10)", []string{"b'0'", "b'1111111111'", "b'101'"}},
	{"c_year", "year", []string{"1901", "2155", "2026"}},
	{"c_date", "date", []string{"'1000-01-01'", "'9999-12-31'", "'2026-12-10'"}},
	{"c_time", "time", []string{"'-838:59:59'", "'838:59:59'", "'00:00:00'"}},
	{"c_time3", "time(3)", []string{"'12:34:56.789'", "'-00:00:00.001'", "'00:00:00.000'"}},
	{"c_datetime", "datetime", []string{"'1000-01-01 00:00:00'", "'9999-12-31 23:59:59'", "'2026-12-10 12:00:00'"}},
	{"c_datetime6", "datetime(6)", []string{"'2026-12-10 12:00:00.000001'", "'2026-12-10 12:00:00.500000'", "'2026-12-10 12:00:00'"}},
	{"c_timestamp", "timestamp null", []string{"'2000-01-01 00:00:00'", "'2037-06-01 03:14:07'", "'2026-12-10 12:00:00'"}},
	{"c_timestamp2", "timestamp(2) null", []string{"'2026-12-10 12:00:00.12'", "'2026-12-10 12:00:00.5'", "'2026-12-10 12:00:00'"}},
	{"c_char", "char(5)", []string{"'a'", "'a  '", "''"}},
	{"c_char_l1", "char(5) character set latin1", []string{"'é'", "'a '", "'abcde'"}},
	{"c_varchar", "varchar(20)", []string{"'a'", "'a  '", "'Ünïcödé 😀'"}},
	{"c_varchar_l1", "varchar(20) character set latin1", []string{"'é'", "'a '", "'abc'"}},
	{"c_varchar_bin", "varchar(20) collate utf8mb4_bin", []string{"'A'", "'a '", "''"}},
	{"c_binary", "binary(4)", []string{"x'01'", "x'01000000'", "x'00000000'"}},
	{"c_varbinary", "varbinary(10)", []string{"x'00'", "x'0100'", "''"}},
	{"c_text", "text", []string{"'t'", "'t  '", "''"}},
	{"c_blob", "blob", []string{"x'00ff'", "''", "x'61'"}},
	{"c_enum", "enum('x','y','z ')", []string{"'x'", "'z'", "'y'"}},
	{"c_set", "set('a','b','c')", []string{"'a,c'", "''", "'b'"}},
	{"c_json", "json", []string{`'{"b": 1, "a": [1.5, "x", null, true]}'`, `'1.0'`, `'"s"'`}},
	{"c_float2", "float", []string{"0.1", "1e-45", "-0.0"}},
	{"c_float3", "float", []string{"16777217", "123456.789", "1.17549435e-38"}},
	{"c_double2", "double", []string{"0.1+0.2", "1.7976931348623157e308", "5e-324"}},
	{"c_double3", "double", []string{"-0.0", "123456789012345678", "2.5e-10"}},
	{"c_json_num", "json", []string{`'[0.1, 1e300, -0.0, 18446744073709551615, -9223372036854775808, 3.0]'`, `'{"k": 12345678901234567890}'`, `'1e-7'`}},
	{"c_json_str", "json", []string{`'"\\u00e9\\n\\t\\"q\\" 😀 </"'`, `'{"z": 1, "a": 2, "m": {"y": [], "b": {}}}'`, `'{"": null, "a b": false}'`}},
	{"c_json_opq", "json", []string{"json_array(cast('2026-12-10' as date), cast('12:34:56.5' as time(1)), cast('2026-12-10 01:02:03.25' as datetime(2)))", "json_object('d', cast(1.50 as decimal(5,2)), 'u', cast(7 as unsigned))", "json_array(x'00ff', cast(2.5 as float))"}},
}
