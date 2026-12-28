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

package tabletserver

import "strings"

// commonFunctions are the functions that the function checker asks MySQL about before
// anybody calls them: the ones in MySQL 8.0 and 8.4 that planbuilder.FunctionsCalled
// lists, without the internal and administrative ones, and cast and now for settings. MySQL still
// decides, so a name that it doesn't know costs one query, and a name that is
// missing here only means that its first caller waits for MySQL's answer.
var commonFunctions = strings.Fields(`
	abs acos addtime aes_decrypt aes_encrypt ascii asin atan atan2 benchmark bin
	bin_to_uuid bit_count bit_length cast ceil ceiling char_length character_length
	charset coalesce coercibility collation compress concat concat_ws connection_id conv
	convert_tz cos cot crc32 curdate current_date current_role current_user database
	date date_format datediff day dayname dayofmonth dayofweek dayofyear degrees elt exp
	export_set field find_in_set floor format found_rows from_base64 from_days
	from_unixtime geomcollection geometrycollection get_format greatest grouping
	gtid_subset gtid_subtract hex hour icu_version if ifnull inet6_aton inet6_ntoa
	inet_aton inet_ntoa instr is_ipv4 is_ipv4_compat is_ipv4_mapped is_ipv6 is_uuid
	isnull last_day last_insert_id lcase least left length ln load_file log log10 log2
	lower lpad make_set makedate maketime master_pos_wait mbrcontains mbrcoveredby
	mbrcovers mbrdisjoint mbrequals mbrintersects mbroverlaps mbrtouches mbrwithin md5
	microsecond minute mod month monthname name_const now nullif oct octet_length ord
	period_add period_diff pi pow power quarter quote radians rand random_bytes repeat
	replace reverse right round row_count rpad schema sec_to_time second session_user
	sha sha1 sha2 sign sin sleep soundex source_pos_wait space sqrt st_buffer
	st_buffer_strategy st_collect st_contains st_convexhull st_crosses st_difference
	st_disjoint st_distance st_distance_sphere st_equals st_frechetdistance
	st_hausdorffdistance st_intersection st_intersects st_isvalid
	st_lineinterpolatepoint st_lineinterpolatepoints st_makeenvelope st_overlaps
	st_pointatdistance st_simplify st_srid st_swapxy st_symdifference st_touches
	st_transform st_union st_validate st_within statement_digest statement_digest_text
	str_to_date strcmp substring_index subtime system_user tan time time_format
	time_to_sec timediff timestamp to_base64 to_days to_seconds truncate ucase
	uncompress uncompressed_length unhex unix_timestamp upper user utc_date uuid
	uuid_short uuid_to_bin validate_password_strength version wait_for_executed_gtid_set
	week weekday weekofyear year yearweek
`)
