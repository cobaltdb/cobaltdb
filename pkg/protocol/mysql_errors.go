package protocol

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// MySQL error codes and SQLSTATEs for engine errors. Every statement error
// used to be sent as error 1 with SQLSTATE 42000, while drivers and ORMs
// classify errors by code: a duplicate key (1062) becomes a unique
// violation exception, 1451/1452 foreign key ones, and 1213 (SQLSTATE
// 40001) tells frameworks to retry the transaction.

// mysqlSQLStates maps the error codes the server sends to their SQLSTATE;
// any other code is HY000.
var mysqlSQLStates = map[uint16]string{
	1397: "XAE04", // ER_XAER_NOTA
	1398: "XAE05", // ER_XAER_INVAL
	1399: "XAE07", // ER_XAER_RMFAIL
	1400: "XAE09", // ER_XAER_OUTSIDE
	1440: "XAE08", // ER_XAER_DUPID
	1253: "42000", // ER_COLLATION_CHARSET_MISMATCH
	1461: "42000", // ER_MAX_PREPARED_STMT_COUNT_REACHED
	1055: "42000", // ER_WRONG_FIELD_WITH_GROUP
	1056: "42000", // ER_WRONG_GROUP_FIELD
	1304: "42000", // ER_SP_ALREADY_EXISTS
	1308: "42000", // ER_SP_LILABEL_MISMATCH
	1309: "42000", // ER_SP_LABEL_REDEFINE
	1310: "42000", // ER_SP_LABEL_MISMATCH
	1313: "42000", // ER_SP_BADRETURN
	1319: "42000", // ER_SP_COND_MISMATCH
	1320: "42000", // ER_SP_NORETURN
	1324: "42000", // ER_SP_CURSOR_MISMATCH
	1325: "24000", // ER_SP_CURSOR_ALREADY_OPEN
	1326: "24000", // ER_SP_CURSOR_NOT_OPEN
	1331: "42000", // ER_SP_DUP_VAR
	1332: "42000", // ER_SP_DUP_COND
	1333: "42000", // ER_SP_DUP_CURS
	1337: "42000", // ER_SP_VARCOND_AFTER_CURSHNDLR
	1338: "42000", // ER_SP_CURSOR_AFTER_HANDLER
	1407: "42000", // ER_SP_BAD_SQLSTATE
	1413: "42000", // ER_SP_DUP_HANDLER
	1414: "42000", // ER_SP_NOT_VAR_ARG
	1415: "0A000", // ER_SP_NO_RETSET
	1314: "0A000", // ER_SP_BADSTATEMENT
	1641: "42000", // ER_DUP_SIGNAL_SET
	1330: "42000", // ER_SP_DUP_PARAM
	1133: "42000", // ER_PASSWORD_NO_MATCH
	1284: "HY000", // ER_UNKNOWN_KEY_CACHE
	1336: "0A000", // ER_STMT_NOT_ALLOWED_IN_SF_OR_TRG
	1140: "42000", // ER_MIX_OF_GROUP_FUNC_AND_FIELDS
	3020: "2201E", // ER_INVALID_ARGUMENT_FOR_LOGARITHM
	1040: "08004", // ER_CON_COUNT_ERROR
	1045: "28000", // ER_ACCESS_DENIED_ERROR
	1046: "3D000", // ER_NO_DB_ERROR
	1047: "08S01", // ER_UNKNOWN_COM_ERROR
	1048: "23000", // ER_BAD_NULL_ERROR
	1364: "HY000", // ER_NO_DEFAULT_FOR_FIELD
	1360: "HY000", // ER_TRG_DOES_NOT_EXIST
	1526: "HY000", // ER_NO_PARTITION_FOR_GIVEN_VALUE
	1481: "HY000", // ER_PARTITION_MAXVALUE_ERROR
	1493: "HY000", // ER_RANGE_NOT_INCREASING_ERROR
	1517: "HY000", // ER_SAME_NAME_PARTITION
	1562: "HY000", // ER_PARTITION_NO_TEMPORARY
	1507: "HY000", // ER_DROP_PARTITION_NON_EXISTENT
	1508: "HY000", // ER_DROP_LAST_PARTITION
	1505: "HY000", // ER_PARTITION_MGMT_ON_NONPARTITIONED
	1512: "HY000", // ER_ONLY_ON_RANGE_LIST_PARTITION
	1735: "HY000", // ER_UNKNOWN_PARTITION
	1747: "HY000", // ER_PARTITION_CLAUSE_ON_NONPARTITIONED
	1748: "HY000", // ER_ROW_DOES_NOT_MATCH_GIVEN_PARTITION_SET
	3572: "HY000", // ER_LOCK_NOWAIT
	1467: "HY000", // ER_AUTOINC_READ_FAILED
	1050: "42S01", // ER_TABLE_EXISTS_ERROR
	1051: "42S02", // ER_BAD_TABLE_ERROR
	1054: "42S22", // ER_BAD_FIELD_ERROR
	1247: "42S22", // ER_ILLEGAL_REFERENCE
	1067: "42000", // ER_INVALID_DEFAULT
	1101: "42000", // ER_BLOB_CANT_HAVE_DEFAULT
	1582: "42000", // ER_WRONG_PARAMCOUNT_TO_NATIVE_FCT
	3566: "HY000", // ER_NO_ACCESS_TO_NATIVE_FCT
	1583: "42000", // ER_WRONG_PARAMETERS_TO_NATIVE_FCT
	1074: "42000", // ER_TOO_BIG_FIELDLENGTH
	1063: "42000", // ER_WRONG_FIELD_SPEC
	1068: "42000", // ER_MULTIPLE_PRI_KEY
	1291: "HY000", // ER_DUPLICATED_VALUE_IN_TYPE
	1439: "42000", // ER_TOO_BIG_DISPLAYWIDTH
	3013: "HY000", // ER_INVALID_FIELD_SIZE
	1441: "22008", // ER_DATETIME_FUNCTION_OVERFLOW
	1568: "25001", // ER_CANT_CHANGE_TX_CHARACTERISTICS
	3813: "HY000", // ER_COLUMN_CHECK_CONSTRAINT_REFERENCES_OTHER_COLUMN
	3814: "HY000", // ER_CHECK_CONSTRAINT_FUNCTION_IS_NOT_ALLOWED
	3820: "HY000", // ER_CHECK_CONSTRAINT_REFERS_UNKNOWN_COLUMN
	3815: "HY000", // ER_CHECK_CONSTRAINT_VARIABLES / disallowed function
	3816: "HY000", // ER_CHECK_CONSTRAINT_VARIABLES
	3763: "HY000", // ER_GENERATED_COLUMN_FUNCTION_IS_NOT_ALLOWED
	3102: "HY000", // ER_GENERATED_COLUMN_NAMED_FUNCTION_IS_NOT_ALLOWED
	3772: "HY000", // ER_DEFAULT_VAL_GENERATED_VARIABLES
	3769: "HY000", // ER_DEFAULT_VAL_GENERATED_ROW_VALUE / disallowed function
	3770: "HY000", // ER_DEFAULT_VAL_GENERATED_NAMED_FUNCTION_IS_NOT_ALLOWED
	3758: "HY000", // ER_FUNCTIONAL_INDEX_FUNCTION_IS_NOT_ALLOWED
	1425: "42000", // ER_TOO_BIG_SCALE
	1426: "42000", // ER_TOO_BIG_PRECISION
	1427: "42000", // ER_M_BIGGER_THAN_D
	1052: "23000", // ER_NON_UNIQ_ERROR
	1049: "42000", // ER_BAD_DB_ERROR
	1060: "42S21", // ER_DUP_FIELDNAME
	1166: "42000", // ER_WRONG_COLUMN_NAME
	1097: "HY000", // ER_TOO_BIG_SET
	1818: "HY000", // ER_INVALID_YEAR_COLUMN_LENGTH
	1102: "42000", // ER_WRONG_DB_NAME
	1458: "42000", // ER_SP_WRONG_NAME
	1110: "42000", // ER_FIELD_SPECIFIED_TWICE
	1348: "HY000", // ER_NONUPDATEABLE_COLUMN
	1471: "HY000", // ER_NON_INSERTABLE_TABLE
	1393: "HY000", // ER_VIEW_MULTIUPDATE
	3059: "HY000", // ER_REPLACE_INACCESSIBLE_ROWS
	1394: "HY000", // ER_VIEW_NO_INSERT_FIELD_LIST
	1830: "HY000", // ER_FK_COLUMN_NOT_NULL
	1170: "42000", // ER_BLOB_KEY_WITHOUT_LENGTH
	3109: "HY000", // ER_GENERATED_COLUMN_REF_AUTO_INC
	1215: "HY000", // ER_CANNOT_ADD_FOREIGN
	3152: "42000", // ER_JSON_USED_AS_KEY
	1423: "HY000", // ER_NO_DEFAULT_FOR_VIEW_FIELD
	1395: "HY000", // ER_VIEW_DELETE_MERGE_VIEW
	1369: "HY000", // ER_VIEW_CHECK_FAILED
	1288: "HY000", // ER_NON_UPDATABLE_TABLE
	1138: "22004", // ER_INVALID_USE_OF_NULL
	1193: "HY000", // ER_UNKNOWN_SYSTEM_VARIABLE
	1236: "HY000", // ER_MASTER_FATAL_ERROR_READING_BINLOG
	1242: "21000", // ER_SUBQUERY_NO_1_ROW
	1243: "HY000", // ER_UNKNOWN_STMT_HANDLER
	1061: "42000", // ER_DUP_KEYNAME
	1072: "42000", // ER_KEY_COLUMN_DOES_NOT_EXITS
	1826: "HY000", // ER_FK_DUP_NAME
	3822: "HY000", // ER_CHECK_CONSTRAINT_DUP_NAME
	6125: "HY000", // ER_FK_NO_UNIQUE_INDEX_PARENT
	1062: "23000", // ER_DUP_ENTRY
	1064: "42000", // ER_PARSE_ERROR
	1066: "42000", // ER_NONUNIQ_TABLE
	1075: "42000", // ER_WRONG_AUTO_KEY
	1171: "42000", // ER_PRIMARY_CANT_HAVE_NULL
	1109: "42S02", // ER_UNKNOWN_TABLE (MULTI DELETE)
	1103: "42000", // ER_WRONG_TABLE_NAME
	1059: "42000", // ER_TOO_LONG_IDENT
	1280: "42000", // ER_WRONG_NAME_FOR_INDEX
	3061: "42000", // ER_USER_VARIABLE_NAME_IS_ILLEGAL
	1347: "HY000", // ER_WRONG_OBJECT
	1356: "HY000", // ER_VIEW_INVALID
	1792: "25006", // ER_CANT_EXECUTE_IN_READ_ONLY_TRANSACTION
	1350: "HY000", // ER_VIEW_SELECT_CLAUSE
	1351: "HY000", // ER_VIEW_SELECT_VARIABLE
	1352: "HY000", // ER_VIEW_SELECT_TMPTABLE
	1353: "HY000", // ER_VIEW_WRONG_LIST
	1065: "42000", // ER_EMPTY_QUERY
	1090: "42000", // ER_CANT_REMOVE_ALL_FIELDS
	1091: "42000", // ER_CANT_DROP_FIELD_OR_KEY
	1099: "HY000", // ER_TABLE_NOT_LOCKED_FOR_WRITE
	1136: "21S01", // ER_WRONG_VALUE_COUNT_ON_ROW
	1142: "42000", // ER_TABLEACCESS_DENIED_ERROR
	1146: "42S02", // ER_NO_SUCH_TABLE
	1153: "08S01", // ER_NET_PACKET_TOO_LARGE
	1205: "HY000", // ER_LOCK_WAIT_TIMEOUT
	1213: "40001", // ER_LOCK_DEADLOCK
	1227: "42000", // ER_SPECIFIC_ACCESS_DENIED_ERROR
	1241: "21000", // ER_OPERAND_COLUMNS
	1645: "0K000", // ER_RESIGNAL_WITHOUT_ACTIVE_HANDLER
	3143: "42000", // ER_INVALID_JSON_PATH
	3149: "42000", // ER_INVALID_JSON_PATH_WILDCARD
	3165: "42000", // ER_INVALID_JSON_PATH_ARRAY_CELL
	3153: "42000", // ER_JSON_VACUOUS_PATH
	1176: "42000", // ER_KEY_DOES_NOT_EXITS
	1177: "42000", // ER_CHECK_NO_SUCH_TABLE
	1701: "42000", // ER_TRUNCATE_ILLEGAL_FK
	1264: "22003", // ER_WARN_DATA_OUT_OF_RANGE
	1265: "01000", // WARN_DATA_TRUNCATED (an error in strict mode)
	1292: "22007", // ER_TRUNCATED_WRONG_VALUE (incorrect date/datetime value)
	1317: "70100", // ER_QUERY_INTERRUPTED
	1365: "22012", // ER_DIVISION_BY_ZERO
	1366: "HY000", // ER_TRUNCATED_WRONG_VALUE_FOR_FIELD
	1367: "22007", // ER_ILLEGAL_VALUE_FOR_TYPE (a literal past DOUBLE)
	3156: "22018", // ER_INVALID_JSON_VALUE_FOR_CAST
	3157: "22032", // ER_JSON_DOCUMENT_TOO_DEEP
	3665: "22035", // ER_JT_MISSING_VALUE
	3666: "2203F", // ER_WRONG_JSON_TABLE_VALUE
	3669: "22003", // ER_JT_VALUE_OUT_OF_RANGE
	1396: "HY000", // ER_CANNOT_USER
	1044: "42000", // ER_DBACCESS_DENIED_ERROR
	1141: "42000", // ER_NONEXISTING_GRANT
	1406: "22001", // ER_DATA_TOO_LONG
	1172: "42000", // ER_TOO_MANY_ROWS
	1537: "HY000", // ER_EVENT_ALREADY_EXISTS
	1539: "HY000", // ER_EVENT_DOES_NOT_EXIST
	1298: "HY000", // ER_UNKNOWN_TIME_ZONE
	1231: "42000", // ER_WRONG_VALUE_FOR_VAR
	1232: "42000", // ER_WRONG_TYPE_FOR_VAR
	1286: "42000", // ER_UNKNOWN_STORAGE_ENGINE
	1115: "42000", // ER_UNKNOWN_CHARACTER_SET
	1290: "HY000", // ER_OPTION_PREVENTS_STATEMENT
	4028: "HY000", // ER_TABLE_MUST_HAVE_A_VISIBLE_COLUMN
	3141: "22032", // ER_INVALID_JSON_TEXT_IN_PARAM
	3144: "22032", // ER_INVALID_JSON_CHARSET
	3158: "22032", // ER_JSON_DOCUMENT_NULL_KEY
	3146: "22032", // ER_INVALID_TYPE_FOR_JSON
	3064: "HY000", // ER_INCORRECT_TYPE
	3676: "HY000", // STATEMENT_DIGEST of no statement
	3853: "22032", // ER_INVALID_JSON_TYPE
	3762: "HY000", // ER_FUNCTIONAL_INDEX_ON_FIELD
	3837: "HY000", // ER_CANNOT_DROP_COLUMN_FUNCTIONAL_INDEX
	1456: "HY000", // ER_SP_RECURSION_LIMIT
	1222: "21000", // ER_WRONG_NUMBER_OF_COLUMNS_IN_SELECT
	1321: "2F005", // ER_SP_NORETURNEND
	1327: "42000", // ER_SP_UNDECLARED_VAR
	1329: "02000", // ER_SP_FETCH_NO_DATA
	1339: "20000", // ER_SP_CASE_NOT_FOUND
	1451: "23000", // ER_ROW_IS_REFERENCED_2
	1381: "HY000", // ER_NO_BINARY_LOGGING
	1553: "HY000", // ER_DROP_INDEX_FK
	1690: "22003", // ER_DATA_OUT_OF_RANGE
	1452: "23000", // ER_NO_REFERENCED_ROW_2
	3024: "HY000", // ER_QUERY_TIMEOUT
	3105: "HY000", // ER_NON_DEFAULT_VALUE_FOR_GENERATED_COLUMN
	3140: "22032", // ER_INVALID_JSON_TEXT
	3159: "HY000", // ER_SECURE_TRANSPORT_REQUIRED
	3107: "HY000", // ER_GENERATED_COLUMN_NON_PRIOR
	3108: "HY000", // ER_DEPENDENT_BY_GENERATED_COLUMN
	3855: "HY000", // ER_DEPENDENT_BY_PARTITION_FUNC
	1502: "HY000", // ER_BLOB_FIELD_IN_PART_FUNC_ERROR
	1564: "HY000", // ER_PARTITION_FUNCTION_IS_NOT_ALLOWED
	1486: "HY000", // ER_CONST_EXPR_IN_PARTITION_FUNC_ERROR
	1491: "HY000", // ER_PARTITION_FUNC_NOT_ALLOWED_ERROR
	1506: "HY000", // ER_FOREIGN_KEY_ON_PARTITIONED
	3959: "HY000", // ER_DEPENDENT_BY_CHECK_CONSTRAINT
	1305: "42000", // ER_SP_DOES_NOT_EXIST
	1318: "42000", // ER_SP_WRONG_NO_OF_ARGS
	3821: "HY000", // ER_CHECK_CONSTRAINT_NOT_FOUND
	3940: "HY000", // ER_CONSTRAINT_NOT_FOUND
	3819: "HY000", // ER_CHECK_CONSTRAINT_VIOLATED
	3966: "22035", // ER_MISSING_JSON_VALUE
	3037: "22023", // ER_GIS_INVALID_DATA
	1416: "22003", // ER_CANT_CREATE_GEOMETRY_OBJECT
	1252: "42000", // ER_SPATIAL_CANT_HAVE_NULL
	1687: "42000", // ER_SPATIAL_MUST_HAVE_GEOM_COL
	1070: "42000", // ER_TOO_MANY_KEY_PARTS
	1069: "42000", // ER_TOO_MANY_KEYS
	3548: "SR001", // ER_SRS_NOT_FOUND
	3616: "22S02", // ER_LONGITUDE_OUT_OF_RANGE
	3617: "22S03", // ER_LATITUDE_OUT_OF_RANGE
	3726: "22S00", // ER_SRS_NOT_GEOGRAPHIC
	3902: "SU001", // ER_UNIT_NOT_FOUND
	3882: "SU001", // ER_GEOMETRY_IN_UNKNOWN_LENGTH_UNIT
	3062: "HY000", // ER_GTID_MODE_OFF
	1772: "HY000", // ER_MALFORMED_GTID_SET_SPECIFICATION
	3516: "22S01", // ER_UNEXPECTED_GEOMETRY_TYPE
	3618: "22S00", // ER_NOT_IMPLEMENTED_FOR_GEOGRAPHIC_SRS
	3704: "22S00", // ER_NOT_IMPLEMENTED_FOR_CARTESIAN_SRS
	4034: "22S05", // ER_GIS_DIFFERENT_SRIDS_AGGREGATION
	3706: "22003", // ER_NONPOSITIVE_RADIUS
	1235: "42000", // ER_NOT_SUPPORTED_YET
	1846: "0A000", // ER_ALTER_OPERATION_NOT_SUPPORTED_REASON
	1845: "0A000", // ER_ALTER_OPERATION_NOT_SUPPORTED
}

const mysqlErrUnknown uint16 = 1105 // ER_UNKNOWN_ERROR

func mysqlSQLState(code uint16) string {
	if s, ok := mysqlSQLStates[code]; ok {
		return s
	}
	return "HY000"
}

// mysqlErrorCode classifies an engine error by the MySQL error a client
// expects for it.
func init() {
	// SHOW WARNINGS words conditions as MySQL errors.
	engine.SetConditionFormatter(func(err error, database string) (int, string) {
		code, msg := mysqlErrorText(err, database)
		return int(code), msg
	})
	// Stored program handlers match errors by MySQL number and SQLSTATE.
	engine.SetRoutineErrorMapper(func(err error) (int, string) {
		code := mysqlErrorCode(err)
		if code == mysqlErrUnknown {
			return 0, ""
		}
		return int(code), mysqlSQLState(code)
	})
}

// triggerNotFound matches the engine's missing-trigger error.
// unknownPartition is the catalog's 1735 text (PARTITION (p) naming a
// partition the table lacks).
var unknownPartition = regexp.MustCompile(`(?:^|: )Unknown partition '[^']*' in table '[^']*'$`)

var triggerNotFound = regexp.MustCompile(`(?:^|: )trigger \S+ not found$`)

func mysqlErrorCode(err error) uint16 {
	if errors.Is(err, engine.ErrCircuitOpen) {
		return 1040 // ER_CON_COUNT_ERROR / overloaded (SQLSTATE 08004)
	}
	var coded *engine.CodedError
	if errors.As(err, &coded) {
		return coded.Code
	}
	var missing *engine.MissingRoutineError
	if errors.As(err, &missing) {
		return 1305 // ER_SP_DOES_NOT_EXIST
	}
	if errors.Is(err, query.VersionCommentNoSpace) {
		return 4164 // ER_WARN_NO_SPACE_VERSION_COMMENT
	}
	var internalFn *query.InternalFunctionError
	if errors.As(err, &internalFn) {
		return 3566 // ER_NO_ACCESS_TO_NATIVE_FCT
	}
	var deprecated *query.DeprecationWarning
	if errors.As(err, &deprecated) {
		return uint16(deprecated.Code) // 1287, 1681, 3719, 3720, 3778
	}
	if errors.Is(err, query.ErrBitwiseOperandsSize) {
		return 3513 // ER_INVALID_BITWISE_OPERANDS_SIZE
	}
	if errors.Is(err, catalog.ErrBitAggregateTooLong) {
		return 3514 // ER_INVALID_BITWISE_AGGREGATE_OPERANDS_SIZE
	}
	if errors.Is(err, query.ValuesFunctionDeprecated) {
		return 1287 // ER_WARN_DEPRECATED_SYNTAX
	}
	if errors.Is(err, query.ValuesFunctionNoReplacement) || errors.Is(err, query.NoCacheDeprecated) {
		return 1681 // ER_WARN_DEPRECATED_SYNTAX_NO_REPLACEMENT
	}
	var forward *catalog.ForwardReferenceError
	if errors.As(err, &forward) {
		return 1247 // ER_ILLEGAL_REFERENCE (catalog_forward_alias.go)
	}
	var groupRef *catalog.GroupFunctionReferenceError
	if errors.As(err, &groupRef) {
		return 1247 // ER_ILLEGAL_REFERENCE (catalog_nested_alias_refs.go)
	}
	var windowAlias *catalog.WindowAliasError
	if errors.As(err, &windowAlias) {
		return 3594 // ER_WINDOW_INVALID_WINDOW_FUNC_ALIAS
	}
	var wrongTemporal *catalog.WrongTemporalValueError
	if errors.As(err, &wrongTemporal) {
		return 1525 // ER_WRONG_VALUE: d = 'abc'
	}
	var invalidChars *query.InvalidCharacterStringError
	if errors.As(err, &invalidChars) {
		return 1300 // ER_INVALID_CHARACTER_STRING: CAST(0xFF AS CHAR)
	}
	var conversion *query.StringConversionError
	if errors.As(err, &conversion) {
		return 3854 // ER_CANNOT_CONVERT_STRING: LOCATE(0xE9, 'xé')
	}
	var collationMix *catalog.CollationMixError
	if errors.As(err, &collationMix) {
		return collationMix.Code // 1267/1270/1271: a = b of two collations
	}
	var charsetMismatch *query.CharsetMismatchError
	if errors.As(err, &charsetMismatch) {
		return 3995 // ER_CHARACTER_SET_MISMATCH: 0x41 REGEXP 'a'
	}
	// INSERT ... SELECT wraps its SELECT's errors; the message sent drops
	// the prefix (sanitizeMySQLError), so the code is the error's own.
	msg := strings.TrimPrefix(strings.ToLower(err.Error()), "insert...select failed: ")
	has := func(parts ...string) bool {
		for _, p := range parts {
			if strings.Contains(msg, p) {
				return true
			}
		}
		return false
	}
	if code, ok := mysqlRegexpErrorCode(msg); ok {
		return code
	}
	switch {
	case strings.HasSuffix(msg, "this is incompatible with sql_mode=only_full_group_by") &&
		strings.Contains(msg, "which is not functionally dependent on columns in group by clause"):
		return 1055 // ER_WRONG_FIELD_WITH_GROUP (catalog_group_check.go)
	case strings.Contains(msg, "in aggregated query without group by, expression #") &&
		strings.HasSuffix(msg, "this is incompatible with sql_mode=only_full_group_by"):
		return 1140 // ER_MIX_OF_GROUP_FUNC_AND_FIELDS
	case strings.Contains(msg, "can contain neither aggregation nor window functions in recursive query block"):
		return 3575 // ER_CTE_RECURSIVE_FORBIDS_AGGREGATION
	case strings.Contains(msg, "the recursive table must be referenced only once, and not in any subquery"):
		return 3577 // ER_CTE_RECURSIVE_REQUIRES_SINGLE_REFERENCE
	case strings.HasSuffix(msg, "too many columns"):
		return 1117 // ER_TOO_MANY_FIELDS
	case strings.Contains(msg, "too many keys specified; max 64 keys allowed"):
		return 1069 // ER_TOO_MANY_KEYS
	case strings.Contains(msg, "too many key parts specified; max 16 parts allowed"):
		return 1070 // ER_TOO_MANY_KEY_PARTS
	case strings.HasPrefix(msg, "comment for table '") && strings.Contains(msg, "' is too long (max = "):
		return 1628 // ER_TOO_LONG_TABLE_COMMENT
	case strings.HasPrefix(msg, "comment for field '") && strings.Contains(msg, "' is too long (max = "):
		return 1629 // ER_TOO_LONG_FIELD_COMMENT
	case strings.HasPrefix(msg, "comment for index '") && strings.Contains(msg, "' is too long (max = "):
		return 1688 // ER_TOO_LONG_INDEX_COMMENT
	case strings.TrimPrefix(msg, "parse error: ") == "incorrect partition name":
		return 1567 // ER_WRONG_PARTITION_NAME
	case strings.HasPrefix(msg, "table to exchange with partition is temporary: '"):
		return 1733 // ER_PARTITION_EXCHANGE_TEMP_TABLE
	case strings.HasPrefix(msg, "table to exchange with partition is partitioned: '"):
		return 1732 // ER_PARTITION_EXCHANGE_PART_TABLE
	case strings.HasPrefix(msg, "table to exchange with partition has foreign key references: '"):
		return 1740 // ER_PARTITION_EXCHANGE_FOREIGN_KEY
	case msg == "tables have different definitions":
		return 1736 // ER_TABLES_DIFFERENT_METADATA
	case msg == "found a row that does not match the partition":
		return 1737 // ER_ROW_DOES_NOT_MATCH_PARTITION
	case msg == "can't open table":
		return 1177 // ER_CHECK_NO_SUCH_TABLE
	case strings.HasPrefix(msg, "inconsistency in usage of column lists for partitioning"),
		strings.HasPrefix(msg, "row expressions in values in only allowed for multi-field column partitioning"),
		strings.HasPrefix(msg, "wrong number of partitions defined, mismatch with previous setting"):
		return 1064 // MySQL's parser reports them
	case strings.HasPrefix(msg, "cannot have more than one value for this type of range partitioning"):
		return 1657 // ER_TOO_MANY_VALUES_ERROR
	case strings.Contains(msg, "at least one partition must be coalesced"):
		return 1515 // ER_COALESCE_PARTITION_NO_PARTITION
	case strings.Contains(msg, "at least one partition must be added"):
		return 1514 // ER_ADD_PARTITION_NO_NEW_PARTITION
	case strings.Contains(msg, "coalesce partition can only be used on hash/key partitions"):
		return 1509 // ER_COALESCE_ONLY_ON_HASH_PARTITION
	case strings.HasPrefix(msg, "for range partitions each partition must be defined"),
		strings.HasPrefix(msg, "for list partitions each partition must be defined"):
		return 1492 // ER_PARTITIONS_MUST_BE_DEFINED_ERROR
	case strings.Contains(msg, "too high level of nesting for select"):
		return 1473 // ER_TOO_HIGH_LEVEL_OF_NESTING_FOR_SELECT
	case strings.Contains(msg, "too many tables; mysql can only use 61 tables in a join"):
		return 1116 // ER_TOO_MANY_TABLES
	case strings.Contains(msg, "the json document exceeds the maximum depth."):
		return 3157 // ER_JSON_DOCUMENT_TOO_DEEP
	case strings.Contains(msg, "should have one or more non-recursive query blocks followed by one or more recursive ones"),
		strings.Contains(msg, "recursive common table expression '") && strings.HasSuffix(msg, "' should contain a union"):
		return 3573 // ER_CTE_RECURSIVE_REQUIRES_NONRECURSIVE_FIRST
	case strings.Contains(msg, "incorrect usage of update and order by"), strings.Contains(msg, "incorrect usage of update and limit"),
		strings.Contains(msg, "incorrect usage of default and generated column"), strings.Contains(msg, "incorrect usage of all and distinct"):
		return 1221 // ER_WRONG_USAGE: a multi-table UPDATE's ORDER BY or LIMIT, a generated column's DEFAULT
	}
	switch {
	case msg == "incorrect arguments to execute", msg == "incorrect arguments to st_buffer", msg == "incorrect arguments to st_buffer_strategy",
		strings.HasPrefix(msg, "incorrect arguments to regexp_"), strings.HasPrefix(msg, "incorrect arguments to period_"),
		msg == "incorrect arguments to wait_for_executed_gtid_set.",
		windowArgumentsMessage(msg):
		return 1210 // ER_WRONG_ARGUMENTS
	case has("table definition has changed, please retry transaction"):
		return 1412 // ER_TABLE_DEF_CHANGED: a table defined after the read view (catalog_read_view.go)
	case has("with consistent snapshot was ignored because"):
		return 138 // InnoDB's warning for WITH CONSISTENT SNAPSHOT outside REPEATABLE READ
	case has("duplicate key name"): // an index name, not a row
		return 1061
	case has("duplicate foreign key constraint name"):
		return 1826 // ER_FK_DUP_NAME
	case has("duplicate check constraint name"):
		return 3822 // ER_CHECK_CONSTRAINT_DUP_NAME
	case has("check that column/key exists"):
		return 1091 // ER_CANT_DROP_FIELD_OR_KEY
	case triggerNotFound.MatchString(err.Error()):
		return 1360 // ER_TRG_DOES_NOT_EXIST: DROP TRIGGER of a missing trigger
	case has("table has no partition for value"):
		return 1526 // ER_NO_PARTITION_FOR_GIVEN_VALUE
	case has("maxvalue can only be used in last partition definition"):
		return 1481 // ER_PARTITION_MAXVALUE_ERROR
	case has("values less than value must be strictly increasing"):
		return 1493 // ER_RANGE_NOT_INCREASING_ERROR
	case has("duplicate partition name"):
		return 1517 // ER_SAME_NAME_PARTITION
	case has("cannot create temporary table with partitions"):
		return 1562 // ER_PARTITION_NO_TEMPORARY
	case has("too many partitions (including subpartitions) were defined"):
		return 1499 // ER_TOO_MANY_PARTITIONS_ERROR
	case has("partitioning can use values in in partition definition", "partitioning can use values less than in partition definition"):
		return 1480 // ER_ONLY_ON_RANGE_LIST_PARTITION
	case has("multiple definition of same constant in list partitioning"):
		return 1495 // ER_MULTIPLE_DEF_CONST_IN_LIST_PART_ERROR
	case has("field in list of fields for partition function not found in table"):
		return 1488 // ER_FIELD_NOT_FOUND_PART_ERROR
	case has("is of a not allowed type for this type of partitioning"):
		return 1659 // ER_FIELD_TYPE_NOT_ALLOWED_AS_PARTITION_FIELD
	case has("must include all columns in the table's partitioning function"):
		return 1503 // ER_UNIQUE_KEY_NEED_ALL_FIELDS_IN_PF
	case has("error in list of partitions to"):
		return 1507 // ER_DROP_PARTITION_NON_EXISTENT
	case has("cannot remove all partitions, use drop table instead"):
		return 1508 // ER_DROP_LAST_PARTITION
	case has("partition management on a not partitioned table is not possible"):
		return 1505 // ER_PARTITION_MGMT_ON_NONPARTITIONED
	case has("drop partition can only be used on range/list partitions"):
		return 1512 // ER_ONLY_ON_RANGE_LIST_PARTITION
	case unknownPartition.MatchString(err.Error()):
		return 1735 // ER_UNKNOWN_PARTITION
	case has("partition () clause on non partitioned table"):
		return 1747 // ER_PARTITION_CLAUSE_ON_NONPARTITIONED
	case has("found a row not matching the given partition set"):
		return 1748 // ER_ROW_DOES_NOT_MATCH_GIVEN_PARTITION_SET
	case keyColumnNotFound.MatchString(err.Error()):
		return 1072 // ER_KEY_COLUMN_DOES_NOT_EXITS: an index on a missing column
	case columnNotFound.MatchString(err.Error()):
		return 1054 // MODIFY/CHANGE/AFTER of a column the table lacks
	case duplicateColumn.MatchString(err.Error()):
		// ALTER TABLE ADD/RENAME onto an existing column: MySQL's 1060,
		// which upgrade scripts (Dolibarr's) treat as "already done".
		return 1060
	// A commit-time UNIQUE check wraps txn.ErrConflict: report the key.
	case has("unique constraint failed", "duplicate entry", "duplicate key"):
		return 1062
	case errors.Is(err, txn.ErrConflict), errors.Is(err, txn.ErrDeadlockDetected):
		return 1213
	case errors.Is(err, catalog.ErrLockNowait):
		return 3572
	case errors.Is(err, catalog.ErrAutoIncrementExhausted):
		return 1467
	case errors.Is(err, engine.ErrTableLockWaitTimeout), errors.Is(err, catalog.ErrLockWaitTimeout),
		errors.Is(err, engine.ErrHotBackupInProgress):
		return 1205
	case errors.As(err, new(*engine.ErrTableReadLocked)):
		return 1099
	case errors.As(err, new(*engine.XAError)):
		var xe *engine.XAError
		errors.As(err, &xe)
		return xe.Code
	case strings.HasPrefix(msg, "referencing column '") && has("are incompatible"):
		return 3780
	case strings.HasPrefix(msg, "you can't delete all columns with alter table"):
		return 1090
	case msg == "cannot add foreign key constraint":
		return 1215
	case strings.HasPrefix(msg, "generated column '") && has("cannot refer to auto-increment column"):
		return 3109
	case strings.HasPrefix(msg, "blob/text column '") && has("used in key specification without a key length"):
		return 1170
	case strings.HasPrefix(msg, "json column '") && has("supports indexing only via generated columns"):
		return 3152
	case has("cannot be not null: needed in a foreign key constraint"):
		return 1830
	case strings.HasPrefix(msg, "cannot change column '") && has("used in a foreign key constraint") && has("' of table '"):
		return 1833 // ER_FK_COLUMN_CANNOT_CHANGE_CHILD
	case strings.HasPrefix(msg, "cannot change column '") && has("used in a foreign key constraint"):
		return 1832 // ER_FK_COLUMN_CANNOT_CHANGE
	case (strings.HasPrefix(msg, "algorithm=") || strings.HasPrefix(msg, "lock=")) && has("is not supported. reason:"):
		return 1846 // ER_ALTER_OPERATION_NOT_SUPPORTED_REASON
	case (strings.HasPrefix(msg, "algorithm=") || strings.HasPrefix(msg, "lock=")) && has("is not supported for this operation. try "):
		return 1845 // ER_ALTER_OPERATION_NOT_SUPPORTED
	case strings.HasPrefix(msg, "unknown algorithm '"), has("parse error: unknown algorithm '"):
		return 1800 // ER_UNKNOWN_ALTER_ALGORITHM
	case strings.HasPrefix(msg, "unknown lock type '"), has("parse error: unknown lock type '"):
		return 1801 // ER_UNKNOWN_ALTER_LOCK
	case has("incorrect usage of alter and with validation"), has("incorrect usage of alter and without validation"):
		return 1221
	case strings.HasPrefix(msg, "cannot drop column") && has("needed in a foreign key constraint") && has("' of table '"):
		return 1829
	case strings.HasPrefix(msg, "cannot drop column") && has("needed in a foreign key constraint"):
		return 1828
	case has("needed in a foreign key constraint"):
		return 1553
	case has("incorrect prefix key;"):
		return 1089 // ER_WRONG_SUB_KEY
	case has("was cut by group_concat()"):
		return 1260 // ER_CUT_VALUE_GROUP_CONCAT (a warning)
	case has("there can be only one auto column"):
		return 1075 // ER_WRONG_AUTO_KEY
	case has("all parts of a primary key must be not null"):
		return 1171 // ER_PRIMARY_CANT_HAVE_NULL
	case has("double value is out of range", "bigint value is out of range", "bigint unsigned value is out of range"),
		has("value is out of range in 'json_value'"), has("distance value is out of range in 'st_"),
		has("number of buckets value is out of range in 'analyze table'"):
		return 1690
	case has("no value was found by 'json_value' on the specified path"):
		return 3966 // ER_MISSING_JSON_VALUE
	case has("all parts of a spatial index must be not null"):
		return 1252 // ER_SPATIAL_CANT_HAVE_NULL
	case has("a spatial index may only contain a geometrical type column"):
		return 1687 // ER_SPATIAL_MUST_HAVE_GEOM_COL
	case has("feature is disabled; you need mysql built with"):
		return 1289 // ER_FEATURE_DISABLED
	case has("too many key parts specified; max ") && has(" parts allowed"):
		return 1070 // ER_TOO_MANY_KEY_PARTS
	case has("cannot get geometry object from data you send to the geometry field"):
		return 1416 // ER_CANT_CREATE_GEOMETRY_OBJECT
	case has("the srid of the geometry does not match the srid of the column"):
		return 3643 // ER_WRONG_SRID_FOR_COLUMN
	case has("invalid gis data provided to function"):
		return 3037 // ER_GIS_INVALID_DATA
	case has("contains geometries with different srids"):
		return 4034 // ER_GIS_DIFFERENT_SRIDS_AGGREGATION
	case has("given two geometries of different srids"):
		return 3033 // ER_GIS_DIFFERENT_SRIDS
	case has("there's no spatial reference system with srid"):
		return 3548 // ER_SRS_NOT_FOUND
	case strings.HasPrefix(msg, "latitude ") && has("is out of range in function"):
		return 3617 // ER_LATITUDE_OUT_OF_RANGE
	case strings.HasPrefix(msg, "longitude ") && has("is out of range in function"):
		return 3616 // ER_LONGITUDE_OUT_OF_RANGE
	case has("is only defined for geographic spatial reference systems"):
		return 3726 // ER_SRS_NOT_GEOGRAPHIC
	case has("doesn't specify a length unit"):
		return 3882 // ER_GEOMETRY_IN_UNKNOWN_LENGTH_UNIT
	case has("malformed gtid set specification"):
		return 1772 // ER_MALFORMED_GTID_SET_SPECIFICATION
	case has("when gtid_mode = off"):
		return 3062 // ER_GTID_MODE_OFF
	case has("there's no unit of measure named"):
		return 3902 // ER_UNIT_NOT_FOUND
	case has("value is a geometry of unexpected type"):
		return 3516 // ER_UNEXPECTED_GEOMETRY_TYPE
	case has("the used table type doesn't support fulltext indexes"):
		return 1214 // ER_TABLE_CANT_HANDLE_FT
	case has("has not been implemented for cartesian spatial reference systems"):
		return 3704 // ER_NOT_IMPLEMENTED_FOR_CARTESIAN_SRS
	case has("exceeds the maximum number of points in a geometry"):
		return 3134 // ER_GIS_MAX_POINTS_IN_GEOMETRY_OVERFLOWED
	case has("has not been implemented for geographic spatial reference systems"):
		return 3618 // ER_NOT_IMPLEMENTED_FOR_GEOGRAPHIC_SRS
	case has("invalid radius provided to function"):
		return 3706 // ER_NONPOSITIVE_RADIUS
	case has("spatial operation is not supported for geographic geometries"):
		return 1235 // ER_NOT_SUPPORTED_YET
	case errors.Is(err, engine.ErrNoBinaryLogging):
		return 1381
	case has("failed to open the referenced table"):
		return 1824
	case errors.Is(err, catalog.ErrReferencedRowExists), has("referenced row exists"):
		return 1451
	case errors.Is(err, catalog.ErrForeignKeyViolation), has("foreign key constraint failed"):
		return 1452
	case has("savepoint") && has("does not exist"):
		return 1305 // ER_SP_DOES_NOT_EXIST, which MySQL uses for savepoints too
	case has("invalid use of group function"):
		return 1111
	case has("you cannot use the window function"):
		return 3593
	case has("you cannot nest a window function in the specification of window"):
		return 3595 // ER_WINDOW_NESTED_WINDOW_FUNC_USE_IN_WINDOW_SPEC
	case has("misplaced into clause"):
		return 3954 // ER_MISPLACED_INTO
	case has("this command is not supported in the prepared statement protocol yet"):
		return 1295 // ER_UNSUPPORTED_PS
	case msg == "query was empty":
		return 1065 // ER_EMPTY_QUERY
	case has("unsigned integer value is out of range in 'execute'"):
		return 1690 // ER_DATA_OUT_OF_RANGE
	case strings.HasPrefix(msg, "duplicate variable: "):
		return 1331 // ER_SP_DUP_VAR
	case has("variable or condition declaration after cursor or handler declaration"):
		return 1337 // ER_SP_VARCOND_AFTER_CURSHNDLR
	case has("cursor declaration after handler declaration"):
		return 1338 // ER_SP_CURSOR_AFTER_HANDLER
	case has("leave with no matching label: "), has("iterate with no matching label: "):
		return 1308 // ER_SP_LILABEL_MISMATCH
	case has("redefining label "):
		return 1309 // ER_SP_LABEL_REDEFINE
	case has("end-label ") && has(" without match"):
		return 1310 // ER_SP_LABEL_MISMATCH
	case has("return is only allowed in a function"):
		return 1313 // ER_SP_BADRETURN
	case has("no return found in function "):
		return 1320 // ER_SP_NORETURN
	case has("not allowed to return a result set from a function"), has("not allowed to return a result set from a trigger"):
		return 1415 // ER_SP_NO_RETSET
	case has("undefined cursor: "):
		return 1324 // ER_SP_CURSOR_MISMATCH
	case has("updating of new row is not allowed in after trigger"), has("updating of old row is not allowed in trigger"):
		return 1362 // ER_TRG_CANT_CHANGE_ROW
	case strings.HasPrefix(msg, "there is no new row in on "), strings.HasPrefix(msg, "there is no old row in on "):
		return 1363 // ER_TRG_NO_SUCH_ROW_IN_TRG
	case strings.HasPrefix(msg, "referenced trigger '") && strings.HasSuffix(msg, "' for the given action time and event type does not exist."):
		return 3011 // ER_REFERENCED_TRG_DOES_NOT_EXIST
	case strings.HasPrefix(msg, "unknown key cache '"), has("parse error: unknown key cache '"):
		return 1284 // ER_UNKNOWN_KEY_CACHE
	case has("duplicate parameter: "):
		return 1330 // ER_SP_DUP_PARAM
	case has("has the same name as a native function"):
		return 1585 // ER_NATIVE_FCT_NAME_COLLISION
	case has("signal/resignal can only use a condition defined with sqlstate"):
		return 1646 // ER_SIGNAL_BAD_CONDITION_TYPE
	case has("duplicate condition information item '"):
		return 1641 // ER_DUP_SIGNAL_SET
	case msg == "trigger already exists":
		return 1359 // ER_TRG_ALREADY_EXISTS
	case has("in stored function/trigger because it is already used by statement which invoked this stored function/trigger"):
		return 1442 // ER_CANT_UPDATE_USED_TABLE_IN_SF_OR_TRG
	case strings.HasPrefix(msg, "trigger's '") && strings.HasSuffix(msg, "' is view or temporary table"):
		return 1361 // ER_TRG_ON_VIEW_OR_TEMP_TABLE
	case has(" is not allowed in stored procedures"):
		return 1314 // ER_SP_BADSTATEMENT
	case has("explicit or implicit commit is not allowed in stored function or trigger"):
		return 1422 // ER_COMMIT_NOT_ALLOWED_IN_SF_OR_TRG
	case has("dynamic sql is not allowed in stored function or trigger"), has("flush is not allowed in stored function or trigger"):
		return 1336 // ER_STMT_NOT_ALLOWED_IN_SF_OR_TRG
	case has("not allowed to set autocommit from a stored function or trigger"):
		return 1445 // ER_SP_CANT_SET_AUTOCOMMIT
	case (strings.HasPrefix(msg, "procedure ") || strings.HasPrefix(msg, "function ")) && strings.HasSuffix(msg, " already exists") && !strings.Contains(msg, "'"):
		return 1304 // ER_SP_ALREADY_EXISTS
	case strings.HasPrefix(msg, "duplicate condition: "):
		return 1332 // ER_SP_DUP_COND
	case strings.HasPrefix(msg, "duplicate cursor: "):
		return 1333 // ER_SP_DUP_CURS
	case has("duplicate handler declared in the same block"):
		return 1413 // ER_SP_DUP_HANDLER
	case has("undefined condition: "):
		return 1319 // ER_SP_COND_MISMATCH
	case has("bad sqlstate: '"):
		return 1407 // ER_SP_BAD_SQLSTATE
	case strings.HasSuffix(msg, "cursor is already open"):
		return 1325 // ER_SP_CURSOR_ALREADY_OPEN
	case strings.HasSuffix(msg, "cursor is not open"):
		return 1326 // ER_SP_CURSOR_NOT_OPEN
	case has("incorrect number of fetch variables"):
		return 1328 // ER_SP_WRONG_NO_OF_FETCH_ARGS
	case has("argument ") && has(" for routine ") && has("is not a variable or new pseudo-variable in before trigger"):
		return 1414 // ER_SP_NOT_VAR_ARG
	case has("of grouping function is not in group by"):
		return 3602 // ER_FIELD_IN_GROUPING_NOT_GROUP_BY
	case has("can't group on '"):
		return 1056 // ER_WRONG_GROUP_FIELD
	case strings.HasPrefix(msg, "check option on non-updatable view '"):
		return 1368 // ER_VIEW_NONUPD_CHECK
	case strings.HasPrefix(msg, "field of view '") && has("underlying table doesn't have a default value"):
		return 1423
	case strings.HasPrefix(msg, "can not insert into join view '"):
		return 1394
	case has("doesn't have a default value"):
		return 1364
	case has("not null constraint failed", "cannot be null"):
		return 1048
	case has("check constraint failed"):
		return 3819
	case errors.Is(err, context.DeadlineExceeded):
		return 3024
	case errors.Is(err, context.Canceled), has("query canceled"):
		return 1317
	case errors.Is(err, engine.ErrDatabaseNotFound):
		return 1008
	case errors.Is(err, catalog.ErrTableExists):
		return 1050
	case errors.Is(err, txn.ErrReadOnlyTxn):
		return 1792
	case has("in multi delete"), strings.HasPrefix(msg, "unknown table '") && strings.HasSuffix(msg, "' in handler"): // a DELETE target missing from FROM, a HANDLER not open
		return 1109
	case strings.HasPrefix(msg, "unknown table '"), isUnknownStarTable(err):
		return 1051
	case errors.Is(err, catalog.ErrTableNotFound), has("table not found"),
		strings.HasPrefix(msg, "table '") && strings.HasSuffix(msg, "' not found"),
		strings.HasPrefix(msg, "table '") && strings.HasSuffix(msg, "' doesn't exist") && !strings.Contains(msg, "\n"),
		// a table a derived table reads, under the engine's wrapper
		strings.HasPrefix(msg, "error in derived table '") && strings.Contains(msg, "': table '") && strings.HasSuffix(msg, "' not found"),
		// and a table a CTE reads, under "CTE c: "
		strings.HasPrefix(msg, "cte ") && strings.Contains(msg, ": table '") && strings.HasSuffix(msg, "' not found"):
		return 1146
	case errors.Is(err, catalog.ErrColumnNotFound), has("column not found", "does not exist in table"):
		return 1054
	case errors.Is(err, catalog.ErrIndexExists):
		return 1061
	case errors.Is(err, catalog.ErrIndexNotFound):
		return 1091
	case has("select list and column names list have different column counts"):
		return 1353
	case strings.HasPrefix(msg, "failed to add the foreign key constraint. missing unique key for constraint '"):
		return 6125
	case strings.HasPrefix(strings.TrimPrefix(msg, "parse error: "), "incorrect table name '"):
		return 1103
	case strings.HasPrefix(msg, "parse error: incorrect column name '"):
		return 1166 // ER_WRONG_COLUMN_NAME
	case strings.HasPrefix(strings.TrimPrefix(msg, "parse error: "), "incorrect routine name '"):
		return 1458 // ER_SP_WRONG_NAME
	case strings.HasPrefix(strings.TrimPrefix(msg, "parse error: "), "incorrect database name '"):
		return 1102 // ER_WRONG_DB_NAME
	case strings.HasPrefix(strings.TrimPrefix(msg, "parse error: "), "incorrect index name '"):
		return 1280 // ER_WRONG_NAME_FOR_INDEX
	case strings.HasPrefix(strings.TrimPrefix(msg, "parse error: "), "user variable name '") && strings.HasSuffix(msg, "' is illegal"):
		return 3061 // ER_USER_VARIABLE_NAME_IS_ILLEGAL (sic)
	case strings.HasPrefix(strings.TrimPrefix(msg, "parse error: "), "identifier name '") && strings.HasSuffix(msg, "' is too long"):
		return 1059
	case strings.HasPrefix(msg, "duplicate index '") && strings.Contains(msg, "' defined on the table '"):
		return 1831
	case msg == "innodb rebuilding table to add column fts_doc_id":
		return 124
	case strings.HasPrefix(msg, "table storage engine for '") && strings.HasSuffix(msg, "' doesn't have this option"):
		return 1031
	case has("view's select refers to a temporary table"):
		return 1352
	case strings.HasSuffix(msg, "' is not view"), strings.HasSuffix(msg, "' is not base table"):
		return 1347
	case strings.HasPrefix(msg, "duplicate column name '"), strings.HasPrefix(msg, "parse error: duplicate column name '"),
		strings.HasPrefix(msg, "error in derived table '") && strings.Contains(msg, "': duplicate column name '"):
		return 1060
	case has("view's select contains a 'into' clause"):
		return 1350
	case has("view's select contains a variable or parameter"):
		return 1351
	case has("doesn't match value count at row"): // the parser's, before 1064
		return 1136
	case has("of the update is not updatable", "of the delete is not updatable"): // the parser's too
		return 1288
	case has("not unique table/alias: '"): // the parser's, before 1064
		return 1066
	case has("this version of mysql doesn't yet support '"): // the parser's, before 1064
		return 1235
	case strings.HasPrefix(msg, "column check constraint '") && has("' references other column."):
		return 3813
	case strings.HasPrefix(msg, "check constraint '") && has("' refers to non-existing column '"):
		return 3820
	case strings.HasPrefix(msg, "an expression of a check constraint '") && has("' contains disallowed function: "):
		return 3814
	case strings.HasPrefix(msg, "an expression of a check constraint '") && has("' contains disallowed function."):
		return 3815
	case strings.HasPrefix(msg, "an expression of a check constraint '") && has("cannot refer to a user or system variable"):
		return 3816
	case strings.HasPrefix(msg, "check constraint '") && has("' cannot refer to an auto-increment column."):
		return 3818
	case strings.HasPrefix(msg, "expression of generated column '") && has("contains a disallowed function: "):
		return 3763
	case strings.HasPrefix(msg, "expression of generated column '") && has("contains a disallowed function."):
		return 3102
	case strings.HasPrefix(msg, "default value expression of column '") && has("cannot refer user or system variables"):
		return 3772
	case strings.HasPrefix(msg, "default value expression of column '") && has("contains a disallowed function: "):
		return 3770
	case strings.HasPrefix(msg, "default value expression of column '") && has("contains a disallowed function."):
		return 3769
	case has("multiple primary key defined"): // the parser's, before 1064
		return 1068
	case has("illegal double '") && has("' value found during parsing"):
		return 1367
	case strings.HasPrefix(msg, "incorrect column specifier for column '"):
		return 1063
	case strings.HasPrefix(msg, "too long enumeration/set value for column "):
		return 3505 // ER_TOO_LONG_SET_ENUM_VALUE
	case strings.HasPrefix(msg, "too many strings for column ") && strings.HasSuffix(msg, " and set"):
		return 1097 // ER_TOO_BIG_SET
	case strings.HasPrefix(msg, "illegal set '") && strings.HasSuffix(msg, "' value found during parsing"):
		return 1367 // ER_ILLEGAL_VALUE_FOR_TYPE
	case msg == "invalid display width. use year instead.":
		return 1818 // ER_INVALID_YEAR_COLUMN_LENGTH
	case strings.HasPrefix(msg, "converting column '") && (strings.HasSuffix(msg, " to text") || strings.HasSuffix(msg, " to blob")):
		return 1246 // ER_AUTO_CONVERT
	case strings.HasPrefix(msg, "display width out of range for column '"):
		return 1439
	case strings.HasPrefix(msg, "invalid size for column '"):
		return 3013
	case msg == "datetime function: time field overflow", msg == "datetime function: datetime field overflow":
		return 1441
	case strings.HasPrefix(msg, "unknown system variable '"):
		return 1193
	case strings.HasPrefix(msg, "transaction characteristics can't be changed while a transaction is in progress"):
		return 1568
	case strings.HasPrefix(msg, "column '") && has("' has duplicated value '"):
		return 1291
	case has("recursive query aborted after "):
		return 3636 // ER_CTE_MAX_RECURSION_DEPTH
	case has("too-big precision "): // CAST checks are the parser's too, before 1064
		return 1426
	case has("too big scale "):
		return 1425
	case has("for float(m,d), double(m,d) or decimal(m,d), m must be >= d"):
		return 1427
	case has("references invalid table(s) or column(s) or function(s)"):
		return 1356
	case strings.HasPrefix(msg, "invalid utf8mb4 character string: "), strings.HasPrefix(msg, "invalid utf8mb3 character string: "):
		return 1300 // ER_INVALID_CHARACTER_STRING
	case has("default function cannot be used with default value expressions"):
		return 3773 // ER_DEFAULT_AS_VAL_GENERATED
	case has("frame start or end is negative, null or of non-integral type"):
		return 3586 // ER_WINDOW_FRAME_ILLEGAL (checked by the parser)
	case has("frame start cannot be unbounded following."):
		return 3584 // ER_WINDOW_FRAME_START_ILLEGAL
	case has("frame end cannot be unbounded preceding."):
		return 3585 // ER_WINDOW_FRAME_END_ILLEGAL
	case has("' for function uuid_to_bin", "' for function bin_to_uuid", "' for function str_to_date",
		"' for function unhex", "' for function inet_aton", "' for function inet6_aton",
		"' for function inet_ntoa", "' for function inet6_ntoa"):
		return 1411 // ER_WRONG_VALUE_FOR_TYPE
	case has("kdf option size is invalid"):
		return 3238 // ER_AES_INVALID_KDF_OPTION_SIZE
	case has("kdf method name is not valid"):
		return 3235 // ER_AES_INVALID_KDF_NAME
	case has("for kdf method pbkdf2_hmac iterations value less than 1000"):
		return 3236 // ER_AES_INVALID_KDF_ITERATIONS
	case msg == "<iv> option ignored":
		return 1618 // ER_WARN_OPTION_IGNORED
	case has("is too short. must be at least 16 bytes long"):
		return 1882 // ER_AES_INVALID_IV
	case has("incorrect parameter count in the call to native function"):
		return 1582 // ER_WRONG_PARAMCOUNT_TO_NATIVE_FCT (checked by the parser)
	case strings.HasPrefix(msg, "parse error: unknown column '"):
		return 1054 // an INSERT column list's qualifier (the parser's)
	case has("each row of a values clause must have at least one column"):
		return 3942 // ER_TABLE_VALUE_CONSTRUCTOR_MUST_HAVE_COLUMNS (the parser's)
	case has("number of partitions = 0 is not an allowed value"):
		return 1504 // ER_NO_PARTS_ERROR (the parser's)
	case has("operand should contain ") && has(" column(s)"):
		return 1241 // ER_OPERAND_COLUMNS (row widths are checked by the parser)
	case has("unresolved table name `") && strings.HasSuffix(msg, "` in locking clause."):
		return 3568 // ER_UNRESOLVED_TABLE_LOCK (checked by the parser)
	case has("` appears in multiple locking clauses."):
		return 3569 // ER_DUPLICATE_TABLE_LOCK
	// Named window errors (namedWindowError, checked by the parser).
	case strings.HasPrefix(msg, "parse error: window name '") && strings.HasSuffix(msg, "' is not defined."):
		return 3579 // ER_WINDOW_NO_SUCH_WINDOW
	case strings.HasSuffix(msg, "there is a circularity in the window dependency graph."):
		return 3580 // ER_WINDOW_CIRCULARITY_IN_WINDOW_GRAPH
	case strings.HasSuffix(msg, "a window which depends on another cannot define partitioning."):
		return 3581 // ER_WINDOW_NO_CHILD_PARTITIONING
	case strings.HasPrefix(msg, "parse error: window '") && strings.HasSuffix(msg, "' has a frame definition, so cannot be referenced by another window."):
		return 3582 // ER_WINDOW_NO_INHERIT_FRAME
	case strings.HasPrefix(msg, "parse error: window '") && strings.HasSuffix(msg, "' since both contain an order by clause."):
		return 3583 // ER_WINDOW_NO_REDEFINE_ORDER_BY
	case strings.HasPrefix(msg, "parse error: window '") && strings.HasSuffix(msg, "' is defined twice."):
		return 3591 // ER_WINDOW_DUPLICATE_NAME
	case has("parse error", "syntax error"):
		return 1064
	case has("invalid argument for logarithm"):
		return 3020 // ER_INVALID_ARGUMENT_FOR_LOGARITHM
	case has("division by zero", "division by 0"):
		return 1365
	case strings.HasPrefix(msg, "value is out of range for json_table's column '"):
		return 3669 // ER_JT_VALUE_OUT_OF_RANGE
	case has("out of range"):
		return 1264
	case has("data too long"):
		return 1406
	case has("incorrect column name"):
		return 1166
	case has("specified twice"):
		return 1110
	case has("is not updatable") && strings.HasPrefix(msg, "column '"):
		return 1348
	case has("is not insertable-into"):
		return 1471
	case strings.HasPrefix(msg, "can not delete from join view '"):
		return 1395
	case strings.HasPrefix(msg, "can not modify more than one base table through a join view '"):
		return 1393
	case has("check option failed"):
		return 1369
	case strings.HasPrefix(msg, "replace cannot be executed as it requires deleting rows that are not in the view"):
		return 3059
	case has("of the update is not updatable", "of the delete is not updatable", "of the insert is not updatable"):
		return 1288
	case has("invalid use of null value"):
		return 1138
	case has("you are using safe update mode"):
		return 1175
	case has("scalar subquery returned") && has("instead of 1"):
		return 1242
	case has("unknown prepared statement handler"):
		return 1243
	case has("incorrect date value", "incorrect datetime value", "incorrect time value"):
		return 1292
	case has("data truncated"):
		return 1265
	case has("operand should contain"):
		return 1241
	case has("resignal when handler not active"):
		return 1645
	case has("invalid json path"):
		return 3143
	case has("path expressions may not contain the * and ** tokens"):
		return 3149
	case has("the path expression '$' is not allowed"):
		return 3153
	case has("has a generated column dependency"):
		return 3108
	case has("has a partitioning function dependency"):
		return 3855 // ER_DEPENDENT_BY_PARTITION_FUNC
	case has("a blob field is not allowed in partition function"):
		return 1502 // ER_BLOB_FIELD_IN_PART_FUNC_ERROR
	case has("this partition function is not allowed"):
		return 1564 // ER_PARTITION_FUNCTION_IS_NOT_ALLOWED
	case has("constant, random or timezone-dependent expressions in (sub)partitioning function are not allowed"):
		return 1486 // ER_CONST_EXPR_IN_PARTITION_FUNC_ERROR
	case has("the partition function returns the wrong type"):
		return 1491 // ER_PARTITION_FUNC_NOT_ALLOWED_ERROR
	case has("foreign keys are not yet supported in conjunction with partitioning"):
		return 1506 // ER_FOREIGN_KEY_ON_PARTITIONED
	case strings.HasPrefix(msg, "generated column can refer only to generated columns defined prior to it"):
		return 3107 // ER_GENERATED_COLUMN_NON_PRIOR
	case has("hence column cannot be dropped or renamed"):
		return 3959
	case unknownProcedure.MatchString(msg):
		return 1305
	case spArgCount.MatchString(msg):
		return 1318
	case strings.HasPrefix(msg, "function ") && strings.HasSuffix(msg, " does not exist"),
		strings.HasPrefix(msg, "event ") && strings.HasSuffix(msg, " does not exist"),
		strings.HasPrefix(msg, "unknown function: "):
		return 1305
	case has("is not found in the table"):
		return 3821
	case strings.HasPrefix(strings.ToLower(msg), "constraint '") && strings.HasSuffix(msg, "' does not exist."):
		return 3940
	case strings.Contains(msg, "key column '") && strings.HasSuffix(msg, "' doesn't exist in table"):
		return 1072 // ADD PRIMARY KEY or a FULLTEXT key over a missing column
	case has("doesn't exist in table"):
		return 1176
	case has("cannot truncate a table referenced"):
		return 1701
	case strings.HasPrefix(msg, "cannot drop table") && has("referenced by foreign key"):
		return 3730
	case strings.HasPrefix(msg, "a path expression is not a path to a cell in an array"):
		return 3165 // ER_INVALID_JSON_PATH_ARRAY_CELL
	case strings.HasPrefix(msg, "'changing the stored status' is not supported"),
		strings.HasPrefix(msg, "'defining a virtual generated column as primary key' is not supported"):
		return 3106 // ER_UNSUPPORTED_ACTION_ON_GENERATED_COLUMN
	case strings.HasPrefix(msg, "incorrect year value: '"):
		return 1525 // ER_WRONG_VALUE: CAST('abc' AS YEAR)
	case strings.HasPrefix(msg, "truncated incorrect "):
		return 1292 // ER_TRUNCATED_WRONG_VALUE: a string read as a number
	case strings.HasPrefix(msg, "invalid json value for cast to "):
		return 3156 // ER_INVALID_JSON_VALUE_FOR_CAST
	case strings.HasPrefix(msg, "missing value for json_table column '"):
		return 3665 // ER_JT_MISSING_VALUE
	case strings.HasPrefix(msg, "can't store an array or an object in the scalar json_table column '"):
		return 3666 // ER_WRONG_JSON_TABLE_VALUE
	case has("invalid integer value", "invalid real value", "invalid decimal value", "incorrect integer value", "incorrect decimal value: '"):
		return 1366
	case has("incorrect string value: '") && has("' for column '"):
		return 1366 // ER_TRUNCATED_WRONG_VALUE_FOR_FIELD: bytes that are no UTF-8
	case strings.HasPrefix(msg, "invalid default value for '"):
		return 1067
	case strings.HasPrefix(msg, "blob, text, geometry or json column '") && strings.HasSuffix(msg, "' can't have a default value"):
		return 1101 // ER_BLOB_CANT_HAVE_DEFAULT
	case strings.HasPrefix(msg, "column length too big for column '"):
		return 1074
	case has("ambiguous column name: "), has("in field list is ambiguous"), has("in from clause is ambiguous"):
		return 1052
	case strings.HasPrefix(msg, "unknown column '"), strings.HasPrefix(msg, "error in derived table '") && has("': unknown column '"),
		// a multi-table UPDATE/DELETE's join, under "failed to execute UPDATE join: "
		strings.HasPrefix(msg, "failed to execute ") && has(": unknown column '"):
		return 1054
	case has("columns but", "column count doesn't match", "insert...select column count mismatch"):
		return 1136
	case has("value specified for generated column"):
		return 3105
	case has("invalid json text in argument "):
		return 3141 // ER_INVALID_JSON_TEXT_IN_PARAM
	case has("invalid json type in argument ") && has("an object is required"):
		return 3853 // ER_INVALID_JSON_TYPE
	case has("invalid json text"):
		return 3140
	case has("cannot create a json value from a string with character set 'binary'"):
		return 3144 // ER_INVALID_JSON_CHARSET
	case has(") was larger than max_allowed_packet ("):
		return 1301 // ER_WARN_ALLOWED_PACKET_OVERFLOWED
	case has("json documents may not contain null member names"):
		return 3158 // ER_JSON_DOCUMENT_NULL_KEY
	case strings.HasPrefix(msg, "invalid data type for json data in argument "):
		return 3146 // ER_INVALID_TYPE_FOR_JSON
	case strings.HasPrefix(msg, "incorrect type for argument ") && has(" in function json_"):
		return 3064 // ER_INCORRECT_TYPE
	case strings.HasPrefix(msg, "could not parse argument to digest function: "):
		return 3676 // STATEMENT_DIGEST of no statement
	// Stored program errors (pkg/engine/routine_exec.go).
	case has("result consisted of more than one row"):
		return 1172
	case strings.HasPrefix(msg, "event '") && strings.HasSuffix(msg, "' already exists"):
		return 1537
	case strings.HasPrefix(msg, "unknown event '"):
		return 1539
	case has("can't be set to the value of"):
		return 1231 // ER_WRONG_VALUE_FOR_VAR
	case strings.HasPrefix(msg, "incorrect argument type to variable '"):
		return 1232 // ER_WRONG_TYPE_FOR_VAR
	case strings.HasPrefix(msg, "column '") && strings.HasSuffix(msg, "' cannot be part of fulltext index"):
		return 1283 // ER_BAD_FT_COLUMN
	case strings.HasSuffix(msg, " delayed is no longer supported. the statement was converted to insert.") || strings.HasSuffix(msg, " delayed is no longer supported. the statement was converted to replace."):
		return 3005 // ER_DELAYED_NOT_SUPPORTED
	case strings.HasSuffix(msg, "which is not in select list; this is incompatible with distinct"):
		return 3065 // ER_FIELD_IN_ORDER_NOT_SELECT
	case strings.HasPrefix(msg, "unknown storage engine '"):
		return 1286 // ER_UNKNOWN_STORAGE_ENGINE
	case strings.HasPrefix(msg, "using storage engine "):
		return 1266 // ER_WARN_USING_OTHER_HANDLER
	case strings.HasPrefix(msg, "sql_mode=0x") && strings.HasSuffix(msg, " is not supported."):
		return 3899 // ER_UNSUPPORTED_SQL_MODE
	case has("when the system variable 'sql_require_primary_key' is set"):
		return 3750 // ER_TABLE_WITHOUT_PK
	case strings.HasPrefix(msg, "invalid default collation ") && strings.HasSuffix(msg, ": utf8mb4_0900_ai_ci or utf8mb4_general_ci expected"):
		return 3721 // ER_INVALID_DEFAULT_UTF8MB4_COLLATION
	case strings.HasPrefix(msg, "variable '") && (strings.HasSuffix(msg, "' is a global variable") || strings.HasSuffix(msg, "' is a session variable")):
		return 1238 // ER_INCORRECT_GLOBAL_LOCAL_VAR
	case strings.HasPrefix(msg, "variable '") && strings.HasSuffix(msg, "' is a read only variable"):
		return 1238 // ER_INCORRECT_GLOBAL_LOCAL_VAR
	case strings.HasPrefix(msg, "variable '") && strings.HasSuffix(msg, "' is a session variable and can't be used with set global"):
		return 1228 // ER_LOCAL_VARIABLE
	case strings.HasPrefix(msg, "variable '") && strings.HasSuffix(msg, "' is a global variable and should be set with set global"):
		return 1229 // ER_GLOBAL_VARIABLE
	case has("is read-only. use set global to assign the value"):
		return 1621 // ER_VARIABLE_IS_READONLY
	case has("unknown or incorrect time zone"):
		return 1298
	case strings.HasPrefix(msg, "unknown locale: '"):
		return 1649 // ER_UNKNOWN_LOCALE
	case strings.HasPrefix(msg, "unknown collation: '"):
		return 1273 // ER_UNKNOWN_COLLATION
	case strings.HasPrefix(msg, "collation '") && has("' is not valid for character set '"):
		return 1253 // ER_COLLATION_CHARSET_MISMATCH
	case strings.HasPrefix(msg, "unknown character set: '"):
		return 1115 // ER_UNKNOWN_CHARACTER_SET
	case has("running with the --secure-file-priv option"), has("running with the --read-only option"):
		return 1290
	case has("a table must have at least one visible column"):
		return 4028
	case has("has a functional index dependency"):
		return 3837
	case has("functional index on a column is not supported"):
		return 3762
	case strings.HasPrefix(msg, "expression of functional index '") && has("contains a disallowed function."):
		return 3758
	case strings.HasPrefix(msg, "recursive limit ") && strings.Contains(msg, " (as set by the max_sp_recursion_depth variable)"):
		return 1456
	case strings.HasPrefix(msg, "undeclared variable: "):
		return 1327
	case has("no data - zero rows fetched"):
		return 1329
	case has("case not found for case statement"):
		return 1339
	case strings.HasPrefix(msg, "function ") && strings.HasSuffix(msg, " ended without return"):
		return 1321 // ER_SP_NORETURNEND
	case has("recursive stored functions and triggers are not allowed"):
		return 1424 // ER_SP_NO_RECURSION
	case has("the used select statements have a different number of columns"):
		return 1222
	}
	var syn *query.SyntaxError
	if errors.As(err, &syn) {
		return 1064 // a parser error without the engine's "parse error: " prefix (COM_STMT_PREPARE)
	}
	return mysqlErrUnknown
}

// sendEngineError sends err with its MySQL error code. A SIGNAL from a
// trigger is sent as its own error: code, SQLSTATE and message text only.
func (c *MySQLClient) sendEngineError(err error) error {
	var sig *catalog.SignalError
	if errors.As(err, &sig) {
		c.recordError(sig.Errno, sig.Message)
		return c.sendErrorPacketState(sig.Errno, sig.SQLState, sig.Message)
	}
	code, msg := mysqlErrorText(err, c.database)
	c.recordError(code, msg)
	return c.sendErrorPacket(code, msg)
}

// recordError keeps an error for SHOW WARNINGS / SHOW ERRORS.
func (c *MySQLClient) recordError(code uint16, msg string) {
	if c.session != nil {
		c.session.RecordError(int(code), msg)
	}
}

// mysqlErrorText is an engine error's MySQL code and message (database:
// the connection's, for messages naming it).
func mysqlErrorText(err error, database string) (uint16, string) {
	var sig *catalog.SignalError
	if errors.As(err, &sig) {
		return sig.Errno, sig.Message // a SIGNALed condition keeps its own number
	}
	var coded *engine.CodedError
	if errors.As(err, &coded) {
		return coded.Code, coded.Msg // worded by the engine, paths included
	}
	code := mysqlErrorCode(err)
	msg := sanitizeMySQLError(err)
	switch code {
	case 1062:
		// MySQL 8 names the key with its table ('users.email') and
		// joins composite values with '-'.
		var dup *catalog.DuplicateKeyError
		if errors.As(err, &dup) {
			msg = dup.MySQLMessage()
		} else {
			msg = mysqlDuplicateEntryMessage(msg)
		}
	case 1064:
		// MySQL's wording, near the token the parser failed at.
		var syn *query.SyntaxError
		if errors.As(err, &syn) && !strings.Contains(msg, "not supported") {
			msg = syn.MySQLMessage() // an unsupported form keeps saying so
		}
	case 1048:
		msg = mysqlNotNullMessage(msg)
	case 1247:
		// MySQL's text, without the engine's derived-table wrapper.
		var forward *catalog.ForwardReferenceError
		if errors.As(err, &forward) {
			msg = forward.Error()
		}
		var groupRef *catalog.GroupFunctionReferenceError
		if errors.As(err, &groupRef) {
			msg = groupRef.Error()
		}
	case 1051:
		// A qualified star naming no source: the table as written, no
		// schema (#74); DROP TABLE's 1051 names the schema.
		var star *catalog.UnknownStarTableError
		if errors.As(err, &star) {
			msg = star.Error()
			break
		}
		db := database
		if db == "" {
			db = catalog.DefaultSchemaName
		}
		msg = mysqlStandardMessage(code, msg, db)
	case 1305:
		var missing *engine.MissingRoutineError
		if errors.As(err, &missing) {
			msg = missing.Error() // SHOW CREATE names no schema
			break
		}
		db := database
		if db == "" {
			db = catalog.DefaultSchemaName
		}
		msg = mysqlStandardMessage(code, msg, db)
	case 3819:
		var chk *catalog.CheckError
		if errors.As(err, &chk) && chk.Name != "" {
			msg = "Check constraint '" + chk.Name + "' is violated."
		}
	case 1451, 1452:
		// MySQL's wording names the constraint, its columns and the
		// referenced table; ORMs read them (Prisma's P2003 field).
		var fkErr *catalog.ForeignKeyError
		if errors.As(err, &fkErr) {
			db := database
			if db == "" {
				db = catalog.DefaultSchemaName
			}
			msg = fkErr.MySQLMessage(db)
		}
	default:
		db := database
		if db == "" {
			db = catalog.DefaultSchemaName
		}
		msg = mysqlStandardMessage(code, msg, db)
	}
	return code, msg
}

var (
	dupIndexValue  = regexp.MustCompile(`duplicate value '(.*)' in index (\S+)`)
	dupColumnValue = regexp.MustCompile(`UNIQUE constraint failed: (\S+) \(duplicate value '(.*)'\)`)
	dupPrimaryKey  = regexp.MustCompile(`duplicate primary key value(?: '(.*)')?`)
	dupColumn      = regexp.MustCompile(`UNIQUE constraint failed: (?:index )?(\S+)$`)
)

var notNullColumn = regexp.MustCompile(`column '([^']*)' cannot be null`)

var (
	unknownColumn    = regexp.MustCompile(`column not found: (\S+)`)
	unknownTable     = regexp.MustCompile(`table '([^']*)' not found`)
	unknownIndex     = regexp.MustCompile(`index '([^']*)' not found`)
	unknownFunction  = regexp.MustCompile(`^FUNCTION (\S+) does not exist$`)
	unknownProcedure = regexp.MustCompile(`^procedure (\S+) not found$`)
	spArgCount       = regexp.MustCompile(`(?i)^Incorrect number of arguments for (FUNCTION|PROCEDURE) ([^;. ]+)(; .*)$`)
	unknownSavepoint = regexp.MustCompile(`(?i)savepoint '?([^' ]+)'? does not exist`)
	valueCountRow    = regexp.MustCompile(`(?i)value count at row (\d+)`)
	notViewMsg       = regexp.MustCompile(`^'([^']+)' is not (VIEW|BASE TABLE)$`)
	// invalidViewMsg is the engine's 1356 text, whose view has no schema.
	invalidViewMsg = regexp.MustCompile(`^View '([^']+)'( references invalid .*)$`)
	columnNamed    = regexp.MustCompile(`column '([^']*)'`)
	indexExistsMsg = regexp.MustCompile(`index already exists: (\S+)`)
	dropReferenced = regexp.MustCompile(`cannot drop table (\S+): referenced by foreign key (\S+) on table (\S+)`)
)

// mysqlStandardMessage words common errors as MySQL 8 does, keeping the
// engine's text when it does not have the expected shape. Tools and
// people search for MySQL's wording; drivers read the code.
// duplicateColumn matches the engine's error for a column name a table
// already has.
var duplicateColumn = regexp.MustCompile(`column (\S+) already exists in table \S+`)

// columnNotFound matches the engine's error for a column ALTER TABLE
// names but the table lacks (MySQL's 1054 "Unknown column 'c' in 't'").
var columnNotFound = regexp.MustCompile(`^column '?([^' ]+)'? (?:not found|does not exist) in table '?([^' ]+)'?$`)

// keyColumnNotFound matches CREATE INDEX on a column the table lacks
// (MySQL's 1072 "Key column 'c' doesn't exist in table").
// A CREATE TABLE key, full-text key or foreign key names the column with
// the engine's prefix (quoted or not).
var keyColumnNotFound = regexp.MustCompile(`^(?:(?:creating (?:full-text )?index [^:]+: |foreign key )column '?([^' ]+)'?|column '([^']+)') not found in table '?[^' ]+'?$`)

// keyColumnName is the column a keyColumnNotFound message names.
func keyColumnName(msg string) (string, bool) {
	m := keyColumnNotFound.FindStringSubmatch(msg)
	if m == nil {
		return "", false
	}
	if m[1] != "" {
		return m[1], true
	}
	return m[2], true
}

func mysqlStandardMessage(code uint16, msg, db string) string {
	switch code {
	case 3636:
		if i := strings.Index(msg, "Recursive query aborted after "); i > 0 {
			return msg[i:] // without the CTE's name
		}
	case 1210:
		if i := strings.Index(msg, "Incorrect arguments to "); i > 0 {
			return msg[i:] // without the parser's "parse error: " prefix
		}
	case 1221:
		if i := strings.Index(msg, "Incorrect usage of "); i > 0 {
			return msg[i:] // without the parser's prefix
		}
	case 1284, 1289, 1800, 1801, 1308, 1309, 1310, 1319, 1330, 1407, 1641, 1646:
		// Stored program bodies: without the parser's "parse error:
		// error parsing procedure body: " prefixes.
		for _, p := range []string{"parse error: ", "error parsing procedure body: "} {
			msg = strings.TrimPrefix(msg, p)
		}
		return msg
	case 1442:
		if i := strings.Index(msg, "Can't update table '"); i > 0 {
			return msg[i:] // without the trigger wrappers
		}
	case 3157:
		return "The JSON document exceeds the maximum depth." // without "column 'j': "
	case 3573, 3575:
		if i := strings.Index(msg, "Recursive Common Table Expression '"); i > 0 {
			return msg[i:] // without the engine's "recursive CTE r: "
		}
	case 1066:
		if i := strings.Index(msg, "Not unique table/alias: '"); i > 0 {
			return msg[i:] // without the parser's "parse error: " prefix
		}
	case 1109:
		if i := strings.Index(msg, "Unknown table '"); i > 0 {
			return msg[i:] // without the parser's "parse error: " prefix
		}
	case 1056, 1059, 1069, 1070, 1102, 1103, 1111, 1116, 1117, 1166, 1280, 1458, 1628, 1629, 1688, 3061, 1241, 1504, 3568, 3569, 3579, 3580, 3581, 3582, 3583, 3591, 3593, 3595, 3942, 3954:
		return strings.TrimPrefix(msg, "parse error: ") // the parser's checks (namedWindowError, lockingTargetError, ...)
	case 1473:
		return "Too high level of nesting for select" // without the derived tables' prefixes
	case 1567:
		return "Incorrect partition name"
	case 1222:
		return "The used SELECT statements have a different number of columns" // without a derived table's prefix
	case 1792:
		return "Cannot execute statement in a READ ONLY transaction."
	case 1360:
		return "Trigger does not exist"
	case 1356:
		if m := invalidViewMsg.FindStringSubmatch(msg); m != nil && !strings.Contains(m[1], ".") {
			return "View '" + db + "." + m[1] + "'" + m[2]
		}
	case 1347:
		if m := notViewMsg.FindStringSubmatch(msg); m != nil && !strings.Contains(m[1], ".") {
			return "'" + db + "." + m[1] + "' is not " + m[2]
		}
	case 1288:
		if i := strings.Index(msg, "The target table "); i > 0 {
			return msg[i:] // without the parser's "parse error: " prefix
		}
	case 1205:
		return "Lock wait timeout exceeded; try restarting transaction"
	case 1089:
		if i := strings.Index(msg, "Incorrect prefix key"); i > 0 {
			return msg[i:] // without the CREATE TABLE's "creating index k: " prefix
		}
	case 1072:
		if name, ok := keyColumnName(msg); ok {
			return "Key column '" + name + "' doesn't exist in table"
		}
		if i := strings.Index(msg, "Key column '"); i > 0 {
			return msg[i:] // without the key's "creating full-text index k: " prefix
		}
	case 1060:
		if i := strings.Index(msg, "Duplicate column name '"); i > 0 {
			return msg[i:] // without the engine's "error in derived table 'd': "
		}
		if m := duplicateColumn.FindStringSubmatch(msg); m != nil {
			return "Duplicate column name '" + m[1] + "'"
		}
	case 1369:
		if name, ok := strings.CutPrefix(msg, "CHECK OPTION failed '"); ok && !strings.Contains(name, ".") {
			return "CHECK OPTION failed '" + db + "." + name // the view, qualified by the database
		}
	case 1242:
		return "Subquery returns more than 1 row"
	case 1054:
		if i := strings.Index(msg, "Unknown column '"); i > 0 {
			return msg[i:] // without the engine's "error in derived table 'd': "
		}
		if m := columnNotFound.FindStringSubmatch(msg); m != nil {
			return "Unknown column '" + m[1] + "' in '" + m[2] + "'"
		}
		if col, ok := strings.CutPrefix(msg, "column not found in ORDER BY: "); ok {
			return "Unknown column '" + col + "' in 'order clause'"
		}
		if m := unknownColumn.FindStringSubmatch(msg); m != nil {
			col := m[1]
			if i := strings.LastIndexByte(col, '.'); i >= 0 {
				col = col[i+1:]
			}
			return "Unknown column '" + col + "' in 'field list'"
		}
	case 1146:
		if m := unknownTable.FindStringSubmatch(msg); m != nil {
			return "Table '" + db + "." + m[1] + "' doesn't exist"
		}
	case 1318:
		if m := spArgCount.FindStringSubmatch(msg); m != nil {
			return "Incorrect number of arguments for " + strings.ToUpper(m[1]) + " " + db + "." + m[2] + m[3]
		}
	case 1305:
		if m := unknownProcedure.FindStringSubmatch(msg); m != nil {
			if name, ok := strings.CutPrefix(m[1], "function:"); ok {
				return "FUNCTION " + db + "." + name + " does not exist" // a stored function's key
			}
			return "PROCEDURE " + db + "." + m[1] + " does not exist"
		}
		if m := unknownFunction.FindStringSubmatch(msg); m != nil {
			return "FUNCTION " + db + "." + m[1] + " does not exist"
		}
		if name, ok := strings.CutPrefix(msg, "unknown function: "); ok {
			return "FUNCTION " + db + "." + strings.ToLower(name) + " does not exist"
		}
		if m := unknownSavepoint.FindStringSubmatch(msg); m != nil {
			return "SAVEPOINT " + m[1] + " does not exist"
		}
	case 1091:
		if m := unknownIndex.FindStringSubmatch(msg); m != nil {
			return "Can't DROP '" + m[1] + "'; check that column/key exists"
		}
	case 1353:
		return "In definition of view, derived table or common table expression, SELECT list and column names list have different column counts"
	case 1235:
		if i := strings.Index(msg, "This version of MySQL doesn't yet support"); i > 0 {
			return msg[i:] // without the parser's "parse error: " prefix
		}
	case 3143:
		if i := strings.Index(msg, "Invalid JSON path expression. The error is around"); i > 0 {
			return msg[i:] // without the caller's "invalid JSON path: " prefix
		}
	case 1068:
		return "Multiple primary key defined"
	case 1367:
		if i := strings.Index(msg, "Illegal double '"); i >= 0 {
			return msg[i:] // without the parser's "parse error: " prefix
		}
	case 3566:
		if i := strings.Index(msg, "Access to native function '"); i >= 0 {
			return msg[i:] // CREATE VIEW's "failed to parse view query: " too
		}
	case 1425, 1426, 1427, 3586, 3584, 3585, 1582:
		return strings.TrimPrefix(msg, "parse error: ") // CAST(x AS DECIMAL(m,d)) is checked by the parser
	case 1136:
		if m := valueCountRow.FindStringSubmatch(msg); m != nil {
			return "Column count doesn't match value count at row " + m[1]
		}
		return "Column count doesn't match value count at row 1"
	case 1365:
		return "Division by 0"
	case 1701:
		if rest, ok := strings.CutPrefix(msg, "Cannot truncate a table referenced in a foreign key constraint (`"); ok && !strings.HasPrefix(rest, db+"`.`") {
			return "Cannot truncate a table referenced in a foreign key constraint (`" + db + "`.`" + rest
		}
	case 1395:
		if name, ok := strings.CutPrefix(msg, "Can not delete from join view '"); ok && !strings.Contains(name, ".") {
			return "Can not delete from join view '" + db + "." + name
		}
	case 1393:
		if name, ok := strings.CutPrefix(msg, "Can not modify more than one base table through a join view '"); ok && !strings.Contains(name, ".") {
			return "Can not modify more than one base table through a join view '" + db + "." + name
		}
	case 1394:
		if name, ok := strings.CutPrefix(msg, "Can not insert into join view '"); ok && !strings.Contains(name, ".") {
			return "Can not insert into join view '" + db + "." + name
		}
	case 1423:
		if name, ok := strings.CutPrefix(msg, "Field of view '"); ok && !strings.Contains(name[:max(strings.Index(name, "'"), 0)], ".") {
			return "Field of view '" + db + "." + name
		}
	case 1051:
		if m := unknownTableBare.FindStringSubmatch(msg); m != nil {
			// DROP TABLE a, b names every missing table: 'db.a,db.b'.
			names := strings.Split(m[1], ",")
			for i, n := range names {
				names[i] = db + "." + n
			}
			return "Unknown table '" + strings.Join(names, ",") + "'"
		}
	case 1292:
		if m := incorrectTemporalValue.FindStringSubmatch(msg); m != nil {
			return "Incorrect " + m[2] + " value: '" + m[3] + "' for column '" + m[1] + "' at row " + errorRow(msg)
		}
	case 1052:
		if i := strings.Index(msg, "ambiguous column name: "); i >= 0 {
			col, clause := msg[i+len("ambiguous column name: "):], "field list"
			if j := strings.IndexAny(col, " ,;"); j >= 0 {
				if rest, ok := strings.CutPrefix(col[j:], " in "); ok && rest != "" {
					clause = rest // the clause the name is in (where clause, ...)
				}
				col = col[:j]
			}
			return "Column '" + col + "' in " + clause + " is ambiguous"
		}
		// MySQL's own wording (a join's FROM clause, catalog_join_group.go
		// and catalog_using_operands.go) behind a statement's prefix, such
		// as "failed to execute UPDATE join: ".
		if i := strings.Index(msg, "Column '"); i > 0 && strings.HasSuffix(msg, " is ambiguous") {
			return msg[i:]
		}
	case 1366:
		if m := invalidNumberValue.FindStringSubmatch(msg); m != nil {
			kind := "integer"
			switch m[2] {
			case "real":
				kind = "double"
			case "decimal":
				kind = "decimal"
			}
			return "Incorrect " + kind + " value: '" + strings.ReplaceAll(m[3], `\"`, `"`) + "' for column '" + m[1] + "' at row " + errorRow(msg)
		}
		if i := strings.Index(msg, "Incorrect string value: '"); i >= 0 {
			text := msg[i:] // "column 'c': Incorrect string value: ..." from the column's check
			if j := strings.LastIndex(text, " at row "); j >= 0 {
				text = text[:j]
			}
			return text + " at row " + errorRow(msg)
		}
	case 1406:
		if m := columnNamed.FindStringSubmatch(msg); m != nil {
			return "Data too long for column '" + m[1] + "' at row " + errorRow(msg)
		}
	case 1264:
		if strings.HasPrefix(msg, "Out of range value for column '") && strings.HasSuffix(msg, "' at row 1") {
			return msg // already MySQL's text (a clamped CAST, whose name may hold quotes)
		}
		if m := columnNamed.FindStringSubmatch(msg); m != nil {
			return "Out of range value for column '" + m[1] + "' at row " + errorRow(msg)
		}
	case 1265:
		if i := strings.Index(msg, "Data truncated for column '"); i > 0 && strings.HasPrefix(msg, "column '") {
			msg = msg[i:] // "column 's': Data truncated ..." from a column check
		}
		if strings.HasPrefix(msg, "Data truncated for column '") && !strings.Contains(msg, " at row ") {
			return msg + " at row 1"
		}
	case 1061:
		if m := indexExistsMsg.FindStringSubmatch(msg); m != nil {
			return "Duplicate key name '" + m[1] + "'"
		}
	case 3730:
		if m := dropReferenced.FindStringSubmatch(msg); m != nil {
			return "Cannot drop table '" + m[1] + "' referenced by a foreign key constraint '" + m[2] + "' on table '" + m[3] + "'."
		}
	}
	return msg
}

// mysqlNotNullMessage words a NOT NULL violation as MySQL does, "Column 'c'
// cannot be null" (it read "NOT NULL constraint failed: column 'c' cannot
// be null"); drivers and ORMs read the column name from it.
func mysqlNotNullMessage(msg string) string {
	if m := notNullColumn.FindStringSubmatch(msg); m != nil {
		return "Column '" + m[1] + "' cannot be null"
	}
	return msg
}

// mysqlDuplicateEntryMessage words a duplicate-key error as MySQL does,
// "Duplicate entry 'v' for key 'k'": clients take the key name from it
// (Prisma's P2002 target).
func mysqlDuplicateEntryMessage(msg string) string {
	if strings.Contains(msg, "Duplicate entry '") {
		return msg
	}
	value, key := "", ""
	if m := dupIndexValue.FindStringSubmatch(msg); m != nil {
		value, key = m[1], m[2]
	} else if m := dupColumnValue.FindStringSubmatch(msg); m != nil {
		value, key = m[2], m[1]
	} else if m := dupPrimaryKey.FindStringSubmatch(msg); m != nil {
		value, key = m[1], "PRIMARY"
	} else if m := dupColumn.FindStringSubmatch(msg); m != nil {
		key = m[1]
	} else if strings.HasPrefix(strings.ToLower(msg), "duplicate entry '") {
		return "D" + msg[1:]
	} else {
		return msg
	}
	return fmt.Sprintf("Duplicate entry '%s' for key '%s'", value, key)
}

// mysqlPathPattern matches a file system path in an error message: a
// token starting with / or a drive letter, after the start of the message,
// a space, a quote or a parenthesis.
var mysqlPathPattern = regexp.MustCompile(`(^|[\s'"(=])(/[^\s'"()]*/[^\s'"()]*|[A-Za-z]:\\[^\s'"()]*)`)

// sanitizeMySQLError returns err's message with file system paths (which
// tell a client about the server's layout) replaced. Only path-like
// tokens are replaced: everything after the first "/" used to be cut, so
// "duplicate value 'a/b'" or "AND CHAIN" in "COMMIT/ROLLBACK" lost their
// meaning.
func sanitizeMySQLError(err error) string {
	msg := mysqlPathPattern.ReplaceAllString(err.Error(), "${1}(path)")
	// A session's temporary table is named by the name it was given
	// (engine temp_tables.go: catalog names are __tmp<session>__<name>).
	if strings.Contains(msg, "__tmp") {
		msg = tempTablePrefix.ReplaceAllString(msg, "")
	}
	// UPDATE and INSERT wrap an expression's error with the column;
	// MySQL sends the expression's own message (BIGINT UNSIGNED value is
	// out of range in ..., DOUBLE value is out of range in ..., Invalid
	// JSON text ...).
	msg = setExpressionPrefix.ReplaceAllString(msg, "")
	return msg
}

var setExpressionPrefix = regexp.MustCompile(`^(?:INSERT...SELECT failed: )?failed to evaluate (?:SET expression|value|ON UPDATE) for column '[^']*': |^INSERT...SELECT failed: ` +
	// WHERE, GROUP BY and aggregate argument evaluation wrap the same way.
	`|^(?:group by: )?failed to evaluate (?:WHERE|GROUP BY expression|aggregate expression) in table \S+: |^failed to evaluate \w+ argument: |^WHERE evaluation error: `)

var tempTablePrefix = regexp.MustCompile(`__tmp\d+__`)

// incorrectTemporalValue is the engine's text of a DATE/DATETIME value a
// column refused: "column 'd': incorrect date value: '2024-02-30'".
// invalidNumberValue matches enforceColumnTypes' "column 'c': invalid integer value \"x\"".
var invalidNumberValue = regexp.MustCompile(`column '([^']+)': invalid (integer|real|decimal) value "(.*)"(?: at row \d+)?$`)

var incorrectTemporalValue = regexp.MustCompile(`column '([^']+)': incorrect (date|datetime|time) value: '(.*)'(?: at row \d+)?$`)

// errorRow is the row an engine message names (" at row n", ALTER TABLE
// MODIFY's conversions), else 1.
func errorRow(msg string) string {
	if i := strings.LastIndex(msg, " at row "); i >= 0 {
		n := msg[i+len(" at row "):]
		end := 0
		for end < len(n) && n[end] >= '0' && n[end] <= '9' {
			end++
		}
		if end > 0 {
			return n[:end] // LOAD DATA appends "(around line n)"
		}
	}
	return "1"
}

// isUnknownStarTable reports a qualified star naming no source (#74),
// also when a statement wraps it.
func isUnknownStarTable(err error) bool {
	var star *catalog.UnknownStarTableError
	return errors.As(err, &star)
}

// unknownTableBare is the engine's 1051 text without a schema.
var unknownTableBare = regexp.MustCompile(`^Unknown table '([^'.]+)'(?:: table not found)?$`)

// mysqlRegexpErrors are the ICU pattern errors MySQL reports, by message
// (catalog_regexp_errors.go words Go's errors so).
var mysqlRegexpErrors = []struct {
	prefix string
	code   uint16
}{
	{"illegal argument to a regular expression.", 3685},
	{"index out of bounds in regular expression search.", 3686},
	{"syntax error in regular expression on line ", 3688},
	{"unrecognized escape sequence in regular expression.", 3689},
	{"the regular expression contains a feature that is not implemented", 3690},
	{"mismatched parenthesis in regular expression.", 3691},
	{"incorrect description of a {min,max} interval.", 3692},
	{"the maximum is less than the minumum in a {min,max} interval.", 3693}, //nolint:misspell // MySQL's spelling
	{"invalid back-reference in regular expression.", 3694},
	{"the look-behind assertion exceeds the limit in regular expression.", 3695},
	{"the regular expression contains an unclosed bracket expression.", 3696},
	{"the regular expression contains an [x-y] character range", 3697},
	{"overflow in the regular expression backtrack stack.", 3698},
	{"timeout exceeded in regular expression match.", 3699},
	{"a capture group has an invalid name.", 3887},
	{"incorrect parameters in the call to native function '", 1583},
	{"you can't specify target table '", 1093},
}

func mysqlRegexpErrorCode(msg string) (uint16, bool) {
	for _, e := range mysqlRegexpErrors {
		if strings.HasPrefix(msg, e.prefix) {
			return e.code, true
		}
	}
	return 0, false
}

// windowArgumentsMessage reports the 1210 for a window function's
// argument (NTILE(0), NTH_VALUE(v, 1.5)) and for LIKE's ESCAPE.
func windowArgumentsMessage(msg string) bool {
	for _, fn := range []string{"ntile", "nth_value", "lag", "lead", "escape"} {
		if strings.HasSuffix(msg, "incorrect arguments to "+fn) {
			return true
		}
	}
	return false
}
