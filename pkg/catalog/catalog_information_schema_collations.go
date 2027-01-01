package catalog

// informationSchemaBinaryColumns lists the information_schema columns
// MySQL 8.4 declares with a binary collation (utf8mb3_bin): schema and
// table names, types, defaults, comments and other texts compare and sort
// byte-wise (uppercase before lowercase: Metabase lists DATABASECHANGELOG
// before action). The others (column, index and constraint names: MySQL's
// utf8mb3_tolower_ci and general_ci) fold. Generated from MySQL's own
// information_schema.COLUMNS.
var informationSchemaBinaryColumns = map[string]bool{
	"TABLES_EXTENSIONS.TABLE_CATALOG":                   true,
	"TABLES_EXTENSIONS.TABLE_SCHEMA":                    true,
	"TABLES_EXTENSIONS.TABLE_NAME":                      true,
	"COLUMNS_EXTENSIONS.TABLE_CATALOG":                  true,
	"COLUMNS_EXTENSIONS.TABLE_SCHEMA":                   true,
	"COLUMNS_EXTENSIONS.TABLE_NAME":                     true,
	"TABLE_CONSTRAINTS_EXTENSIONS.CONSTRAINT_CATALOG":   true,
	"TABLE_CONSTRAINTS_EXTENSIONS.CONSTRAINT_SCHEMA":    true,
	"TABLE_CONSTRAINTS_EXTENSIONS.TABLE_NAME":           true,
	"SCHEMATA_EXTENSIONS.CATALOG_NAME":                  true,
	"SCHEMATA_EXTENSIONS.SCHEMA_NAME":                   true,
	"VIEW_ROUTINE_USAGE.TABLE_CATALOG":                  true,
	"VIEW_ROUTINE_USAGE.TABLE_SCHEMA":                   true,
	"VIEW_ROUTINE_USAGE.TABLE_NAME":                     true,
	"VIEW_ROUTINE_USAGE.SPECIFIC_CATALOG":               true,
	"VIEW_ROUTINE_USAGE.SPECIFIC_SCHEMA":                true,
	"USER_ATTRIBUTES.USER":                              true,
	"CHECK_CONSTRAINTS.CHECK_CLAUSE":                    true,
	"CHECK_CONSTRAINTS.CONSTRAINT_CATALOG":              true,
	"CHECK_CONSTRAINTS.CONSTRAINT_SCHEMA":               true,
	"COLLATIONS.PAD_ATTRIBUTE":                          true,
	"COLUMNS.COLUMN_COMMENT":                            true,
	"COLUMNS.COLUMN_DEFAULT":                            true,
	"COLUMNS.COLUMN_KEY":                                true,
	"COLUMNS.COLUMN_TYPE":                               true,
	"COLUMNS.DATA_TYPE":                                 true,
	"COLUMNS.GENERATION_EXPRESSION":                     true,
	"COLUMNS.TABLE_CATALOG":                             true,
	"COLUMNS.TABLE_NAME":                                true,
	"COLUMNS.TABLE_SCHEMA":                              true,
	"COLUMN_STATISTICS.SCHEMA_NAME":                     true,
	"COLUMN_STATISTICS.TABLE_NAME":                      true,
	"EVENTS.DEFINER":                                    true,
	"EVENTS.EVENT_CATALOG":                              true,
	"EVENTS.EVENT_COMMENT":                              true,
	"EVENTS.EVENT_DEFINITION":                           true,
	"EVENTS.EVENT_SCHEMA":                               true,
	"EVENTS.INTERVAL_FIELD":                             true,
	"EVENTS.SQL_MODE":                                   true,
	"EVENTS.STATUS":                                     true,
	"EVENTS.TIME_ZONE":                                  true,
	"FILES.FILE_NAME":                                   true,
	"FILES.TABLESPACE_NAME":                             true,
	"KEY_COLUMN_USAGE.CONSTRAINT_CATALOG":               true,
	"KEY_COLUMN_USAGE.CONSTRAINT_SCHEMA":                true,
	"KEY_COLUMN_USAGE.REFERENCED_TABLE_NAME":            true,
	"KEY_COLUMN_USAGE.REFERENCED_TABLE_SCHEMA":          true,
	"KEY_COLUMN_USAGE.TABLE_CATALOG":                    true,
	"KEY_COLUMN_USAGE.TABLE_NAME":                       true,
	"KEY_COLUMN_USAGE.TABLE_SCHEMA":                     true,
	"PARAMETERS.DATA_TYPE":                              true,
	"PARAMETERS.DTD_IDENTIFIER":                         true,
	"PARAMETERS.PARAMETER_MODE":                         true,
	"PARAMETERS.ROUTINE_TYPE":                           true,
	"PARAMETERS.SPECIFIC_CATALOG":                       true,
	"PARAMETERS.SPECIFIC_SCHEMA":                        true,
	"PARTITIONS.PARTITION_COMMENT":                      true,
	"PARTITIONS.PARTITION_DESCRIPTION":                  true,
	"PARTITIONS.PARTITION_EXPRESSION":                   true,
	"PARTITIONS.SUBPARTITION_EXPRESSION":                true,
	"PARTITIONS.TABLE_CATALOG":                          true,
	"PARTITIONS.TABLE_NAME":                             true,
	"PARTITIONS.TABLE_SCHEMA":                           true,
	"PARTITIONS.TABLESPACE_NAME":                        true,
	"REFERENTIAL_CONSTRAINTS.CONSTRAINT_CATALOG":        true,
	"REFERENTIAL_CONSTRAINTS.CONSTRAINT_SCHEMA":         true,
	"REFERENTIAL_CONSTRAINTS.DELETE_RULE":               true,
	"REFERENTIAL_CONSTRAINTS.MATCH_OPTION":              true,
	"REFERENTIAL_CONSTRAINTS.REFERENCED_TABLE_NAME":     true,
	"REFERENTIAL_CONSTRAINTS.TABLE_NAME":                true,
	"REFERENTIAL_CONSTRAINTS.UNIQUE_CONSTRAINT_CATALOG": true,
	"REFERENTIAL_CONSTRAINTS.UNIQUE_CONSTRAINT_SCHEMA":  true,
	"REFERENTIAL_CONSTRAINTS.UPDATE_RULE":               true,
	"ROUTINES.DATA_TYPE":                                true,
	"ROUTINES.DEFINER":                                  true,
	"ROUTINES.DTD_IDENTIFIER":                           true,
	"ROUTINES.EXTERNAL_LANGUAGE":                        true,
	"ROUTINES.ROUTINE_CATALOG":                          true,
	"ROUTINES.ROUTINE_COMMENT":                          true,
	"ROUTINES.ROUTINE_DEFINITION":                       true,
	"ROUTINES.ROUTINE_SCHEMA":                           true,
	"ROUTINES.ROUTINE_TYPE":                             true,
	"ROUTINES.SECURITY_TYPE":                            true,
	"ROUTINES.SQL_DATA_ACCESS":                          true,
	"ROUTINES.SQL_MODE":                                 true,
	"SCHEMATA.CATALOG_NAME":                             true,
	"SCHEMATA.DEFAULT_ENCRYPTION":                       true,
	"SCHEMATA.SCHEMA_NAME":                              true,
	"STATISTICS.EXPRESSION":                             true,
	"STATISTICS.INDEX_COMMENT":                          true,
	"STATISTICS.INDEX_SCHEMA":                           true,
	"STATISTICS.INDEX_TYPE":                             true,
	"STATISTICS.TABLE_CATALOG":                          true,
	"STATISTICS.TABLE_NAME":                             true,
	"STATISTICS.TABLE_SCHEMA":                           true,
	"TABLES.ROW_FORMAT":                                 true,
	"TABLES.TABLE_CATALOG":                              true,
	"TABLES.TABLE_NAME":                                 true,
	"TABLES.TABLE_SCHEMA":                               true,
	"TABLES.TABLE_TYPE":                                 true,
	"TABLE_CONSTRAINTS.CONSTRAINT_CATALOG":              true,
	"TABLE_CONSTRAINTS.CONSTRAINT_SCHEMA":               true,
	"TABLE_CONSTRAINTS.CONSTRAINT_TYPE":                 true,
	"TABLE_CONSTRAINTS.ENFORCED":                        true,
	"TABLE_CONSTRAINTS.TABLE_NAME":                      true,
	"TABLE_CONSTRAINTS.TABLE_SCHEMA":                    true,
	"TRIGGERS.ACTION_STATEMENT":                         true,
	"TRIGGERS.ACTION_TIMING":                            true,
	"TRIGGERS.DEFINER":                                  true,
	"TRIGGERS.EVENT_MANIPULATION":                       true,
	"TRIGGERS.EVENT_OBJECT_CATALOG":                     true,
	"TRIGGERS.EVENT_OBJECT_SCHEMA":                      true,
	"TRIGGERS.EVENT_OBJECT_TABLE":                       true,
	"TRIGGERS.SQL_MODE":                                 true,
	"TRIGGERS.TRIGGER_CATALOG":                          true,
	"TRIGGERS.TRIGGER_SCHEMA":                           true,
	"VIEWS.CHECK_OPTION":                                true,
	"VIEWS.DEFINER":                                     true,
	"VIEWS.IS_UPDATABLE":                                true,
	"VIEWS.SECURITY_TYPE":                               true,
	"VIEWS.TABLE_CATALOG":                               true,
	"VIEWS.TABLE_NAME":                                  true,
	"VIEWS.TABLE_SCHEMA":                                true,
	"VIEWS.VIEW_DEFINITION":                             true,
}

// informationSchemaColumnCollation is the collation a column of an
// information_schema table compares and sorts with.
func informationSchemaColumnCollation(table, column string) string {
	if toUpperFast(table) == "ST_UNITS_OF_MEASURE" && toUpperFast(column) == "CONVERSION_FACTOR" {
		return approxMarker + "DOUBLE" // a DOUBLE: SUM/ROUND of it are approximate
	}
	if t, ok := informationSchemaEnumColumns[toUpperFast(table)+"."+toUpperFast(column)]; ok {
		return enumMarker + t // sorted by position, as MySQL's ENUM columns
	}
	if informationSchemaBinaryColumns[toUpperFast(table)+"."+toUpperFast(column)] {
		return "utf8mb4_bin"
	}
	if digestTableNames[toLowerFast(table)] {
		return "utf8mb4_0900_ai_ci" // performance_schema's text columns
	}
	return "utf8mb4_general_ci"
}

// informationSchemaEnumColumns are MySQL 8.4's information_schema ENUM
// columns (utf8mb3_bin), which ORDER BY sorts by member position:
// ORDER BY ACTION_TIMING puts BEFORE first.
var informationSchemaEnumColumns = map[string]string{
	"COLLATIONS.PAD_ATTRIBUTE":             "enum('PAD SPACE','NO PAD')",
	"COLUMNS.COLUMN_KEY":                   "enum('','PRI','UNI','MUL')",
	"EVENTS.INTERVAL_FIELD":                "enum('YEAR','QUARTER','MONTH','DAY','HOUR','MINUTE','WEEK','SECOND','MICROSECOND','YEAR_MONTH','DAY_HOUR','DAY_MINUTE','DAY_SECOND','HOUR_MINUTE','HOUR_SECOND','MINUTE_SECOND','DAY_MICROSECOND','HOUR_MICROSECOND','MINUTE_MICROSECOND','SECOND_MICROSECOND')",
	"PARAMETERS.ROUTINE_TYPE":              "enum('FUNCTION','PROCEDURE')",
	"REFERENTIAL_CONSTRAINTS.DELETE_RULE":  "enum('NO ACTION','RESTRICT','CASCADE','SET NULL','SET DEFAULT')",
	"REFERENTIAL_CONSTRAINTS.MATCH_OPTION": "enum('NONE','PARTIAL','FULL')",
	"REFERENTIAL_CONSTRAINTS.UPDATE_RULE":  "enum('NO ACTION','RESTRICT','CASCADE','SET NULL','SET DEFAULT')",
	"RESOURCE_GROUPS.RESOURCE_GROUP_TYPE":  "enum('SYSTEM','USER')",
	"ROUTINES.ROUTINE_TYPE":                "enum('FUNCTION','PROCEDURE')",
	"ROUTINES.SECURITY_TYPE":               "enum('DEFAULT','INVOKER','DEFINER')",
	"ROUTINES.SQL_DATA_ACCESS":             "enum('CONTAINS SQL','NO SQL','READS SQL DATA','MODIFIES SQL DATA')",
	"SCHEMATA.DEFAULT_ENCRYPTION":          "enum('NO','YES')",
	"TABLES.ROW_FORMAT":                    "enum('Fixed','Dynamic','Compressed','Redundant','Compact','Paged')",
	"TABLES.TABLE_TYPE":                    "enum('BASE TABLE','VIEW','SYSTEM VIEW')",
	"TRIGGERS.ACTION_TIMING":               "enum('BEFORE','AFTER')",
	"TRIGGERS.EVENT_MANIPULATION":          "enum('INSERT','UPDATE','DELETE')",
	"VIEWS.CHECK_OPTION":                   "enum('NONE','LOCAL','CASCADED')",
	"VIEWS.IS_UPDATABLE":                   "enum('NO','YES')",
}
