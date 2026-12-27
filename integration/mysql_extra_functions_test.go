package integration

import "testing"

// MySQL builtins found missing by probing every function name MySQL 8.4's
// help tables list; expected values are MySQL 8.4's.
func TestMySQLExtraFunctions(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"aes", "SELECT HEX(AES_ENCRYPT('text', 'key')), AES_DECRYPT(AES_ENCRYPT('secret', UNHEX(SHA2('pw', 512))), UNHEX(SHA2('pw', 512))), AES_DECRYPT('bad', 'k')", "15E36637363712FC2E699B9C95B75393|secret|NULL"},
		{"aes long key", "SELECT HEX(AES_ENCRYPT('exactly 16 bytes', 'a much longer key than sixteen bytes')) = HEX(AES_ENCRYPT('exactly 16 bytes', 'a much longer key than sixteen bytes')), LENGTH(AES_ENCRYPT('exactly 16 bytes', 'k'))", "true|32"},
		{"random bytes", "SELECT LENGTH(RANDOM_BYTES(16))", "16"},
		{"inet6", "SELECT HEX(INET6_ATON('10.0.5.9')), INET6_NTOA(INET6_ATON('fdfe::5a55:caff:fefa:9089')), INET6_NTOA(INET6_ATON('::ffff:1.2.3.4')), INET6_NTOA(INET6_ATON('::1.2.3.4')), INET6_NTOA(INET6_ATON('::1')), INET6_ATON('garbage')", "0A000509|fdfe::5a55:caff:fefa:9089|::ffff:1.2.3.4|::1.2.3.4|::1|NULL"},
		{"is ip", "SELECT IS_IPV4('10.0.5.9'), IS_IPV4('10.0.5.256'), IS_IPV6('::1'), IS_IPV6('10.0.5.9'), IS_IPV4_COMPAT(INET6_ATON('::10.0.5.9')), IS_IPV4_COMPAT(INET6_ATON('::1')), IS_IPV4_MAPPED(INET6_ATON('::ffff:10.0.5.9'))", "1|0|1|0|1|0|1"},
		{"to_seconds", "SELECT TO_SECONDS('2009-11-29'), TO_SECONDS('2009-11-29 13:43:32'), TO_SECONDS(950501)", "63426672000|63426721412|62966505600"},
		{"format", "SELECT FORMAT_BYTES(512), FORMAT_BYTES(1048576), FORMAT_BYTES(123456789), FORMAT_PICO_TIME(0), FORMAT_PICO_TIME(3501), FORMAT_PICO_TIME(188732396662000)", " 512 bytes|1.00 MiB|117.74 MiB|  0 ps|3.50 ns|3.15 min"},
		{"format exponent", "SELECT FORMAT_BYTES(1e23), FORMAT_BYTES(1e30), FORMAT_PICO_TIME(8.64e21), FORMAT_PICO_TIME(-8.64e22)", "86736.17 EiB|8.67e+11 EiB|1.00e+05 d|-1.00e+06 d"},
		{"misc", "SELECT LOCALTIME() IS NOT NULL, LOCALTIMESTAMP() IS NOT NULL, NAME_CONST('n', 14), BENCHMARK(10, 1 + 1), CURRENT_ROLE(), LOAD_FILE('/etc/passwd'), UUID_SHORT() < UUID_SHORT()", "true|true|14|0|NONE|NULL|true"},
	})
}
