package storage

// readSaltFile reads a salt sidecar file the read-write way (tests).
func readSaltFile(path string) ([]byte, error) {
	return readSaltFileMode(path, false)
}
