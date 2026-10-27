# Dependency and toolchain review — 2026-10-23

`govulncheck ./...` reported one reachable standard library vulnerability with exit 3. Full output: [govulncheck](evidence/govulncheck.txt).

- **GO-2026-6809 / CVE-2026-111943**, `crypto/x509.Certificate.Verify`.
- Toolchain in use **go1.26.9**, first fixed 1.26 release **go1.26.10**.
- Scanner call trace: `pkg/server/server.go:586` → `io.ReadFull` → TLS certificate verification.
- Impact is conditional: in certain environments where the trust store has not been updated, intermediate certificates that are no longer trusted may be accepted. A scanner reachability result does not mean that a real attack was carried out.
- Official advisory verified: [Go vulnerability database](https://pkg.go.dev/vuln/GO-2026-6809).
- `go.mod:5`, the Docker build version and `.github/workflows/ci.yml:25` must be updated together; the binaries must be rebuilt.
- The scanner reported no reachable vulnerabilities in the third-party packages in use; it reported one additional advisory in required modules that is not called. This is not a claim that all dependency ecosystems are clean.
- A full npm/Python/Java CVE inventory was not run. Website build/lint/test results are in the deployment report. No new dependency or scanner was installed.
