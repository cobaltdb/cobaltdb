# Validation results

- `make verify`: gofmt passed; `go build ./...` and `go vet ./...` passed (Makefile sequential). The full `go test ./...` was cut off in the engine package after 507.634s with `signal: terminated`; `make verify` exit 2. Other packages PASS. There is no evidence of an assertion failure or Go timeout; the source of the signal was not determined and it was recorded as an environment boundary. The full gate is not PASS.
- `staticcheck ./...`: PASS, exit 0.
- `golangci-lint run ./...`: PASS, exit 0, `0 issues.`
- `govulncheck ./...`: FAIL, exit 3; one reachable standard library advisory. Full output in evidence/govulncheck.txt.
- `go test ./pkg/storage ./pkg/backup ./pkg/replication -count=1`: PASS. Details in storage-results.md.
- Production Dockerfile build: PASS. Production capability proof on the same image: expected assertion FAIL / issue confirmed.
- Website build and lint: PASS. Website tests: serial rerun PASS, 5/5; the timeout under the initial parallel load was not counted as a product defect.
- JS SDK `npm test`: FAIL, test.js does not exist.
- New local defect proofs: intentional assertion FAIL / exit 1 because the issue exists. These results are not presented as the product being fixed or as regression-suite failures.
- `git diff --check`: PASS. Starting source tree clean; at the end only the new security-report/ exists. The ignored .temp_files evidence was retained.
- `make race` / full race suite: NOT RUN; this report makes no race-clean claim. After the normal full suite finished, a limited race check was started separately; no full race certification was done.
- Benchmarks/load certification: NOT RUN. Source was not changed and there are other CPU-heavy jobs on the shared host; no reliable capacity baseline is presented.
- Live production and third-party SDK/ORM integrity certification: NOT RUN.

## Checks after the cut-off full suite

- `go test -short ./pkg/engine`: **PASS**, exit 0, 27.942s. Does not cover the long statistical tests; it is not an equivalent certification replacing the cut-off full suite.
- `CGO_ENABLED=1 go test -race ./pkg/storage ./pkg/backup ./pkg/replication ./pkg/protocol -count=1`: **PASS**, exit 0; storage 3.338s, backup 1.388s, replication 8.778s, protocol 3.909s.
- Full Go normal gate: **not PASS**, engine `signal: terminated`; full race: **NOT RUN**. The focused results do not remove these limits.
