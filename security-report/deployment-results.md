# Deployment / CI / SDK readiness audit — 2026-10-23

Scope: current Dockerfile, Docker Compose files, config reference, .github/workflows/ci.yml, Makefile release, SDK wrappers, website tooling. Product source was not patched. Startup checks used a newly built current-source image `cobaltdb:audit-deployment-20261023`, not stale repository binaries.

## DEP-01 — High — production Compose cannot start the server

- Location: `docker-compose.prod.yml:32` (`cap_drop: ALL`) and `Dockerfile:66` (`exec su-exec cobaltdb:cobaltdb ...`).
- The image starts as root, then su-exec needs to change supplementary groups, GID and UID. Production removes the capabilities required for those transitions. Every startup fails before the server process runs; `restart: unless-stopped` creates a restart loop.
- Proof: `sh .temp_files/deployment_audit/prove_prod_capabilities.sh` → exit 1. Control: same current image with standard capabilities prints `CobaltDB Server dev`. Production hardening case: `su-exec: setgroups(1000): Operation not permitted`; `PROBLEM CONFIRMED`.
- Output retained: `.temp_files/deployment_audit/prod-capabilities-output.txt`.
- Remediation: initialize volume ownership separately and start the final process directly as UID/GID 1000 (remove privilege-changing wrapper in this path). Alternatively explicitly design the minimum capability set required by initialization; keep the application unprivileged. Add a production-container startup smoke check to CI.

## DEP-02 — Medium — documented default Compose quick start fails security validation

- Location: `docker-compose.yml:10-17`; related incorrect statement `DOCKER.md:185` says the default file sets `COBALTDB_ALLOW_CLEARTEXT_AUTH=true`, but it does not.
- Compose binds authenticated wire/MySQL listeners to all interfaces without TLS or the explicitly required development exception. The server correctly refuses this configuration at `cmd/cobaltdb-server/main.go:175`.
- Proof: `.temp_files/deployment_audit/prove_default_compose.sh` invokes the current image with the exact Compose environment → exit 1 and `Invalid security configuration: authentication without TLS is not allowed on non-loopback wire address ":4200"`. Control: version invocation succeeds.
- This is an availability/documentation defect, not an authentication bypass. The secure server guard should remain.
- Remediation: provide a working documented local-development configuration (prefer TLS, or explicitly scoped loopback exposure plus documented exception) and keep the separate production deployment secure.

## DEP-03 — Medium — release target reports success despite failed cross-compiles

- Location: `Makefile:142-155`.
- The shell loop has no fail-fast/error aggregation. A failed build is overwritten by a later successful iteration. `make release` can checksum and report successful completion while expected platform binaries are missing, or old files in dist are retained.
- Deterministic failure injection proof: `python3 .temp_files/deployment_audit/prove_release_failure.py` copies the exact current Makefile into a disposable directory, puts a stub Go command on PATH that fails linux/amd64 builds (exit 42) while producing the other outputs. It does not alter the real dist tree or invoke a cross-compiler.
- Control: darwin/arm64 output exists. Expected: nonzero release status. Actual: `exit status 0`, linux/amd64 output missing, `Release artifacts built in dist/`, `PROBLEM CONFIRMED` (proof exit 1).
- Output retained: `.temp_files/deployment_audit/release-output.txt`.
- Remediation: fail on each compile error, stage artifacts in a fresh directory, verify the complete expected platform matrix before checksumming/publishing. CI currently has no release-matrix smoke check.

## DEP-04 — Low — JS SDK declared test command points to a nonexistent file

- Location: `sdk/js/package.json:7`.
- `npm --prefix sdk/js test` → exit 1, `Cannot find module '.../sdk/js/test.js'` (MODULE_NOT_FOUND).
- Wrappers explicitly declare themselves community examples, so do not claim this establishes a production SDK correctness/security defect. It establishes that their own test target is unusable and they are not covered by the Go-only CI.
- Remediation: provide meaningful SDK integration tests if these wrappers are part of supported production surface; otherwise remove the nonexistent target and clearly document the unsupported boundary.

## Validation and boundaries

- `docker build -t cobaltdb:audit-deployment-20261023 .` PASS, current Dockerfile builds.
- Current-image production capability proof: defect reproduced with passing control.
- Current-image default Compose env proof: defect reproduced with passing control.
- Release failure injection: defect reproduced with passing unaffected platform control.
- `npm --prefix website run build`: PASS (TypeScript + Vite production build).
- `npm --prefix website run lint`: PASS.
- `npm --prefix website test`: initial run failed home-page test at its 5000ms timeout while several CPU-intensive jobs ran; serial retry PASS (5/5 tests). Treat initial timeout as environmental/load sensitivity, not confirmed website product failure.
- `npm --prefix sdk/js test`: FAIL missing test.js, as above.
- CI pins action SHAs and read-only contents permission; no expression-injection or pull_request_target issue found in the present workflow.
- Frontend/npm tests, SDK tests, container startup, vulnerability scanner and release build validation are absent from the current CI workflow. This is a static coverage gap, not evidence of an additional vulnerability.
- Docker cross-platform build explicitly hardcodes GOARCH=amd64 (`Dockerfile:29`, `Dockerfile:35`); arm64 image support was not tested and should not be claimed.
- Backup helper is documented as filesystem-only and unsuitable for online-consistent application backups (`DOCKER.md:105` onward); did not relabel that acknowledged restriction as a new durability finding.
- No production deployment or real user data was touched. No product source edits, commits or pushes.
