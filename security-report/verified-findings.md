# Verification log

11 independent findings: 10 local reproductions + 1 scanner/advisory verification. F01–F07 high, F08–F10 medium, F11 low. The findings are given with fixed IDs in `SECURITY-REPORT.md`.

- F01: Separate real processes, WAL enabled, barrier-enforced order; single-open control succeeds. Parent/child check all write/close errors. Definitively reproduced.
- F02: The source opens with the same key; restore checksum succeeds, no salt, the target cannot be opened. Definitively reproduced.
- F03: UPDATE control on the same DB/row/schedule succeeds; REPLACE dirty read; rollback returns to the committed value. Verified with two independent proofs. It was stated that this is known debt.
- F04: SnapshotIsolation and Serializable, compared against the ReadCommitted control, have the same nonrepeatable read behavior, and commit does not return an error. Definitively reproduced; it was noted that the general isolation limit is documented.
- F05: Through the real auth middleware, the restricted token gets 403 for a direct SELECT, and 200 plus another principal's literal for history. Reproduced in the main-session rerun.
- F06: A real reset handler call leaves the open transaction; the AbortConnTransaction control fixes it. Reproduced in the main-session rerun. No specific external pool behavior was proven.
- F07: Current Docker build, standard capability control on the same image succeeds, prod capability failure. Definitively reproduced.
- F08: govulncheck reported the reachable symbol and toolchain version; the official Go advisory was checked. No real certificate attack was carried out; the conditional impact was explained.
- F09: Current image + exact default compose environment gives a security validation error; the correct behavior of the guard must be preserved. Availability/config defect.
- F10: Disposable copy of the real Makefile and deterministic go-command failure injection; the control platform is produced, release exit 0 despite the missing platform. Definitively reproduced; the real dist was not touched.
- F11: npm test points to a nonexistent file. Definitively reproduced; the example SDK limitation was noted.

## Not taken as confirmed findings

- Web UI inline onclick/HTML escape XSS candidate: no browser execution proof; not counted among confirmed vulnerabilities.
- Global visibility of saved queries: static design similar to history; not counted as an additional finding because no independent runtime authorization proof was done.
- Initial website test timeout: occurred under parallel CPU load, the serial rerun passed 5/5. Not taken as a product bug.
- Example/test tokens were not presented as real hardcoded production secrets.
- The backup Encrypt option returns an explicit error when unsupported; it was not reported as a plaintext bypass.
- The absence of automatic HA, the absence of certification for all MySQL drivers, and SLO capacity limits were stated as separate architectural gaps.

## Method

The `evidence-audit` evidence/control discipline and the `security-check` recon/hunt/verify/report flow were used. Because the user asked for the whole system and for a report only, the narrow scope selection/fix/promote steps were not applied. Three areas were reviewed in parallel; it was not presented as if a complete separate scan had been done for all 48 categories. The security sub-session could not be completed; its two existing safe local proofs were rerun by the root.
