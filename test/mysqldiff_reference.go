package test

// MySQL reference releases of the differential runner (P01 tasks #7 and
// #8): which image a live run starts, how the server's identity is
// checked, and how a step's per-version MySQL expectation replaces the
// default (8.4) one. See testdata/mysqldiff/README.md.

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// DefaultDiffReference is the reference whose expectations a fixture's
// mysql/expect fields hold; other references override them per step.
const DefaultDiffReference = "8.4"

// DiffReference is one pinned MySQL release.
type DiffReference struct {
	Name          string
	Image         string
	VersionPrefix string
	// UpdateSince is the first patch release reporting the four-part
	// version through VERSION_WITH_UPDATE() (MySQL 8.4.13); 0 means the
	// series never has it, so the function must be absent (1305).
	UpdateSince int
}

var diffReferences = map[string]DiffReference{
	// MySQL 8.4.13 (VERSION_WITH_UPDATE() 8.4.13.1), Official Image index.
	"8.4": {
		Name:          "8.4",
		Image:         "docker.io/library/mysql@sha256:dda33f32f0a2dce4cdbf3ffc3ea4db2a99d8f3fa4f22ad41986995f5b9fa46e5",
		VersionPrefix: "8.4.",
		UpdateSince:   13,
	},
	// MySQL 8.0.46, the final 8.0 release, Official Image index.
	"8.0": {
		Name:          "8.0",
		Image:         "docker.io/library/mysql@sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b",
		VersionPrefix: "8.0.",
	},
}

// DiffReferenceNames lists the known references, default first.
func DiffReferenceNames() []string {
	names := []string{DefaultDiffReference}
	for n := range diffReferences {
		if n != DefaultDiffReference {
			names = append(names, n)
		}
	}
	sort.Strings(names[1:])
	return names
}

// DiffReferenceByName returns a reference; "" is the default.
func DiffReferenceByName(name string) (DiffReference, error) {
	if name == "" {
		name = DefaultDiffReference
	}
	r, ok := diffReferences[name]
	if !ok {
		return DiffReference{}, fmt.Errorf("unknown MySQL reference %q (known: %s)", name, strings.Join(DiffReferenceNames(), ", "))
	}
	return r, nil
}

// CheckIdentity checks the server's VERSION() and VERSION_WITH_UPDATE()
// against the reference and returns the most exact version it reports:
// the four-part version where the release has it, else VERSION(). A
// release without VERSION_WITH_UPDATE() must refuse it with 1305 (no such
// function); any other failure, or a value where none can exist, is
// refused rather than taken as the version.
func (r DiffReference) CheckIdentity(version, update *string, updateErr *DiffError) (string, error) {
	if version == nil {
		return "", fmt.Errorf("VERSION() not recorded")
	}
	if !strings.HasPrefix(*version, r.VersionPrefix) {
		return "", fmt.Errorf("VERSION() is %q, want the %s series", *version, r.Name)
	}
	digits := ""
	for _, ch := range strings.TrimPrefix(*version, r.VersionPrefix) {
		if ch < '0' || ch > '9' {
			break
		}
		digits += string(ch)
	}
	patch, err := strconv.Atoi(digits)
	if err != nil {
		return "", fmt.Errorf("VERSION() %q has no patch number", *version)
	}
	if r.UpdateSince > 0 && patch >= r.UpdateSince {
		core := r.VersionPrefix + digits
		if update == nil {
			return "", fmt.Errorf("VERSION_WITH_UPDATE() not recorded on %s (%v)", core, updateErr)
		}
		if !strings.HasPrefix(*update, core+".") {
			return "", fmt.Errorf("VERSION_WITH_UPDATE() is %q, not an update of %s", *update, core)
		}
		return *update, nil
	}
	if update != nil {
		return "", fmt.Errorf("VERSION_WITH_UPDATE() returned %q on %s, which has no such function", *update, *version)
	}
	if updateErr == nil || updateErr.Code != 1305 {
		return "", fmt.Errorf("VERSION_WITH_UPDATE() on %s: want error 1305, got %v", *version, updateErr)
	}
	return *version, nil
}

func sameDiffExpect(a, b *DiffExpect) bool {
	ja, errA := json.Marshal(a)
	jb, errB := json.Marshal(b)
	return errA == nil && errB == nil && string(ja) == string(jb)
}

// ResolveDiffStep gives the step as it applies to a reference: the
// reference's MySQL override, if any, replaces the MySQL side of the
// default expectations. If MySQL is then expected to behave like CobaltDB
// the step becomes a shared expectation, otherwise a pinned difference.
func ResolveDiffStep(s DiffStep, ref string) DiffStep {
	out := s
	out.MySQLVersions = nil
	o, ok := s.MySQLVersions[ref]
	if !ok {
		return out
	}
	cob := s.CobaltDB
	if cob == nil {
		cob = s.Expect
	}
	if o != nil && cob != nil && sameDiffExpect(o, cob) {
		out.Expect, out.MySQL, out.CobaltDB = cob, nil, nil
		return out
	}
	out.Expect, out.MySQL, out.CobaltDB = nil, o, cob
	return out
}

// ResolveDiffCase resolves every step of a case for a reference.
func ResolveDiffCase(c DiffCase, ref string) DiffCase {
	out := c
	out.Steps = make([]DiffStep, len(c.Steps))
	for i, s := range c.Steps {
		out.Steps[i] = ResolveDiffStep(s, ref)
	}
	return out
}

func validateDiffVersions(s DiffStep) error {
	for v, o := range s.MySQLVersions {
		if v == DefaultDiffReference {
			return fmt.Errorf("mysql_versions overrides the default reference %s: edit expect/mysql instead", v)
		}
		if _, ok := diffReferences[v]; !ok {
			return fmt.Errorf("mysql_versions names unknown reference %q", v)
		}
		if o == nil {
			return fmt.Errorf("mysql_versions[%s] is empty", v)
		}
	}
	return nil
}
