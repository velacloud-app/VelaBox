package updater

import (
	"fmt"
	"strconv"
	"strings"
)

// SemVer represents a parsed semantic version (MAJOR.MINOR.PATCH[-PRERELEASE][+BUILD]).
type SemVer struct {
	Major      int
	Minor      int
	Patch      int
	Prerelease []string
	Build      string
}

// ParseSemVer parses a semantic version string with an optional leading "v" or "V".
func ParseSemVer(raw string) (SemVer, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return SemVer{}, fmt.Errorf("empty version string")
	}
	if s[0] == 'v' || s[0] == 'V' {
		s = s[1:]
	}
	if s == "" {
		return SemVer{}, fmt.Errorf("invalid version %q", raw)
	}

	var build string
	if mainPart, buildPart, hasBuild := strings.Cut(s, "+"); hasBuild {
		if buildPart == "" {
			return SemVer{}, fmt.Errorf("invalid version %q: empty build metadata", raw)
		}
		build = buildPart
		s = mainPart
	}

	var prerelease []string
	if corePart, prePart, hasPre := strings.Cut(s, "-"); hasPre {
		if prePart == "" {
			return SemVer{}, fmt.Errorf("invalid version %q: empty prerelease", raw)
		}
		parts := strings.Split(prePart, ".")
		for _, p := range parts {
			if p == "" {
				return SemVer{}, fmt.Errorf("invalid version %q: empty prerelease identifier", raw)
			}
			for i := 0; i < len(p); i++ {
				c := p[i]
				if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '-') {
					return SemVer{}, fmt.Errorf("invalid version %q: illegal character in prerelease", raw)
				}
			}
		}
		prerelease = parts
		s = corePart
	}

	core := strings.Split(s, ".")
	if len(core) != 3 {
		return SemVer{}, fmt.Errorf("invalid version %q: expected MAJOR.MINOR.PATCH", raw)
	}
	nums := make([]int, 3)
	for i, part := range core {
		if part == "" {
			return SemVer{}, fmt.Errorf("invalid version %q: empty numeric component", raw)
		}
		if len(part) > 1 && part[0] == '0' {
			return SemVer{}, fmt.Errorf("invalid version %q: leading zero in numeric component %q", raw, part)
		}
		for j := 0; j < len(part); j++ {
			if part[j] < '0' || part[j] > '9' {
				return SemVer{}, fmt.Errorf("invalid version %q: non-numeric component %q", raw, part)
			}
		}
		n, err := strconv.Atoi(part)
		if err != nil || n < 0 {
			return SemVer{}, fmt.Errorf("invalid version %q: numeric overflow in %q", raw, part)
		}
		nums[i] = n
	}

	return SemVer{
		Major:      nums[0],
		Minor:      nums[1],
		Patch:      nums[2],
		Prerelease: prerelease,
		Build:      build,
	}, nil
}

// String returns the canonical SemVer representation without a leading "v".
func (v SemVer) String() string {
	var b strings.Builder
	b.WriteString(strconv.Itoa(v.Major))
	b.WriteByte('.')
	b.WriteString(strconv.Itoa(v.Minor))
	b.WriteByte('.')
	b.WriteString(strconv.Itoa(v.Patch))
	if len(v.Prerelease) > 0 {
		b.WriteByte('-')
		b.WriteString(strings.Join(v.Prerelease, "."))
	}
	if v.Build != "" {
		b.WriteByte('+')
		b.WriteString(v.Build)
	}
	return b.String()
}

// Compare compares two parsed semantic versions according to SemVer 2.0.0 precedence rules.
// Returns -1 if v < other, 0 if v == other, and +1 if v > other.
func (v SemVer) Compare(other SemVer) int {
	if v.Major != other.Major {
		return cmpInt(v.Major, other.Major)
	}
	if v.Minor != other.Minor {
		return cmpInt(v.Minor, other.Minor)
	}
	if v.Patch != other.Patch {
		return cmpInt(v.Patch, other.Patch)
	}
	aPre := v.Prerelease
	bPre := other.Prerelease
	if len(aPre) == 0 && len(bPre) == 0 {
		return 0
	}
	// Normal release has higher precedence than prerelease.
	if len(aPre) == 0 {
		return 1
	}
	if len(bPre) == 0 {
		return -1
	}

	limit := len(aPre)
	if len(bPre) < limit {
		limit = len(bPre)
	}
	for i := 0; i < limit; i++ {
		if c := comparePrereleaseIdent(aPre[i], bPre[i]); c != 0 {
			return c
		}
	}
	return cmpInt(len(aPre), len(bPre))
}

func comparePrereleaseIdent(a, b string) int {
	if a == b {
		return 0
	}
	aNum, aIsNum := parseDigits(a)
	bNum, bIsNum := parseDigits(b)
	switch {
	case aIsNum && bIsNum:
		return cmpUint64(aNum, bNum)
	case aIsNum && !bIsNum:
		// Numeric identifiers always have lower precedence than non-numeric identifiers.
		return -1
	case !aIsNum && bIsNum:
		return 1
	default:
		if a < b {
			return -1
		}
		return 1
	}
}

func parseDigits(s string) (uint64, bool) {
	if s == "" {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func cmpInt(a, b int) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func cmpUint64(a, b uint64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

// CompareSemVer parses and compares two semantic version strings.
func CompareSemVer(a, b string) (int, error) {
	va, err := ParseSemVer(a)
	if err != nil {
		return 0, err
	}
	vb, err := ParseSemVer(b)
	if err != nil {
		return 0, err
	}
	return va.Compare(vb), nil
}

// IsNewer returns true if candidate is strictly newer than current.
func IsNewer(candidate, current string) (bool, error) {
	cmp, err := CompareSemVer(candidate, current)
	if err != nil {
		return false, err
	}
	return cmp > 0, nil
}

// SameVersion reports whether two semantic version strings represent the same release precedence.
func SameVersion(a, b string) bool {
	cmp, err := CompareSemVer(a, b)
	return err == nil && cmp == 0
}

// NormalizeVersion returns the canonical SemVer string (without leading "v") if valid,
// or trimmed input otherwise.
func NormalizeVersion(raw string) string {
	v, err := ParseSemVer(raw)
	if err != nil {
		return strings.TrimSpace(raw)
	}
	return v.String()
}
