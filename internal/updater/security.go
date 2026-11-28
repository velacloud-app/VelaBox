package updater

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"net/url"
	"strings"
)

const (
	// AllowedOfficialHost is the official VelaCloud artifact download host.
	AllowedOfficialHost = "download.velacloud.app"
	// MaxManifestBytes limits manifest JSON payload size to protect memory.
	MaxManifestBytes int64 = 1 << 20 // 1 MiB
	// MaxBinaryBytes limits downloaded executable binary size.
	MaxBinaryBytes int64 = 200 << 20 // 200 MiB

	// ELF header constants for 64-bit little-endian architecture verification.
	elfClass64      byte   = 2
	elfData2LSB     byte   = 1
	ELFMachineAMD64 uint16 = 0x003E
	ELFMachineARM64 uint16 = 0x00B7

	executableHeaderProbeBytes = 20
)

var (
	// ErrSecurityViolation indicates a fail-closed security rejection (non-HTTPS, host mismatch, SHA-256 or magic mismatch).
	ErrSecurityViolation = errors.New("security violation")
)

// IsLoopbackHost reports whether host is strictly a local loopback host used in tests.
func IsLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	return h == "127.0.0.1" || h == "localhost" || h == "::1"
}

// ValidateFeedURL validates a manifest feed URL under fail-closed transport rules:
// HTTPS is required for all hosts except explicit loopback hosts (127.0.0.1 / localhost / ::1).
func ValidateFeedURL(rawURL string) (*url.URL, error) {
	raw := strings.TrimSpace(rawURL)
	if raw == "" {
		return nil, fmt.Errorf("%w: empty update feed URL", ErrSecurityViolation)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid update URL %q: %v", ErrSecurityViolation, raw, err)
	}
	if u.User != nil {
		return nil, fmt.Errorf("%w: URL must not contain userinfo", ErrSecurityViolation)
	}
	host := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if host == "" {
		return nil, fmt.Errorf("%w: URL missing host", ErrSecurityViolation)
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	switch scheme {
	case "https":
		return u, nil
	case "http":
		if IsLoopbackHost(host) {
			return u, nil
		}
		return nil, fmt.Errorf("%w: insecure non-HTTPS URL rejected: %s", ErrSecurityViolation, host)
	default:
		return nil, fmt.Errorf("%w: unsupported URL scheme %q (https required)", ErrSecurityViolation, u.Scheme)
	}
}

// ValidateDownloadURL validates a binary download or redirect target URL against feedURL.
// Enforces HTTPS (no HTTPS->HTTP downgrade) and host pinning to feedURL.Hostname() or download.velacloud.app.
func ValidateDownloadURL(rawURL string, feedURL *url.URL) (*url.URL, error) {
	u, err := ValidateFeedURL(rawURL)
	if err != nil {
		return nil, err
	}
	if feedURL == nil {
		return nil, fmt.Errorf("%w: missing feed URL context", ErrSecurityViolation)
	}

	feedScheme := strings.ToLower(strings.TrimSpace(feedURL.Scheme))
	dlScheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if feedScheme == "https" && dlScheme != "https" {
		return nil, fmt.Errorf("%w: protocol downgrade from https to %s rejected", ErrSecurityViolation, dlScheme)
	}

	feedHost := strings.ToLower(strings.TrimSpace(feedURL.Hostname()))
	dlHost := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if dlHost == feedHost {
		return u, nil
	}
	if dlScheme == "https" && dlHost == AllowedOfficialHost {
		return u, nil
	}
	return nil, fmt.Errorf("%w: download host %q does not match feed host %q or %q", ErrSecurityViolation, dlHost, feedHost, AllowedOfficialHost)
}

// ValidateSHA256Hex validates that sum is a 64-character hexadecimal SHA-256 digest and returns lowercase hex.
func ValidateSHA256Hex(sum string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(sum))
	if len(s) != 64 {
		return "", fmt.Errorf("%w: invalid sha256 digest length %d (expected 64 hex chars)", ErrSecurityViolation, len(s))
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return "", fmt.Errorf("%w: invalid non-hex character in sha256 digest", ErrSecurityViolation)
		}
	}
	return s, nil
}

// ValidateAssetFormat verifies the manifest platform format is a directly replaceable raw binary.
func ValidateAssetFormat(format string) error {
	f := strings.ToLower(strings.TrimSpace(format))
	switch f {
	case "", "binary", "raw", "elf", "macho":
		return nil
	default:
		return fmt.Errorf("%w: unsupported binary asset format %q (expected raw binary)", ErrSecurityViolation, format)
	}
}

var (
	elfMagic = []byte{0x7f, 'E', 'L', 'F'}

	machOMagics = [][]byte{
		{0xfe, 0xed, 0xfa, 0xce}, // MH_MAGIC (32-bit BE)
		{0xce, 0xfa, 0xed, 0xfe}, // MH_CIGAM (32-bit LE)
		{0xfe, 0xed, 0xfa, 0xcf}, // MH_MAGIC_64 (64-bit BE)
		{0xcf, 0xfa, 0xed, 0xfe}, // MH_CIGAM_64 (64-bit LE)
		{0xca, 0xfe, 0xba, 0xbe}, // FAT_MAGIC (Universal BE)
		{0xbe, 0xba, 0xfe, 0xca}, // FAT_CIGAM (Universal LE)
		{0xca, 0xfe, 0xba, 0xbf}, // FAT_MAGIC_64
		{0xbf, 0xba, 0xfe, 0xca}, // FAT_CIGAM_64
	}
)

// ValidateExecutableMagic validates that header begins with the expected native executable magic for targetOS.
func ValidateExecutableMagic(header []byte, targetOS string) error {
	if len(header) < 4 {
		return fmt.Errorf("%w: downloaded binary too small (%d bytes)", ErrSecurityViolation, len(header))
	}
	switch strings.ToLower(strings.TrimSpace(targetOS)) {
	case "linux":
		if bytes.HasPrefix(header, elfMagic) {
			return nil
		}
		return fmt.Errorf("%w: invalid Linux ELF magic header (got %x)", ErrSecurityViolation, header[:4])
	case "darwin":
		for _, m := range machOMagics {
			if bytes.HasPrefix(header, m) {
				return nil
			}
		}
		return fmt.Errorf("%w: invalid macOS Mach-O magic header (got %x)", ErrSecurityViolation, header[:4])
	case "windows":
		if header[0] == 'M' && header[1] == 'Z' {
			return nil
		}
		return fmt.Errorf("%w: invalid Windows PE magic header (got %x)", ErrSecurityViolation, header[:2])
	default:
		return fmt.Errorf("%w: unsupported target OS %q for executable magic verification", ErrSecurityViolation, targetOS)
	}
}

// ValidateExecutableHeader verifies both the native executable magic and, on Linux 64-bit targets,
// the ELF class (64-bit), endianness (little-endian), and e_machine (0x003E amd64 / 0x00B7 arm64).
func ValidateExecutableHeader(header []byte, targetOS, targetArch string) error {
	if err := ValidateExecutableMagic(header, targetOS); err != nil {
		return err
	}
	osName := strings.ToLower(strings.TrimSpace(targetOS))
	archName := strings.ToLower(strings.TrimSpace(targetArch))
	if osName != "linux" {
		return nil
	}

	var expectedMachine uint16
	switch archName {
	case "amd64":
		expectedMachine = ELFMachineAMD64
	case "arm64":
		expectedMachine = ELFMachineARM64
	default:
		return nil
	}

	if len(header) < executableHeaderProbeBytes {
		return fmt.Errorf("%w: Linux ELF header too small (%d bytes, need >= %d)", ErrSecurityViolation, len(header), executableHeaderProbeBytes)
	}
	if header[4] != elfClass64 {
		return fmt.Errorf("%w: unsupported Linux ELF class %d (expected 64-bit ELF class %d)", ErrSecurityViolation, header[4], elfClass64)
	}
	if header[5] != elfData2LSB {
		return fmt.Errorf("%w: unsupported Linux ELF endianness %d (expected little-endian %d)", ErrSecurityViolation, header[5], elfData2LSB)
	}
	gotMachine := binary.LittleEndian.Uint16(header[18:20])
	if gotMachine != expectedMachine {
		return fmt.Errorf("%w: Linux ELF e_machine 0x%04x does not match target arch %s (expected 0x%04x)", ErrSecurityViolation, gotMachine, archName, expectedMachine)
	}
	return nil
}
