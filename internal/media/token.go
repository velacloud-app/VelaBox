package media

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"strconv"
	"strings"
	"time"
)

// StreamTokenSigner issues and verifies stateless HMAC-SHA256 signed tokens
// for media streaming URLs and item-scoped resources (artwork, subtitles, M3U).
type StreamTokenSigner struct {
	key []byte
	now func() time.Time
}

// NewStreamTokenSigner creates a signer keyed by secret. When secret is empty,
// a cryptographically random 32-byte ephemeral key is generated automatically.
func NewStreamTokenSigner(secret string) *StreamTokenSigner {
	var key []byte
	if secret != "" {
		sum := sha256.Sum256([]byte("velabox-media-token:" + secret))
		key = sum[:]
	} else {
		key = make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			// Fallback to time-salted hash if OS entropy fails (never expected).
			sum := sha256.Sum256([]byte(strconv.FormatInt(time.Now().UnixNano(), 10)))
			key = sum[:]
		}
	}
	return &StreamTokenSigner{
		key: key,
		now: time.Now,
	}
}

func (s *StreamTokenSigner) currentTime() time.Time {
	if s != nil && s.now != nil {
		return s.now()
	}
	return time.Now()
}

func (s *StreamTokenSigner) signParts(domain, partA, partB string, ttl time.Duration) string {
	if s == nil || len(s.key) == 0 {
		return ""
	}
	if strings.ContainsRune(partA, '|') || strings.ContainsRune(partB, '|') {
		return ""
	}
	expUnix := s.currentTime().Add(ttl).Unix()
	expStr := strconv.FormatInt(expUnix, 10)
	sigHex := s.computeSigHex(domain, partA, partB, expStr)
	raw := partA + "|" + partB + "|" + expStr + "|" + sigHex
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func (s *StreamTokenSigner) verifyParts(domain, token string) (partA, partB string, ok bool) {
	if s == nil || len(s.key) == 0 || token == "" {
		return "", "", false
	}
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return "", "", false
	}
	parts := strings.Split(string(decoded), "|")
	if len(parts) != 4 {
		return "", "", false
	}
	partA, partB, expStr, sigHex := parts[0], parts[1], parts[2], parts[3]
	if len(sigHex) != 64 {
		return "", "", false
	}

	expUnix, err := strconv.ParseInt(expStr, 10, 64)
	if err != nil {
		return "", "", false
	}

	expectedSig := s.computeSigHex(domain, partA, partB, expStr)
	if subtle.ConstantTimeCompare([]byte(sigHex), []byte(expectedSig)) != 1 {
		return "", "", false
	}

	if s.currentTime().Unix() >= expUnix {
		return "", "", false
	}
	return partA, partB, true
}

func (s *StreamTokenSigner) computeSigHex(domain, partA, partB, expStr string) string {
	mac := hmac.New(sha256.New, s.key)
	mac.Write([]byte(domain))
	mac.Write([]byte{'|'})
	mac.Write([]byte(partA))
	mac.Write([]byte{'|'})
	mac.Write([]byte(partB))
	mac.Write([]byte{'|'})
	mac.Write([]byte(expStr))
	return hex.EncodeToString(mac.Sum(nil))
}

// Sign issues a stateless HMAC-SHA256 stream token bound to fileID and profileID.
// Wire payload before base64url encoding: "fileID|profileID|expUnix|sigHex".
func (s *StreamTokenSigner) Sign(fileID, profileID string, ttl time.Duration) string {
	if fileID == "" {
		return ""
	}
	return s.signParts("stream", fileID, profileID, ttl)
}

// Verify validates token against expectedFileID and expiry, returning the embedded profileID.
func (s *StreamTokenSigner) Verify(token, expectedFileID string) (profileID string, ok bool) {
	if expectedFileID == "" {
		return "", false
	}
	fileID, profID, valid := s.verifyParts("stream", token)
	if !valid {
		return "", false
	}
	if subtle.ConstantTimeCompare([]byte(fileID), []byte(expectedFileID)) != 1 {
		return "", false
	}
	return profID, true
}

// SignScope issues a scoped stateless token (e.g. for artwork, subtitle, or M3U endpoints).
// Uses a distinct HMAC domain so scoped tokens cannot be replayed as file stream tokens.
func (s *StreamTokenSigner) SignScope(scope, id string, ttl time.Duration) string {
	if scope == "" || id == "" {
		return ""
	}
	return s.signParts("scope", scope, id, ttl)
}

// VerifyScope validates a scoped token against the expected scope, id, and expiry.
func (s *StreamTokenSigner) VerifyScope(token, scope, id string) bool {
	if scope == "" || id == "" {
		return false
	}
	gotScope, gotID, valid := s.verifyParts("scope", token)
	if !valid {
		return false
	}
	if subtle.ConstantTimeCompare([]byte(gotScope), []byte(scope)) != 1 {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(gotID), []byte(id)) == 1
}
