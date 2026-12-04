// Copyright 2026 TenSafe, Inc.

package service

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base32"
	"encoding/binary"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

var totpEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)

func newTOTPSecret() (string, error) {
	secret := make([]byte, 20)
	if _, err := rand.Read(secret); err != nil {
		return "", err
	}
	return totpEncoding.EncodeToString(secret), nil
}

func totpCode(secret string, at time.Time) (string, error) {
	key, err := decodeTOTPSecret(secret)
	if err != nil {
		return "", err
	}
	counter := uint64(at.Unix() / int64(totpPeriod/time.Second))
	var buffer [8]byte
	binary.BigEndian.PutUint64(buffer[:], counter)

	mac := hmac.New(sha1.New, key)
	if _, err := mac.Write(buffer[:]); err != nil {
		return "", err
	}
	sum := mac.Sum(nil)
	offset := sum[len(sum)-1] & 0x0f
	code := (int(sum[offset])&0x7f)<<24 |
		(int(sum[offset+1])&0xff)<<16 |
		(int(sum[offset+2])&0xff)<<8 |
		(int(sum[offset+3]) & 0xff)
	return fmt.Sprintf("%06d", code%1000000), nil
}

func verifyTOTPCode(secret, code string, now time.Time) bool {
	normalized := strings.TrimSpace(code)
	if len(normalized) != 6 {
		return false
	}
	if _, err := strconv.Atoi(normalized); err != nil {
		return false
	}
	for skew := -totpAllowedSkew; skew <= totpAllowedSkew; skew++ {
		candidate, err := totpCode(secret, now.Add(time.Duration(skew)*totpPeriod))
		if err != nil {
			return false
		}
		if hmac.Equal([]byte(candidate), []byte(normalized)) {
			return true
		}
	}
	return false
}

func decodeTOTPSecret(secret string) ([]byte, error) {
	normalized := strings.ToUpper(strings.TrimSpace(secret))
	normalized = strings.ReplaceAll(normalized, " ", "")
	return totpEncoding.DecodeString(normalized)
}

func otpAuthURL(issuer, accountName, secret string) string {
	label := url.PathEscape(issuer + ":" + accountName)
	values := url.Values{}
	values.Set("secret", secret)
	values.Set("issuer", issuer)
	values.Set("algorithm", "SHA1")
	values.Set("digits", "6")
	values.Set("period", strconv.Itoa(int(totpPeriod/time.Second)))
	return "otpauth://totp/" + label + "?" + values.Encode()
}
