package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/utils"
	"golang.org/x/sync/singleflight"
)

var (
	authCache        *Cache
	authStore        *Store
	derivedHashGroup singleflight.Group
	tokenVerifier    *TokenVerifier

	errAPIKeyExpired  = errors.New("api key is expired")
	errAPIKeyNotFound = errors.New("api key not found")
	errInvalidAPIKey  = errors.New("invalid api key")
)

const (
	userCacheSaltLen = 16

	AuthTypeBasic  AuthType = "basic"
	AuthTypeAPIKey AuthType = "apiKey"
	AuthTypeJWT    AuthType = "jwt"
)

type AuthType string

type Auth interface {
	Type() AuthType
	Verify(context.Context, string) (*utils.UserInfo, bool, error)
}

type BasicAuth struct {
	UserName string
	Password string
}

func (basic *BasicAuth) Type() AuthType {
	return AuthTypeBasic
}

func (basic *BasicAuth) Verify(ctx context.Context, baseID string) (*utils.UserInfo, bool, error) {
	if basic.UserName == "" {
		return nil, false, errors.New("missing username")
	}
	hash, ok := authCache.GetBasicAuth(basic.UserName)
	if !ok {
		var err error
		hash, err = authStore.GetBasicAuth(ctx, basic.UserName)
		if err != nil {
			return nil, false, err
		}
		authCache.SetBasicAuth(basic.UserName, hash)
	}

	ok, err := verifyPassword(basic.UserName, basic.Password, hash)
	if err != nil {
		return nil, false, err
	}

	userInfo := &utils.UserInfo{
		UserName: basic.UserName,
		BaseID:   baseID,
	}
	return userInfo, ok, nil
}

type APIKeyAuth struct {
	KeyID string
	Key   string
}

func (apiKey *APIKeyAuth) Type() AuthType {
	return AuthTypeAPIKey
}

func (apiKey *APIKeyAuth) Verify(ctx context.Context, baseID string) (*utils.UserInfo, bool, error) {
	entry, ok := authCache.GetAPIKey(apiKey.KeyID)
	if !ok {
		key, err := authStore.GetAPIKey(ctx, apiKey.KeyID)
		if err != nil {
			return nil, false, err
		}
		entry = APIKeyEntry{
			UserName:      key.UserName,
			Key:           key.HashedKey,
			KeyExpireTime: key.ExpireTime,
		}
		authCache.SetAPIKey(apiKey.KeyID, entry)
	}
	if entry.KeyExpireTime >= 0 && time.Now().Unix() > entry.KeyExpireTime {
		return nil, false, errAPIKeyExpired
	}
	ok, err := verifyPassword(entry.UserName, apiKey.Key, entry.Key)
	if err != nil {
		return nil, false, err
	}

	userInfo := &utils.UserInfo{
		UserName: entry.UserName,
		BaseID:   baseID,
	}
	return userInfo, ok, nil
}

type JWTAuth struct {
	Token string
}

func (jwt *JWTAuth) Type() AuthType {
	return AuthTypeJWT
}

func (jwt *JWTAuth) Verify(ctx context.Context, baseID string) (*utils.UserInfo, bool, error) {
	userInfo, err := tokenVerifier.Verify(jwt.Token, baseID)
	if err != nil {
		return nil, false, err
	}

	return userInfo, true, nil
}

func Init() error {
	authCache = newCache()
	var err error
	authStore, err = newStore()
	if err != nil {
		return err
	}

	tokenVerifier = NewTokenVerifier(option.Auth.PrivateKey)

	return nil
}

func Verify(ctx context.Context, token, baseID string, supportJWT bool) (*utils.UserInfo, error) {
	if option.Testing.DisableAuthorization {
		return &utils.UserInfo{
			UserName: "test@auth.local",
			BaseID:   baseID,
		}, nil
	}
	auth, err := parseAuthorizationHeader(token)
	if err != nil {
		return nil, err
	}

	if auth.Type() == AuthTypeJWT && !supportJWT {
		return nil, errors.New("invalid auth type")
	}

	userInfo, ok, err := auth.Verify(ctx, baseID)
	if err != nil {
		return nil, err
	}

	if !ok {
		switch auth.(type) {
		case *BasicAuth:
			return nil, errors.New("invalid password")
		case *APIKeyAuth:
			return nil, errInvalidAPIKey
		case *JWTAuth:
			return nil, errors.New("invalid jwt token")
		}
	}

	username := userInfo.UserName
	roles, err := getRoles(ctx, username)
	if err != nil {
		return nil, err
	}

	isDBAdmin, err := checkRoles(roles)
	if err != nil {
		return nil, err
	}

	userInfo.IsDBAdmin = isDBAdmin
	userInfo.Roles = roles
	if isDBAdmin {
		return userInfo, nil
	}
	if baseID != "" {
		err := checkBaseAccess(ctx, baseID, userInfo)
		if err != nil {
			return nil, err
		}
	}

	return userInfo, nil
}

// IsInvalidAPIKey reports whether the presented API key can no longer be used,
// so the caller has to obtain a new one instead of retrying.
func IsInvalidAPIKey(err error) bool {
	return errors.Is(err, errAPIKeyExpired) ||
		errors.Is(err, errAPIKeyNotFound) ||
		errors.Is(err, errInvalidAPIKey)
}

func parseAuthorizationHeader(header string) (Auth, error) {
	if header == "" {
		return nil, errors.New("missing authorization header")
	}
	if strings.HasPrefix(header, "Basic ") {
		payload := strings.TrimSpace(strings.TrimPrefix(header, "Basic "))
		decoded, err := base64.StdEncoding.DecodeString(payload)
		if err != nil {
			return nil, errors.New("invalid basic auth")
		}
		parts := strings.SplitN(string(decoded), ":", 2)
		if len(parts) != 2 {
			return nil, errors.New("invalid basic auth")
		}
		return &BasicAuth{UserName: parts[0], Password: parts[1]}, nil
	}
	if strings.HasPrefix(header, "ApiKey ") {
		payload := strings.TrimSpace(strings.TrimPrefix(header, "ApiKey "))
		decoded, err := base64.RawURLEncoding.DecodeString(payload)
		if err != nil {
			return nil, errInvalidAPIKey
		}
		parts := strings.SplitN(string(decoded), ":", 2)
		if len(parts) != 2 {
			return nil, errInvalidAPIKey
		}
		if parts[0] == "" || parts[1] == "" {
			return nil, errInvalidAPIKey
		}
		return &APIKeyAuth{KeyID: parts[0], Key: parts[1]}, nil
	}
	if strings.HasPrefix(header, "Bearer ") {
		token := strings.TrimSpace(strings.TrimPrefix(header, "Bearer "))
		return &JWTAuth{Token: token}, nil
	}
	return nil, errors.New("unsupported authorization scheme")
}

func getRoles(ctx context.Context, username string) ([]string, error) {
	roles, ok := authCache.GetUserRoles(username)
	if ok {
		return roles, nil
	}
	roles, err := authStore.GetUserRoles(ctx, username)
	if err != nil {
		return nil, err
	}
	authCache.SetUserRoles(username, roles)
	return roles, nil
}

func checkRoles(roles []string) (bool, error) {
	isDBAdmin := false
	for _, role := range roles {
		switch role {
		case adminRole:
			isDBAdmin = true
		case defaultRole:
		default:
			return false, fmt.Errorf("invalid role: %s", role)
		}
	}
	return isDBAdmin, nil
}

// CheckBaseAccess checks access to a resolved base for an already verified user.
func CheckBaseAccess(ctx context.Context, baseID string, userInfo *utils.UserInfo) error {
	if userInfo.IsDBAdmin || option.Testing.DisableAuthorization {
		return nil
	}
	return checkBaseAccess(ctx, baseID, userInfo)
}

func checkBaseAccess(ctx context.Context, baseID string, userInfo *utils.UserInfo) error {
	owner, err := getBaseOwner(ctx, baseID)
	if err != nil {
		return err
	}
	if owner != userInfo.UserName {
		return errors.New("base access denied")
	}

	return nil
}

func getBaseOwner(ctx context.Context, baseID string) (string, error) {
	entry, ok := authCache.GetBaseOwner(baseID)
	if ok {
		return entry.UserName, nil
	}
	owner, err := authStore.GetBaseOwner(ctx, baseID)
	if err != nil {
		return "", err
	}
	authCache.SetBaseOwner(baseID, BaseOwnerEntry{UserName: owner})
	return owner, nil
}

func verifyPassword(username, password, encoded string) (bool, error) {
	codec, salt, hash, err := parseEncoded(encoded)
	if err != nil {
		return false, err
	}
	cacheSalt, err := getOrCreateUserSalt(username)
	if err != nil {
		return false, err
	}
	// The cache key is stable for a user within the current process lifetime,
	// so repeated verification of the same credential can reuse the derived hash.
	cacheKey := derivePasswordCacheKey(username, password, cacheSalt)
	passwordHash, ok := authCache.GetDerivedHash(cacheKey)
	if !ok {
		// Only one request computes Argon2 for the same cache key at a time.
		sharedHash, err, _ := derivedHashGroup.Do(string(cacheKey[:]), func() (any, error) {
			if cachedHash, ok := authCache.GetDerivedHash(cacheKey); ok {
				return cachedHash, nil
			}
			computedHash := codec.Encode([]byte(password), salt)
			authCache.SetDerivedHash(cacheKey, computedHash)
			return computedHash, nil
		})
		if err != nil {
			return false, err
		}
		passwordHash = sharedHash.(string)
	}

	return subtle.ConstantTimeCompare([]byte(passwordHash), []byte(hash)) == 1, nil
}

func getOrCreateUserSalt(username string) ([]byte, error) {
	salt, ok := authCache.GetUserSalt(username)
	if ok {
		return salt, nil
	}

	salt, err := randomBytes(userCacheSaltLen)
	if err != nil {
		return nil, err
	}
	return authCache.SetUserSalt(username, salt), nil
}

func derivePasswordCacheKey(username, password string, salt []byte) [32]byte {
	mac := hmac.New(sha256.New, salt)
	mac.Write([]byte(username + ":" + password))

	var key [32]byte
	copy(key[:], mac.Sum(nil))
	return key
}

// ARGON2ID$time,memory,threads,keyLen,saltLen$<salt>$<hash key>
func parseEncoded(encoded string) (CryptoCodec, []byte, string, error) {
	parts := strings.Split(encoded, "$")
	if len(parts) != 4 {
		return nil, nil, "", errors.New("invalid hash format")
	}

	algo := parts[0]
	switch algo {
	case "ARGON2ID":
		var codec Argon2Codec
		_, err := fmt.Sscanf(parts[1], "%d,%d,%d,%d,%d", &codec.Time, &codec.Memory, &codec.Threads, &codec.KeyLen, &codec.SaltLen)
		if err != nil {
			return nil, nil, "", err
		}
		salt, err := base64.RawStdEncoding.DecodeString(parts[2])
		if err != nil {
			return nil, nil, "", err
		}
		if parts[3] == "" {
			return nil, nil, "", errors.New("missing hash key")
		}
		return &codec, salt, parts[3], nil
	default:
		return nil, nil, "", fmt.Errorf("unsupported encryption algorithm %s", algo)
	}
}
