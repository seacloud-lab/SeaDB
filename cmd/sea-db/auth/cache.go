package auth

import (
	"runtime/debug"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	cacheTTL           = time.Hour
	cleanCacheInterval = 5 * time.Minute
)

type BasicAuthEntry struct {
	Key      string
	ExpireAt time.Time
}

type APIKeyEntry struct {
	UserName      string
	Key           string
	KeyExpireTime int64
	ExpireAt      time.Time
}

type DerivedHashEntry struct {
	Hash     string
	ExpireAt time.Time
}

type UserSaltEntry struct {
	Salt []byte
}

type BaseOwnerEntry struct {
	UserName string
	ExpireAt time.Time
}

type UserRolesEntry struct {
	Roles    []string
	ExpireAt time.Time
}

type Cache struct {
	sync.RWMutex

	userPasswords map[string]BasicAuthEntry
	apiKeys       map[string]APIKeyEntry
	baseOwners    map[string]BaseOwnerEntry
	userRoles     map[string]UserRolesEntry
	derivedHashes map[[32]byte]DerivedHashEntry
	userSalts     map[string]UserSaltEntry
}

func newCache() *Cache {
	cache := &Cache{
		userPasswords: make(map[string]BasicAuthEntry),
		apiKeys:       make(map[string]APIKeyEntry),
		baseOwners:    make(map[string]BaseOwnerEntry),
		userRoles:     make(map[string]UserRolesEntry),
		derivedHashes: make(map[[32]byte]DerivedHashEntry),
		userSalts:     make(map[string]UserSaltEntry),
	}

	go cache.cleanup()

	return cache
}

func (c *Cache) SetBasicAuth(username, hash string) {
	c.Lock()
	defer c.Unlock()

	c.userPasswords[username] = BasicAuthEntry{Key: hash, ExpireAt: time.Now().Add(cacheTTL)}
}

func (c *Cache) GetBasicAuth(username string) (string, bool) {
	c.Lock()
	defer c.Unlock()

	entry, ok := c.userPasswords[username]
	if !ok || time.Now().After(entry.ExpireAt) {
		if ok {
			delete(c.userPasswords, username)
		}
		return "", false
	}
	return entry.Key, true
}

func (c *Cache) DeleteBasicAuth(username string) {
	c.Lock()
	defer c.Unlock()

	delete(c.userPasswords, username)
}

func (c *Cache) SetAPIKey(keyID string, entry APIKeyEntry) {
	entry.ExpireAt = time.Now().Add(cacheTTL)
	c.Lock()
	defer c.Unlock()

	c.apiKeys[keyID] = entry
}

func (c *Cache) GetAPIKey(keyID string) (APIKeyEntry, bool) {
	c.Lock()
	defer c.Unlock()

	entry, ok := c.apiKeys[keyID]
	if !ok || time.Now().After(entry.ExpireAt) {
		if ok {
			delete(c.apiKeys, keyID)
		}
		return APIKeyEntry{}, false
	}
	return entry, true
}

func (c *Cache) DeleteAPIKey(keyID string) {
	c.Lock()
	defer c.Unlock()

	delete(c.apiKeys, keyID)
}

func (c *Cache) SetDerivedHash(key [32]byte, hash string) {
	c.Lock()
	defer c.Unlock()

	c.derivedHashes[key] = DerivedHashEntry{Hash: hash, ExpireAt: time.Now().Add(cacheTTL)}
}

func (c *Cache) GetDerivedHash(key [32]byte) (string, bool) {
	c.Lock()
	defer c.Unlock()

	entry, ok := c.derivedHashes[key]
	if !ok || time.Now().After(entry.ExpireAt) {
		if ok {
			delete(c.derivedHashes, key)
		}
		return "", false
	}
	return entry.Hash, true
}

func (c *Cache) SetUserSalt(username string, salt []byte) []byte {
	c.Lock()
	defer c.Unlock()

	// Check if salt has beed setted.
	if entry, ok := c.userSalts[username]; ok {
		return append([]byte(nil), entry.Salt...)
	}
	storedSalt := append([]byte(nil), salt...)
	c.userSalts[username] = UserSaltEntry{Salt: storedSalt}
	return append([]byte(nil), storedSalt...)
}

func (c *Cache) GetUserSalt(username string) ([]byte, bool) {
	c.RLock()
	defer c.RUnlock()

	entry, ok := c.userSalts[username]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), entry.Salt...), true
}

func (c *Cache) SetBaseOwner(baseID string, entry BaseOwnerEntry) {
	entry.ExpireAt = time.Now().Add(cacheTTL)
	c.Lock()
	defer c.Unlock()

	c.baseOwners[baseID] = entry
}

func (c *Cache) GetBaseOwner(baseID string) (BaseOwnerEntry, bool) {
	c.RLock()
	defer c.RUnlock()

	entry, ok := c.baseOwners[baseID]
	if !ok || time.Now().After(entry.ExpireAt) {
		if ok {
			delete(c.baseOwners, baseID)
		}
		return BaseOwnerEntry{}, false
	}
	return entry, true
}

func (c *Cache) DeleteBaseOwner(baseID string) {
	c.Lock()
	defer c.Unlock()

	delete(c.baseOwners, baseID)
}

func (c *Cache) SetUserRoles(username string, roles []string) {
	c.Lock()
	defer c.Unlock()

	c.userRoles[username] = UserRolesEntry{Roles: roles, ExpireAt: time.Now().Add(cacheTTL)}
}

func (c *Cache) GetUserRoles(username string) ([]string, bool) {
	c.Lock()
	defer c.Unlock()

	entry, ok := c.userRoles[username]
	if !ok || time.Now().After(entry.ExpireAt) {
		if ok {
			delete(c.userRoles, username)
		}
		return nil, false
	}
	return entry.Roles, true
}

func (c *Cache) DeleteUserRoles(username string) {
	c.Lock()
	defer c.Unlock()

	delete(c.userRoles, username)
}

func (c *Cache) cleanup() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("cache cleanup goroutine crashed: %v\n%s", err, debug.Stack())
		}
	}()

	ticker := time.NewTicker(cleanCacheInterval)
	go func() {
		defer ticker.Stop()
		for range ticker.C {
			c.cleanupExpired()
		}
	}()
}

func (c *Cache) cleanupExpired() {
	now := time.Now()
	c.Lock()
	defer c.Unlock()

	for k, v := range c.userPasswords {
		if now.After(v.ExpireAt) {
			delete(c.userPasswords, k)
		}
	}
	for k, v := range c.apiKeys {
		if now.After(v.ExpireAt) {
			delete(c.apiKeys, k)
		}
	}
	for k, v := range c.baseOwners {
		if now.After(v.ExpireAt) {
			delete(c.baseOwners, k)
		}
	}
	for k, v := range c.userRoles {
		if now.After(v.ExpireAt) {
			delete(c.userRoles, k)
		}
	}
	for k, v := range c.derivedHashes {
		if now.After(v.ExpireAt) {
			delete(c.derivedHashes, k)
		}
	}
}
