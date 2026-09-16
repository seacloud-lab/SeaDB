package auth

import (
	"context"
	"encoding/base64"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/utils"

	log "github.com/sirupsen/logrus"
)

const (
	randomKeyLen      = 32
	defaultUserPrefix = "user_"

	adminRole   = "admin"
	defaultRole = "default_role"
)

func AddAdminUser(ctx context.Context, username, password string) (string, []string, error) {
	if err := authStore.EnsureRoles(ctx); err != nil {
		return "", nil, err
	}

	passwordHash, err := hashPassword(password, defaultArgon2Codec)
	if err != nil {
		return "", nil, err
	}
	roles := []string{adminRole}
	if err := authStore.AddUser(ctx, username, passwordHash, roles); err != nil {
		return username, roles, err
	}

	if err := metabase.CreateDefaultTemplateBase(ctx, username); err != nil {
		log.Errorf("failed to create default template base for user %s: %v", username, err)
	}

	return username, roles, nil
}

func AddUser(ctx context.Context, username, password string, roles []string) (string, []string, error) {
	if username == "" {
		uid, err := uuid.NewUUID()
		if err != nil {
			return "", nil, fmt.Errorf("failed to generate user id: %w", err)
		}
		username = defaultUserPrefix + utils.UUIDTo32Chars(uid.String())
	}
	if len(roles) == 0 {
		roles = []string{defaultRole}
	}
	passwordHash, err := hashPassword(password, defaultArgon2Codec)
	if err != nil {
		return username, roles, err
	}

	if err := authStore.AddUser(ctx, username, passwordHash, roles); err != nil {
		return username, roles, err
	}

	if err := metabase.CreateDefaultTemplateBase(ctx, username); err != nil {
		log.Errorf("failed to create default template base for user %s: %v", username, err)
	}

	return username, roles, nil
}

func UpdateUser(ctx context.Context, username, password string, roles []string) error {
	if password != "" {
		passwordHash, err := hashPassword(password, defaultArgon2Codec)
		if err != nil {
			return err
		}
		if err := authStore.UpdateUser(ctx, username, passwordHash, roles); err != nil {
			return err
		}
	} else if len(roles) > 0 {
		if err := authStore.UpdateUser(ctx, username, "", roles); err != nil {
			return err
		}
	}
	if password != "" {
		authCache.DeleteBasicAuth(username)
	}
	if len(roles) > 0 {
		authCache.DeleteUserRoles(username)
	}

	return nil
}

func DeleteUser(ctx context.Context, username string) error {
	if err := authStore.DeleteUser(ctx, username); err != nil {
		return err
	}
	authCache.DeleteBasicAuth(username)
	authCache.DeleteUserRoles(username)

	return nil
}

func ListUsers(ctx context.Context, offset, limit int) ([]*BasicUserInfo, error) {
	if limit <= 0 {
		limit = 100
	}
	users, err := authStore.ListUsers(ctx, offset, limit)
	if err != nil {
		return nil, err
	}

	return users, nil
}

func ListUserBases(ctx context.Context, username string) ([]string, error) {
	bases, err := authStore.ListUserBases(ctx, username)
	if err != nil {
		return nil, err
	}
	return bases, nil
}

func AddAPIKey(ctx context.Context, username, keyName string, expireTime int64) (*AddAPIKeyResponse, error) {
	keyID := "api_" + uuid.New().String()
	plainKeyBytes, err := randomBytes(randomKeyLen)
	if err != nil {
		return nil, err
	}
	plainKey := base64.RawURLEncoding.EncodeToString(plainKeyBytes)
	payload := []byte(keyID + ":" + plainKey)
	encoded := base64.RawURLEncoding.EncodeToString(payload)
	keyHash, err := hashPassword(plainKey, defaultArgon2Codec)
	if err != nil {
		return nil, err
	}

	if expireTime <= 0 {
		expireTime = -1
	}

	createTime := time.Now().Unix()
	key := &APIKeyInfo{
		UserName:   username,
		KeyID:      keyID,
		HashedKey:  keyHash,
		KeyName:    keyName,
		Encoded:    encoded,
		CreateTime: createTime,
		ExpireTime: expireTime,
	}
	if err := authStore.AddAPIKey(ctx, key); err != nil {
		return nil, err
	}

	return &AddAPIKeyResponse{
		KeyID:      keyID,
		Key:        plainKey,
		KeyName:    keyName,
		Encoded:    encoded,
		CreateTime: createTime,
		ExpireTime: expireTime,
	}, nil
}

func DeleteAPIKeys(ctx context.Context, isDBAdmin bool, username string, keyIDs []string) ([]string, error) {
	var deletedIDs []string
	var err error

	if isDBAdmin {
		deletedIDs, err = authStore.DeleteAPIKeysByAdmin(ctx, keyIDs)
	} else {
		deletedIDs, err = authStore.DeleteAPIKeys(ctx, username, keyIDs)
	}
	if err != nil {
		return nil, err
	}

	for _, id := range deletedIDs {
		authCache.DeleteAPIKey(id)
	}
	return deletedIDs, nil
}

func ListAPIKeys(ctx context.Context, username string) ([]*ListAPIKeyItem, error) {
	keys, err := authStore.ListAPIKeys(ctx, username)
	if err != nil {
		return nil, err
	}

	return keys, nil
}

func BindBase(ctx context.Context, baseID, username string) error {
	if err := authStore.BindBase(ctx, baseID, username); err != nil {
		return err
	}

	authCache.SetBaseOwner(baseID, BaseOwnerEntry{UserName: username})
	return nil
}

func UnbindBase(ctx context.Context, baseID string) error {
	if err := authStore.UnbindBase(ctx, baseID); err != nil {
		return err
	}

	authCache.DeleteBaseOwner(baseID)
	return nil
}

func UpdateBaseOwner(ctx context.Context, baseID, username string) error {
	if err := authStore.UpdateBaseOwner(ctx, baseID, username); err != nil {
		return err
	}

	authCache.DeleteBaseOwner(baseID)
	return nil
}

func UpdateBaseID(ctx context.Context, baseID, newBaseID string) error {
	if err := authStore.UpdateBaseID(ctx, baseID, newBaseID); err != nil {
		return err
	}

	authCache.DeleteBaseOwner(baseID)
	authCache.DeleteBaseOwner(newBaseID)
	return nil
}
