package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/sqltypes"
)

const (
	dbTimeout = 60 * time.Second
)

var (
	ErrUserNotExists     = errors.New("user not exists")
	ErrUserAlreadyExists = errors.New("user already exists")
	ErrRoleNotExists     = errors.New("role not exists")
)

type Store struct{}

type BasicUserInfo struct {
	UserName string   `json:"username"`
	Roles    []string `json:"roles"`
}

type APIKeyInfo struct {
	UserName    string
	KeyID       string
	HashedKey   string
	KeyName     string
	Encoded     string
	CreateTime  int64
	ExpireTime  int64
	Descriptors string
}

type AddAPIKeyResponse struct {
	KeyID       string `json:"key_id"`
	Key         string `json:"key"`
	KeyName     string `json:"key_name"`
	Encoded     string `json:"encoded"`
	CreateTime  int64  `json:"creation"`
	ExpireTime  int64  `json:"expiration"`
	Descriptors string `json:"-"`
}

type ListAPIKeyItem struct {
	KeyID       string `json:"key_id"`
	KeyName     string `json:"key_name"`
	CreateTime  int64  `json:"creation"`
	ExpireTime  int64  `json:"expiration"`
	Descriptors string `json:"-"`
}

func newStore() (*Store, error) {
	if option.Testing.DisableAuthorization {
		return nil, nil
	}

	return &Store{}, nil
}

func (s *Store) EnsureRoles(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	roles := []string{adminRole, defaultRole}
	for _, role := range roles {
		rows, err := metabase.Query(ctx, `SELECT role FROM roles WHERE role = ?`, role)
		if err != nil {
			return err
		}
		if len(rows) > 0 {
			continue
		}

		if err := metabase.Insert(ctx, `INSERT INTO roles (role, definition) VALUES (?, '')`, role); err != nil {
			return err
		}
	}

	return nil
}

func (s *Store) AddUser(ctx context.Context, username, passwordHash string, roles []string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	rows, err := metabase.Query(ctx, `SELECT username FROM seadb_users WHERE username = ?`, username)
	if err != nil {
		return err
	}
	if len(rows) > 0 {
		return ErrUserAlreadyExists
	}

	for _, role := range roles {
		if err := s.ensureRoleExists(ctx, role); err != nil {
			return err
		}
	}

	if err := metabase.Insert(ctx, `INSERT INTO seadb_users (username, password) VALUES (?, ?)`, username, passwordHash); err != nil {
		return err
	}

	for _, role := range roles {
		if err := metabase.Insert(ctx, `INSERT INTO user_roles (username, role) VALUES (?, ?)`, username, role); err != nil {
			return err
		}
	}

	return nil
}

func (s *Store) UpdateUser(ctx context.Context, username, passwordHash string, roles []string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	for _, role := range roles {
		if err := s.ensureRoleExists(ctx, role); err != nil {
			return err
		}
	}
	if passwordHash != "" {
		if err := metabase.Update(ctx, `UPDATE seadb_users SET password = ? WHERE username = ?`, passwordHash, username); err != nil {
			return err
		}
	}
	if len(roles) > 0 {
		if err := metabase.Delete(ctx, `DELETE FROM user_roles WHERE username = ?`, username); err != nil {
			return err
		}
		for _, role := range roles {
			if err := metabase.Insert(ctx, `INSERT INTO user_roles (username, role) VALUES (?, ?)`, username, role); err != nil {
				return err
			}
		}
	}

	return nil
}

func (s *Store) DeleteUser(ctx context.Context, username string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	if err := metabase.Delete(ctx, `DELETE FROM seadb_users WHERE username = ?`, username); err != nil {
		return err
	}

	if err := metabase.Delete(ctx, `DELETE FROM user_roles WHERE username = ?`, username); err != nil {
		return err
	}

	if err := metabase.Delete(ctx, `DELETE FROM user_bases WHERE username = ?`, username); err != nil {
		return err
	}

	if err := metabase.Delete(ctx, `DELETE FROM api_keys WHERE username = ?`, username); err != nil {
		return err
	}

	if err := metabase.Delete(ctx, `DELETE FROM templates WHERE user = ?`, username); err != nil {
		return err
	}

	return nil
}

func (s *Store) ListUsers(ctx context.Context, offset, limit int) ([]*BasicUserInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	query := fmt.Sprintf(`SELECT username FROM seadb_users ORDER BY _pk LIMIT %d OFFSET %d`, limit, offset)
	rows, err := metabase.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	userInfos := make([]*BasicUserInfo, 0, len(rows))
	usernames := make([]any, 0, len(rows))
	for _, row := range rows {
		username, err := getColumnString(row, "username")
		if err != nil {
			return nil, err
		}
		userInfos = append(userInfos, &BasicUserInfo{UserName: username})
		usernames = append(usernames, username)
	}
	if len(userInfos) == 0 {
		return userInfos, nil
	}

	// placeholders must only contain ?
	placeholders := make([]string, len(usernames))
	for i := range usernames {
		placeholders[i] = "?"
	}

	query = fmt.Sprintf(`SELECT username, role FROM user_roles WHERE username IN (%s)`, strings.Join(placeholders, ","))

	roleRows, err := metabase.Query(ctx, query, usernames...)
	if err != nil {
		return nil, err
	}

	roleMap := make(map[string][]string, len(userInfos))
	for _, row := range roleRows {
		username, err := getColumnString(row, "username")
		if err != nil {
			return nil, err
		}
		role, err := getColumnString(row, "role")
		if err != nil {
			return nil, err
		}
		roleMap[username] = append(roleMap[username], role)
	}

	for _, userInfo := range userInfos {
		if roles, ok := roleMap[userInfo.UserName]; ok {
			userInfo.Roles = roles
		}
	}

	return userInfos, nil
}

func (s *Store) GetBasicAuth(ctx context.Context, username string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	rows, err := metabase.Query(ctx, `SELECT password FROM seadb_users WHERE username = ?`, username)
	if err != nil {
		return "", err
	}
	if len(rows) == 0 {
		return "", errors.New("user not found")
	}

	return getColumnString(rows[0], "password")
}

func (s *Store) GetUserRoles(ctx context.Context, username string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	rows, err := metabase.Query(ctx, `SELECT role FROM user_roles WHERE username = ?`, username)
	if err != nil {
		return nil, err
	}

	roles := make([]string, 0, len(rows))
	for _, row := range rows {
		role, err := getColumnString(row, "role")
		if err != nil {
			return nil, err
		}
		roles = append(roles, role)
	}

	return roles, nil
}

func (s *Store) GetBaseOwner(ctx context.Context, baseID string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	rows, err := metabase.Query(ctx, `SELECT username FROM user_bases WHERE base_id = ?`, baseID)
	if err != nil {
		return "", err
	}
	if len(rows) == 0 {
		return "", errors.New("base owner not found")
	}

	return getColumnString(rows[0], "username")
}

func (s *Store) BindBase(ctx context.Context, baseID, username string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	return metabase.Insert(ctx, `INSERT INTO user_bases (base_id, username) VALUES (?, ?)`, baseID, username)
}

func (s *Store) UnbindBase(ctx context.Context, baseID string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	return metabase.Delete(ctx, `DELETE FROM user_bases WHERE base_id = ?`, baseID)
}

func (s *Store) UpdateBaseOwner(ctx context.Context, baseID, username string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	rows, err := metabase.Query(ctx, `SELECT username FROM seadb_users WHERE username = ?`, username)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return ErrUserNotExists
	}

	return metabase.Insert(ctx, `REPLACE INTO user_bases (base_id, username) VALUES (?, ?)`, baseID, username)
}

func (s *Store) UpdateBaseID(ctx context.Context, baseID, newBaseID string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	return metabase.Update(ctx, `UPDATE user_bases SET base_id = ? WHERE base_id = ?`, newBaseID, baseID)
}

func (s *Store) ListUserBases(ctx context.Context, username string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	rows, err := metabase.Query(ctx, `SELECT base_id FROM user_bases WHERE username = ?`, username)
	if err != nil {
		return nil, err
	}

	bases := make([]string, 0, len(rows))
	for _, row := range rows {
		baseID, err := getColumnString(row, "base_id")
		if err != nil {
			return nil, err
		}
		bases = append(bases, baseID)
	}

	return bases, nil
}

func (s *Store) AddAPIKey(ctx context.Context, key *APIKeyInfo) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	return metabase.Insert(ctx, `INSERT INTO api_keys (api_key, key_id, key_name, username, create_time, expire_time, role_descriptors) VALUES (?, ?, ?, ?, ?, ?, '')`,
		key.HashedKey, key.KeyID, key.KeyName, key.UserName, key.CreateTime, key.ExpireTime,
	)
}

func (s *Store) GetAPIKey(ctx context.Context, keyID string) (*APIKeyInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	rows, err := metabase.Query(ctx, `SELECT api_key, key_id, key_name, username, create_time, expire_time, role_descriptors FROM api_keys WHERE key_id = ?`, keyID)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, errAPIKeyNotFound
	}

	row := rows[0]
	key := &APIKeyInfo{}
	if key.HashedKey, err = getColumnString(row, "api_key"); err != nil {
		return nil, err
	}
	if key.KeyID, err = getColumnString(row, "key_id"); err != nil {
		return nil, err
	}
	if key.KeyName, err = getColumnString(row, "key_name"); err != nil {
		return nil, err
	}
	if key.UserName, err = getColumnString(row, "username"); err != nil {
		return nil, err
	}
	key.CreateTime = getColumnIntDefault(row, "create_time", 0)
	key.ExpireTime = getColumnIntDefault(row, "expire_time", -1)
	key.Descriptors, _ = getColumnString(row, "role_descriptors")

	return key, nil
}

func (s *Store) DeleteAPIKeysByAdmin(ctx context.Context, ids []string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	deletedIDs := make([]string, 0, len(ids))
	for _, id := range ids {
		rows, err := metabase.Query(ctx, `SELECT key_id FROM api_keys WHERE key_id = ?`, id)
		if err != nil {
			return deletedIDs, err
		}
		if len(rows) == 0 {
			continue
		}
		if err := metabase.Delete(ctx, `DELETE FROM api_keys WHERE key_id = ?`, id); err != nil {
			return deletedIDs, err
		}
		deletedIDs = append(deletedIDs, id)
	}

	return deletedIDs, nil
}

func (s *Store) DeleteAPIKeys(ctx context.Context, username string, ids []string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	deletedIDs := make([]string, 0, len(ids))
	for _, id := range ids {
		rows, err := metabase.Query(ctx, `SELECT key_id FROM api_keys WHERE key_id = ? AND username = ?`, id, username)
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			continue
		}

		if err := metabase.Delete(ctx, `DELETE FROM api_keys WHERE key_id = ? AND username = ?`, id, username); err != nil {
			return nil, err
		}
		deletedIDs = append(deletedIDs, id)
	}

	return deletedIDs, nil
}

func (s *Store) ListAPIKeys(ctx context.Context, username string) ([]*ListAPIKeyItem, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	rows, err := metabase.Query(ctx, `SELECT key_id, key_name, create_time, expire_time, role_descriptors FROM api_keys WHERE username = ? ORDER BY _pk`, username)
	if err != nil {
		return nil, err
	}

	keys := make([]*ListAPIKeyItem, 0, len(rows))
	for _, row := range rows {
		keyID, err := getColumnString(row, "key_id")
		if err != nil {
			return nil, err
		}
		keyName, err := getColumnString(row, "key_name")
		if err != nil {
			return nil, err
		}
		descriptors, _ := getColumnString(row, "role_descriptors")
		keys = append(keys, &ListAPIKeyItem{
			KeyID:       keyID,
			KeyName:     keyName,
			CreateTime:  getColumnIntDefault(row, "create_time", 0),
			ExpireTime:  getColumnIntDefault(row, "expire_time", -1),
			Descriptors: descriptors,
		})
	}

	return keys, nil
}

func (s *Store) ensureRoleExists(ctx context.Context, role string) error {
	rows, err := metabase.Query(ctx, `SELECT role FROM roles WHERE role = ?`, role)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return ErrRoleNotExists
	}
	return nil
}

func getColumnString(row sqltypes.Row, key string) (string, error) {
	value := row.Get(key)
	if value == nil {
		return "", fmt.Errorf("missing %s", key)
	}
	text, ok := value.(string)
	if !ok {
		return "", fmt.Errorf("invalid %s type", key)
	}
	return text, nil
}

func getColumnIntDefault(row sqltypes.Row, key string, defaultValue int64) int64 {
	value, ok := row[key]
	if !ok || value == nil {
		return defaultValue
	}
	intValue, ok := sqltypes.ToInt64(value)
	if !ok {
		return defaultValue
	}
	return intValue
}
