package metabase

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/google/uuid"
)

var (
	ErrBaseNameNotFound      = errors.New("base name not found")
	ErrBaseNameAlreadyExists = errors.New("base name already exists")
)

var (
	baseNamesCache = utils.NewCache[string](10 * time.Minute)
	baseIDsCache   = utils.NewCache[string](10 * time.Minute)
)

func ClearBaseNameCache() {
	baseNamesCache.Clear()
	baseIDsCache.Clear()
}

func BaseNameInit() error {
	for _, spec := range baseNameTableSpecs() {
		table, err := kvMetaBase.GetTableByName(spec.name, false, nil)
		if err != nil {
			if !errors.Is(err, bm.ErrTableNotExist) {
				return err
			}
			table, err = kvMetaBase.NewTable(spec.id, spec.name, 0)
			if err != nil {
				return err
			}
			if err := initTable(table, spec.columns, spec.indexes); err != nil {
				return err
			}
			if _, err := kvMetaBase.GetTableByName(spec.name, true, nil); err != nil {
				return err
			}
		}
		if err := updateColumns(table, spec.columns); err != nil {
			return err
		}
	}

	if err := initDefaultTemplateBaseForAllUsers(); err != nil {
		return fmt.Errorf("failed to init default template: %w", err)
	}

	return nil
}

func baseNameTableSpecs() []metabaseTableSpec {
	return []metabaseTableSpec{
		{
			id:   "0009",
			name: "base_names",
			columns: []*sqltypes.Column{
				{Key: "0000", Name: "base_name", Type: "text"},
				{Key: "0001", Name: "base_id", Type: "text"},
			},
			indexes: []metabaseIndexSpec{
				{columns: []string{"base_name"}, unique: true},
				{columns: []string{"base_id"}, unique: true},
			},
		},
	}
}

func initDefaultTemplateBaseForAllUsers() error {
	ctx := context.Background()

	limit := 100
	offset := 0

	for {
		users, err := getUserList(ctx, offset, limit)
		if err != nil {
			return err
		}

		for _, user := range users {
			if user == "" {
				continue
			}
			if err := CreateDefaultTemplateBase(ctx, user); err != nil {
				return err
			}
		}

		if len(users) < limit {
			return nil
		}
		offset += limit
	}
}

func getUserList(ctx context.Context, offset, limit int) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	query := fmt.Sprintf(`SELECT username FROM seadb_users ORDER BY _pk LIMIT %d OFFSET %d`, limit, offset)
	rows, err := Query(ctx, query)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}

	users := make([]string, 0, len(rows))
	for _, row := range rows {
		user, _ := row["username"].(string)
		users = append(users, user)
	}

	return users, nil
}

func CreateDefaultTemplateBase(ctx context.Context, user string) error {
	tInfo, err := GetDefaultTemplateByUser(ctx, user)
	if err != nil && !errors.Is(err, ErrTemplateNotFound) {
		return err
	}

	if tInfo != nil {
		return nil
	}

	templateBaseName := "template_" + user
	templateBaseID := uuid.New().String()

	base, err := bm.GetBase(templateBaseID, false)
	if err != nil {
		if errors.Is(err, bm.ErrBaseNotExist) {
			tplInfo := &kv.TemplateInfo{
				TemplateBaseName: templateBaseName,
			}
			newBase, err := bm.CreateBase(ctx, templateBaseID, tplInfo)
			if err != nil {
				return fmt.Errorf("failed to create default template base: %w", err)
			}
			newBase.Close()
		} else {
			return fmt.Errorf("failed to get default template base: %w", err)
		}
	} else {
		base.Close()

		return nil
	}

	if err := bindBaseToUser(ctx, templateBaseID, user); err != nil {
		return err
	}

	_, err = CreateTemplateMeta(ctx, templateBaseID, templateBaseName, user, true)
	if err != nil {
		return fmt.Errorf("failed to create default template meta: %w", err)
	}

	return nil
}

func bindBaseToUser(ctx context.Context, baseID, user string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	return Insert(ctx, `INSERT INTO user_bases (base_id, username) VALUES (?, ?)`, baseID, user)
}

func GetBaseIDByName(ctx context.Context, baseName string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	return baseNamesCache.Load(ctx, baseName, func() (string, error) {
		rows, err := Query(ctx, "SELECT base_id FROM base_names WHERE base_name = ?", baseName)
		if err != nil {
			return "", err
		}
		if len(rows) == 0 {
			return "", ErrBaseNameNotFound
		}
		baseID, ok := rows[0]["base_id"].(string)
		if !ok || baseID == "" {
			return "", ErrBaseNameNotFound
		}
		return baseID, nil
	})
}

func GetBaseNameByID(ctx context.Context, baseID string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	return baseIDsCache.Load(ctx, baseID, func() (string, error) {
		rows, err := Query(ctx, "SELECT base_name FROM base_names WHERE base_id = ?", baseID)
		if err != nil {
			return "", err
		}
		if len(rows) == 0 {
			return "", ErrBaseNameNotFound
		}
		baseName, ok := rows[0]["base_name"].(string)
		if !ok || baseName == "" {
			return "", ErrBaseNameNotFound
		}
		return baseName, nil
	})
}

func AddBaseName(ctx context.Context, baseName, baseID string) error {
	if err := utils.ValidateBaseName(baseName); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	if err := Insert(ctx, "INSERT INTO base_names (base_name, base_id) VALUES (?, ?)", baseName, baseID); err != nil {
		return err
	}

	ClearBaseNameCache()

	return nil
}

func RemoveBaseNameByID(ctx context.Context, baseID string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	if err := Delete(ctx, "DELETE FROM base_names WHERE base_id = ?", baseID); err != nil {
		return err
	}

	ClearBaseNameCache()

	return nil
}

func UpdateBaseNameBaseID(ctx context.Context, baseID, newBaseID string) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	if err := Update(ctx, "UPDATE base_names SET base_id = ? WHERE base_id = ?", newBaseID, baseID); err != nil {
		return err
	}

	ClearBaseNameCache()

	return nil
}

func SetBaseName(ctx context.Context, baseID, baseName string) error {
	if err := utils.ValidateBaseName(baseName); err != nil {
		return err
	}

	// Check if baseName is already used by another base
	existingID, err := GetBaseIDByName(ctx, baseName)
	if err == nil {
		if existingID != baseID {
			return ErrBaseNameAlreadyExists
		}
		return nil
	}
	if !errors.Is(err, ErrBaseNameNotFound) {
		return err
	}

	oldName, err := GetBaseNameByID(ctx, baseID)
	if err != nil && !errors.Is(err, ErrBaseNameNotFound) {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()

	// Base did have a name
	if err == nil {
		if oldName == baseName {
			return nil
		}

		if err := Update(ctx, "UPDATE base_names SET base_name = ? WHERE base_id = ?", baseName, baseID); err != nil {
			return err
		}

		ClearBaseNameCache()
		return nil
	}

	// Base did not have a name
	if err := Insert(ctx, "INSERT INTO base_names (base_name, base_id) VALUES (?, ?)", baseName, baseID); err != nil {
		return err
	}

	ClearBaseNameCache()
	return nil
}
