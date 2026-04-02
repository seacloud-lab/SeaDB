package metabase

import (
	"context"
	"errors"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
)

func UserInit() error {
	for _, spec := range userTableSpecs() {
		table, err := kvMetaBase.GetTableByName(spec.name, false, nil)
		if err != nil {
			if !errors.Is(err, bm.ErrTableNotExist) {
				return err
			}
			table, err = kvMetaBase.NewTable(spec.id, spec.name, 0)
			if err != nil {
				return err
			}
			if err := table.NewRowSchema(); err != nil {
				return err
			}
			if err := initUserTable(table, spec.columns, spec.indexes); err != nil {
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

	return nil
}

type metabaseTableSpec struct {
	id      string
	name    string
	columns []*sqltypes.Column
	indexes []metabaseIndexSpec
}

type metabaseIndexSpec struct {
	columns []string
	unique  bool
}

func initUserTable(table *bm.Table, columns []*sqltypes.Column, indexes []metabaseIndexSpec) error {
	if err := table.AddColumns(columns); err != nil {
		return err
	}

	if err := table.SaveMetadata(true); err != nil {
		return err
	}

	for _, index := range indexes {
		if err := table.CreateIndex(context.Background(), index.unique, index.columns); err != nil {
			return err
		}
	}
	if err := table.SaveMetadata(false); err != nil {
		return err
	}

	return nil
}

func userTableSpecs() []metabaseTableSpec {
	return []metabaseTableSpec{
		{
			id:   "0002",
			name: "seadb_users",
			columns: []*sqltypes.Column{
				{Key: "0000", Name: "username", Type: "text"},
				{Key: "0001", Name: "password", Type: "text"},
			},
			indexes: []metabaseIndexSpec{{columns: []string{"username"}, unique: true}},
		},
		{
			id:   "0003",
			name: "user_bases",
			columns: []*sqltypes.Column{
				{Key: "0000", Name: "base_id", Type: "text"},
				{Key: "0001", Name: "username", Type: "text"},
			},
			indexes: []metabaseIndexSpec{{columns: []string{"base_id"}, unique: true}, {columns: []string{"username"}}},
		},
		{
			id:   "0004",
			name: "roles",
			columns: []*sqltypes.Column{
				{Key: "0000", Name: "role", Type: "text"},
				{Key: "0001", Name: "definition", Type: "text"},
			},
			indexes: []metabaseIndexSpec{{columns: []string{"role"}, unique: true}},
		},
		{
			id:   "0005",
			name: "user_roles",
			columns: []*sqltypes.Column{
				{Key: "0000", Name: "username", Type: "text"},
				{Key: "0001", Name: "role", Type: "text"},
			},
			indexes: []metabaseIndexSpec{{columns: []string{"username", "role"}, unique: true}, {columns: []string{"username"}}, {columns: []string{"role"}}},
		},
		{
			id:   "0006",
			name: "api_keys",
			columns: []*sqltypes.Column{
				{Key: "0000", Name: "api_key", Type: "text"},
				{Key: "0001", Name: "key_id", Type: "text"},
				{Key: "0002", Name: "key_name", Type: "text"},
				{Key: "0003", Name: "username", Type: "text"},
				{Key: "0004", Name: "create_time", Type: "int64"},
				{Key: "0005", Name: "expire_time", Type: "int64"},
				{Key: "0006", Name: "role_descriptors", Type: "text"},
			},
			indexes: []metabaseIndexSpec{{columns: []string{"key_id"}, unique: true}, {columns: []string{"username"}}, {columns: []string{"expire_time"}}},
		},
	}
}
