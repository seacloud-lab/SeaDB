package service

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/bytedance/sonic"

	"github.com/seafileltd/sea-db/cmd/sea-db/worker"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"
)

var ErrDDLValidation = errors.New("invalid DDL statement")

func newDDLValidationError(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrDDLValidation, fmt.Sprintf(format, args...))
}

func isDDLBadRequestError(err error) bool {
	return errors.Is(err, ErrDDLValidation) ||
		errors.Is(err, basemanager.ErrTableExist) ||
		errors.Is(err, basemanager.ErrTableNotExist) ||
		errors.Is(err, basemanager.ErrColumnExist) ||
		errors.Is(err, basemanager.ErrColumnNotExist) ||
		errors.Is(err, basemanager.ErrIndexDuplicated) ||
		errors.Is(err, basemanager.ErrIndexNameDuplicated) ||
		errors.Is(err, basemanager.ErrIndexNotExist) ||
		errors.Is(err, worker.ErrTaskAlreadyRunning)
}

// mapSQLTypeToSeaTable maps a user-written SQL type name to the SeaDB native
// column type. PostgreSQL-compatible aliases are accepted alongside the native
// names. Types without a SeaDB counterpart return an error instead of being
// silently coerced.
func mapSQLTypeToSeaTable(sqlType string) (string, error) {
	normalized := strings.ToLower(sqlType)
	switch normalized {
	case "text", "varchar", "char":
		return "text", nil
	case "integer", "int", "bigint", "smallint", "int2", "int4", "int8", "int64":
		return "int64", nil
	case "real", "float4", "float32":
		return "float32", nil
	case "double precision", "float8", "float64", "double":
		return "float64", nil
	case "boolean", "bool":
		return "bool", nil
	case "date", "timestamp", "timestamptz", "datetime":
		return "datetime", nil
	default:
		return "", newDDLValidationError("unsupported column type %q", sqlType)
	}
}

func isDDLStatement(node ast.Node) bool {
	switch node.(type) {
	case *ast.CreateTableStmt, *ast.DropTableStmt, *ast.AlterTableStmt,
		*ast.CreateIndexStmt, *ast.DropIndexStmt:
		return true
	}
	return false
}

// handleDDL converts a DDL AST node into basemanager metadata operations on the
// already-open base. It only does object resolution, IF [NOT] EXISTS handling,
// type mapping, permission checks and error wrapping; metadata writes are done
// by basemanager. The returned bytes carry the CREATE INDEX task_id response
// and are nil for every other DDL.
func handleDDL(ctx context.Context, kvBase *basemanager.Base, node ast.Node, token, uid string) ([]byte, error) {
	user, ok := ctx.Value(utils.UserInfoKey).(*utils.UserInfo)
	if !ok || user == nil {
		return nil, errors.New("missing user info in context")
	}

	switch stmt := node.(type) {
	case *ast.CreateTableStmt:
		return nil, handleCreateTable(kvBase, user, stmt)
	case *ast.DropTableStmt:
		return nil, handleDropTable(kvBase, user, stmt)
	case *ast.AlterTableStmt:
		return nil, handleAlterTable(kvBase, user, stmt)
	case *ast.CreateIndexStmt:
		return handleCreateIndex(ctx, kvBase, user, stmt, token)
	case *ast.DropIndexStmt:
		return nil, handleDropIndex(kvBase, user, stmt)
	default:
		return nil, fmt.Errorf("unsupported DDL statement %T", node)
	}
}

func validateTableName(table *ast.TableName) error {
	if table == nil {
		return newDDLValidationError("missing table name")
	}
	if table.Schema != "" {
		return newDDLValidationError("schema-qualified table name %q is not supported, use the base from the URL", table.Schema)
	}
	if table.Name == "" {
		return newDDLValidationError("table name is empty")
	}
	return nil
}

// validateNewTableName validates a table name that is about to be created or
// renamed to. A backtick-quoted identifier can carry a '*', which would make
// the permission wildcard match every table, so reject it here. Existing-table
// references stay on validateTableName so an already-created abnormal table can
// still be dropped.
func validateNewTableName(table *ast.TableName) error {
	if err := validateTableName(table); err != nil {
		return err
	}
	if strings.Contains(table.Name, "*") {
		return newDDLValidationError("table name must not contain *")
	}
	return nil
}

func handleCreateTable(kvBase *basemanager.Base, user *utils.UserInfo, stmt *ast.CreateTableStmt) error {
	if err := validateNewTableName(stmt.Table); err != nil {
		return err
	}
	if !user.CanWriteTable(stmt.Table.Name) {
		return ErrTablePermissionDenied
	}

	_, err := kvBase.GetTableByName(stmt.Table.Name, false, nil)
	if err == nil {
		if stmt.IfNotExists {
			return nil
		}
		return basemanager.ErrTableExist
	} else if err != basemanager.ErrTableNotExist {
		return err
	}

	columns := make([]*sqltypes.Column, 0, len(stmt.Columns))
	seen := map[string]struct{}{}
	for _, def := range stmt.Columns {
		seaType, err := mapSQLTypeToSeaTable(def.DataType)
		if err != nil {
			return err
		}
		if _, dup := seen[def.Name]; dup {
			return newDDLValidationError("duplicate column name %q", def.Name)
		}
		seen[def.Name] = struct{}{}
		columns = append(columns, &sqltypes.Column{Name: def.Name, Type: seaType})
	}

	if len(columns) == 0 {
		_, err = kvBase.CreateTable(stmt.Table.Name)
		return err
	}
	_, err = kvBase.CreateTableWithColumns(stmt.Table.Name, columns)
	return err
}

func handleDropTable(kvBase *basemanager.Base, user *utils.UserInfo, stmt *ast.DropTableStmt) error {
	if err := validateTableName(stmt.Table); err != nil {
		return err
	}
	if !user.CanWriteTable(stmt.Table.Name) {
		return ErrTablePermissionDenied
	}

	table, err := kvBase.GetTableByName(stmt.Table.Name, false, nil)
	if err != nil {
		if errors.Is(err, basemanager.ErrTableNotExist) {
			if stmt.IfExists {
				return nil
			}
			return basemanager.ErrTableNotExist
		}
		return err
	}
	return kvBase.DeleteTable(table.Id, table.Name)
}

func handleAlterTable(kvBase *basemanager.Base, user *utils.UserInfo, stmt *ast.AlterTableStmt) error {
	if err := validateTableName(stmt.Table); err != nil {
		return err
	}
	if !user.CanWriteTable(stmt.Table.Name) {
		return ErrTablePermissionDenied
	}

	switch action := stmt.Action.(type) {
	case *ast.RenameTableAction:
		if err := validateNewTableName(action.NewName); err != nil {
			return err
		}
		if !user.CanWriteTable(action.NewName.Name) {
			return ErrTablePermissionDenied
		}
		table, err := kvBase.GetTableByName(stmt.Table.Name, false, nil)
		if err != nil {
			return err
		}
		return kvBase.UpdateTable(table.Id, table.Name, action.NewName.Name)

	case *ast.AddColumnAction:
		table, err := kvBase.GetTableByName(stmt.Table.Name, false, nil)
		if err != nil {
			return err
		}
		seaType, err := mapSQLTypeToSeaTable(action.Column.DataType)
		if err != nil {
			return err
		}
		if _, ok := table.ColumnsByName[action.Column.Name]; ok {
			if action.IfNotExists {
				return nil
			}
			return basemanager.ErrColumnExist
		}
		_, err = table.CreateColumn(action.Column.Name, seaType, nil)
		return err

	case *ast.DropColumnAction:
		if action.ColumnName == "_pk" {
			return newDDLValidationError("can't drop column _pk")
		}
		table, err := kvBase.GetTableByName(stmt.Table.Name, false, nil)
		if err != nil {
			return err
		}
		if _, ok := table.ColumnsByName[action.ColumnName]; !ok {
			if action.IfExists {
				return nil
			}
			return basemanager.ErrColumnNotExist
		}
		return table.DeleteColumn("", action.ColumnName)

	case *ast.RenameColumnAction:
		if action.OldName == "_pk" {
			return newDDLValidationError("can't rename column _pk")
		}
		table, err := kvBase.GetTableByName(stmt.Table.Name, false, nil)
		if err != nil {
			return err
		}
		// RENAME COLUMN has no IF clause; UpdateColumn already returns
		// ErrColumnNotExist / ErrColumnExist, so no pre-check is needed.
		return table.UpdateColumn("", action.OldName, action.NewName, nil)

	default:
		return fmt.Errorf("unsupported ALTER TABLE action %T", stmt.Action)
	}
}

func handleCreateIndex(ctx context.Context, kvBase *basemanager.Base, user *utils.UserInfo, stmt *ast.CreateIndexStmt, token string) ([]byte, error) {
	if err := validateTableName(stmt.Table); err != nil {
		return nil, err
	}
	if stmt.IndexName == "_pk" {
		return nil, newDDLValidationError("can't create index named _pk")
	}
	seen := map[string]struct{}{}
	for _, c := range stmt.Columns {
		if _, dup := seen[c]; dup {
			return nil, newDDLValidationError("duplicate index column %q", c)
		}
		seen[c] = struct{}{}
	}

	table, err := kvBase.GetTableByName(stmt.Table.Name, false, nil)
	if err != nil {
		return nil, err
	}
	if !user.CanWriteTable(table.Name) {
		return nil, ErrTablePermissionDenied
	}
	for _, c := range stmt.Columns {
		if _, ok := table.ColumnsByName[c]; !ok {
			return nil, newDDLValidationError("undefined column %q for index %q", c, stmt.IndexName)
		}
	}

	if indexNameExists(kvBase, stmt.IndexName) {
		if stmt.IfNotExists {
			return nil, nil
		}
		return nil, basemanager.ErrIndexNameDuplicated
	}
	if len(table.GetIndexes(basemanager.IndexMatchExact, columnIndexKeys(table, stmt.Columns)...)) > 0 {
		return nil, basemanager.ErrIndexDuplicated
	}

	task := worker.NewIndexTask(token, kvBase.ID, table.Id, stmt.Columns, stmt.Unique, stmt.IndexName)
	if err := worker.IndexBuilderPool.Enqueue(task); err != nil {
		// indexNameExists only sees persisted indexes; a same-name index that is
		// enqueued but not yet built is caught here, so keep IF NOT EXISTS a no-op.
		if stmt.IfNotExists && errors.Is(err, basemanager.ErrIndexNameDuplicated) {
			return nil, nil
		}
		return nil, err
	}

	body, err := sonic.Marshal(map[string]string{"task_id": task.ID})
	if err != nil {
		return nil, fmt.Errorf("failed to encode index task id: %w", err)
	}
	return body, nil
}

func handleDropIndex(kvBase *basemanager.Base, user *utils.UserInfo, stmt *ast.DropIndexStmt) error {
	if stmt.IndexName == "" {
		return newDDLValidationError("index name or id is empty")
	}
	if stmt.IndexName == "_pk" {
		return newDDLValidationError("can't delete index for _pk")
	}

	owner, indexID, matches, err := kvBase.FindIndexByNameOrID(stmt.IndexName)
	if err != nil {
		return err
	}
	if matches == 0 {
		if stmt.IfExists {
			return nil
		}
		return basemanager.ErrIndexNotExist
	}
	if matches > 1 {
		return newDDLValidationError("ambiguous index name or id %q", stmt.IndexName)
	}
	if !user.CanWriteTable(owner.Name) {
		return ErrTablePermissionDenied
	}
	return owner.DeleteIndex(indexID)
}

// indexNameExists reports whether any non-deleted table in the base already has
// a non-obsolete index with the given name.
func indexNameExists(kvBase *basemanager.Base, name string) bool {
	for _, existing := range kvBase.GetTableIndexNames() {
		if existing == name {
			return true
		}
	}
	return false
}

func columnIndexKeys(table *basemanager.Table, names []string) []string {
	keys := make([]string, 0, len(names))
	for _, name := range names {
		if col, ok := table.ColumnsByName[name]; ok {
			keys = append(keys, col.Key)
		}
	}
	return keys
}
