package service

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/bytedance/sonic"

	"github.com/seafileltd/sea-db/cmd/sea-db/worker"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"
)

func newDDLCheckError(format string, args ...any) error {
	return optimizer.NewCheckError(fmt.Errorf(format, args...))
}

// mapSQLTypeToSeaTable maps SQL type aliases to SeaDB column types.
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
		return "", newDDLCheckError("unsupported column type %q", sqlType)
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

// handleDDL routes DDL AST nodes to basemanager metadata operations.
func handleDDL(ctx context.Context, kvBase *basemanager.Base, node ast.Node, token string) ([]byte, error) {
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
		return newDDLCheckError("missing table name")
	}
	if table.Schema != "" {
		return newDDLCheckError("schema-qualified table name %q is not supported, use the base from the URL", table.Schema)
	}
	if table.Name == "" {
		return newDDLCheckError("table name is empty")
	}
	return nil
}

// validateNewTableName rejects new or renamed table names that would match
// permission wildcards.
func validateNewTableName(table *ast.TableName) error {
	if err := validateTableName(table); err != nil {
		return err
	}
	if strings.Contains(table.Name, "*") {
		return newDDLCheckError("table name must not contain *")
	}
	return nil
}

func handleCreateTable(kvBase *basemanager.Base, user *utils.UserInfo, stmt *ast.CreateTableStmt) error {
	if err := validateNewTableName(stmt.Table); err != nil {
		return err
	}
	if !user.CanWriteTable(stmt.Table.Name) {
		return optimizer.ErrTablePermissionDenied
	}

	_, err := kvBase.GetTableByName(stmt.Table.Name, false, nil)
	if err == nil {
		if stmt.IfNotExists {
			return nil
		}
		return optimizer.NewCheckError(basemanager.ErrTableExist)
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
			return newDDLCheckError("duplicate column name %q", def.Name)
		}
		seen[def.Name] = struct{}{}
		columns = append(columns, &sqltypes.Column{Name: def.Name, Type: seaType})
	}

	_, err = kvBase.CreateTableWithColumns(stmt.Table.Name, columns)
	if stmt.IfNotExists && errors.Is(err, basemanager.ErrTableExist) {
		return nil
	}
	if errors.Is(err, basemanager.ErrTableExist) {
		return optimizer.NewCheckError(err)
	}
	return err
}

func handleDropTable(kvBase *basemanager.Base, user *utils.UserInfo, stmt *ast.DropTableStmt) error {
	if err := validateTableName(stmt.Table); err != nil {
		return err
	}
	if !user.CanWriteTable(stmt.Table.Name) {
		return optimizer.ErrTablePermissionDenied
	}

	table, err := kvBase.GetTableByName(stmt.Table.Name, false, nil)
	if err != nil {
		if errors.Is(err, basemanager.ErrTableNotExist) {
			if stmt.IfExists {
				return nil
			}
			return optimizer.NewCheckError(err)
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
		return optimizer.ErrTablePermissionDenied
	}

	switch action := stmt.Action.(type) {
	case *ast.RenameTableAction:
		if err := validateNewTableName(action.NewName); err != nil {
			return err
		}
		if !user.CanWriteTable(action.NewName.Name) {
			return optimizer.ErrTablePermissionDenied
		}
		table, err := kvBase.GetTableByName(stmt.Table.Name, false, nil)
		if err != nil {
			if errors.Is(err, basemanager.ErrTableNotExist) {
				return optimizer.NewCheckError(err)
			}
			return err
		}
		err = kvBase.UpdateTable(table.Id, table.Name, action.NewName.Name)
		if errors.Is(err, basemanager.ErrTableExist) {
			return optimizer.NewCheckError(err)
		}
		return err

	case *ast.AddColumnAction:
		table, err := kvBase.GetTableByName(stmt.Table.Name, false, nil)
		if err != nil {
			if errors.Is(err, basemanager.ErrTableNotExist) {
				return optimizer.NewCheckError(err)
			}
			return err
		}
		seaType, err := mapSQLTypeToSeaTable(action.Column.DataType)
		if err != nil {
			return err
		}
		_, err = table.CreateColumn(action.Column.Name, seaType, nil)
		if action.IfNotExists && errors.Is(err, basemanager.ErrColumnExist) {
			return nil
		}
		if errors.Is(err, basemanager.ErrColumnExist) {
			return optimizer.NewCheckError(err)
		}
		return err

	case *ast.DropColumnAction:
		if action.ColumnName == "_pk" {
			return newDDLCheckError("can't drop column _pk")
		}
		table, err := kvBase.GetTableByName(stmt.Table.Name, false, nil)
		if err != nil {
			if errors.Is(err, basemanager.ErrTableNotExist) {
				return optimizer.NewCheckError(err)
			}
			return err
		}
		if _, ok := table.ColumnsByName[action.ColumnName]; !ok {
			if action.IfExists {
				return nil
			}
			return optimizer.NewCheckError(basemanager.ErrColumnNotExist)
		}
		err = table.DeleteColumn("", action.ColumnName)
		if errors.Is(err, basemanager.ErrColumnNotExist) {
			return optimizer.NewCheckError(err)
		}
		return err

	case *ast.RenameColumnAction:
		if action.OldName == "_pk" {
			return newDDLCheckError("can't rename column _pk")
		}
		table, err := kvBase.GetTableByName(stmt.Table.Name, false, nil)
		if err != nil {
			if errors.Is(err, basemanager.ErrTableNotExist) {
				return optimizer.NewCheckError(err)
			}
			return err
		}
		err = table.UpdateColumn("", action.OldName, action.NewName, nil)
		if errors.Is(err, basemanager.ErrColumnNotExist) || errors.Is(err, basemanager.ErrColumnExist) {
			return optimizer.NewCheckError(err)
		}
		return err

	default:
		return fmt.Errorf("unsupported ALTER TABLE action %T", stmt.Action)
	}
}

func handleCreateIndex(ctx context.Context, kvBase *basemanager.Base, user *utils.UserInfo, stmt *ast.CreateIndexStmt, token string) ([]byte, error) {
	if err := validateTableName(stmt.Table); err != nil {
		return nil, err
	}
	if stmt.IndexName == "_pk" {
		return nil, newDDLCheckError("can't create index named _pk")
	}
	seen := map[string]struct{}{}
	for _, c := range stmt.Columns {
		if _, dup := seen[c]; dup {
			return nil, newDDLCheckError("duplicate index column %q", c)
		}
		seen[c] = struct{}{}
	}

	table, err := kvBase.GetTableByName(stmt.Table.Name, false, nil)
	if err != nil {
		if errors.Is(err, basemanager.ErrTableNotExist) {
			return nil, optimizer.NewCheckError(err)
		}
		return nil, err
	}
	if !user.CanWriteTable(table.Name) {
		return nil, optimizer.ErrTablePermissionDenied
	}
	for _, c := range stmt.Columns {
		if _, ok := table.ColumnsByName[c]; !ok {
			return nil, newDDLCheckError("undefined column %q for index %q", c, stmt.IndexName)
		}
	}

	exists, err := kvBase.IndexNameExists(stmt.IndexName)
	if err != nil {
		return nil, err
	}
	if exists {
		if stmt.IfNotExists {
			return nil, nil
		}
		return nil, optimizer.NewCheckError(basemanager.ErrIndexNameDuplicated)
	}
	if len(table.GetIndexes(basemanager.IndexMatchExact, columnIndexKeys(table, stmt.Columns)...)) > 0 {
		return nil, optimizer.NewCheckError(basemanager.ErrIndexDuplicated)
	}

	task := worker.NewIndexTask(token, kvBase.ID, table.Id, stmt.Columns, stmt.Unique, stmt.IndexName)
	if err := worker.IndexBuilderPool.Enqueue(task); err != nil {
		// The queue check catches same-name builds that are not persisted yet.
		if stmt.IfNotExists && errors.Is(err, basemanager.ErrIndexNameDuplicated) {
			return nil, nil
		}
		if errors.Is(err, basemanager.ErrIndexNameDuplicated) || errors.Is(err, worker.ErrTaskAlreadyRunning) {
			return nil, optimizer.NewCheckError(err)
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
		return newDDLCheckError("index name or id is empty")
	}
	if stmt.IndexName == "_pk" {
		return newDDLCheckError("can't delete index for _pk")
	}

	owner, indexID, matches, err := kvBase.FindIndexByNameOrID(stmt.IndexName)
	if err != nil {
		return err
	}
	if matches == 0 {
		if stmt.IfExists {
			return nil
		}
		return optimizer.NewCheckError(basemanager.ErrIndexNotExist)
	}
	if matches > 1 {
		return newDDLCheckError("ambiguous index name or id %q", stmt.IndexName)
	}
	if !user.CanWriteTable(owner.Name) {
		return optimizer.ErrTablePermissionDenied
	}
	return owner.DeleteIndex(indexID)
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
