package parser

import (
	"strings"
	"testing"

	"github.com/seafileltd/sea-db/engine/parser/ast"
)

func TestParseDDL(t *testing.T) {
	positive := []struct {
		sql   string
		check func(ast.Node) bool
	}{
		{
			"CREATE TABLE t (a INT, b VARCHAR(10), c DOUBLE PRECISION, d TEXT)",
			func(n ast.Node) bool {
				s, ok := n.(*ast.CreateTableStmt)
				return ok && !s.IfNotExists && s.Table.Name == "t" && len(s.Columns) == 4 &&
					s.Columns[0].Name == "a" && s.Columns[0].DataType == "INT" &&
					s.Columns[1].DataType == "VARCHAR" && s.Columns[2].DataType == "double precision"
			},
		},
		{
			"CREATE TABLE IF NOT EXISTS t (a bool, b datetime)",
			func(n ast.Node) bool {
				s, ok := n.(*ast.CreateTableStmt)
				return ok && s.IfNotExists && len(s.Columns) == 2 && s.Columns[0].DataType == "bool"
			},
		},
		{
			"CREATE TABLE empty",
			func(n ast.Node) bool {
				s, ok := n.(*ast.CreateTableStmt)
				return ok && len(s.Columns) == 0
			},
		},
		{
			"DROP TABLE t",
			func(n ast.Node) bool {
				s, ok := n.(*ast.DropTableStmt)
				return ok && !s.IfExists && s.Table.Name == "t"
			},
		},
		{
			"DROP TABLE IF EXISTS t",
			func(n ast.Node) bool {
				s, ok := n.(*ast.DropTableStmt)
				return ok && s.IfExists
			},
		},
		{
			"ALTER TABLE t RENAME TO t2",
			func(n ast.Node) bool {
				s, ok := n.(*ast.AlterTableStmt)
				_, isRename := s.Action.(*ast.RenameTableAction)
				return ok && isRename && s.Action.(*ast.RenameTableAction).NewName.Name == "t2"
			},
		},
		{
			"ALTER TABLE t ADD COLUMN IF NOT EXISTS x int",
			func(n ast.Node) bool {
				s, ok := n.(*ast.AlterTableStmt)
				a, isAdd := s.Action.(*ast.AddColumnAction)
				return ok && isAdd && a.IfNotExists && a.Column.Name == "x" && a.Column.DataType == "int"
			},
		},
		{
			"ALTER TABLE t DROP COLUMN IF EXISTS x",
			func(n ast.Node) bool {
				s, ok := n.(*ast.AlterTableStmt)
				a, isDrop := s.Action.(*ast.DropColumnAction)
				return ok && isDrop && a.IfExists && a.ColumnName == "x"
			},
		},
		{
			"ALTER TABLE t RENAME COLUMN a TO b",
			func(n ast.Node) bool {
				s, ok := n.(*ast.AlterTableStmt)
				a, isRename := s.Action.(*ast.RenameColumnAction)
				return ok && isRename && a.OldName == "a" && a.NewName == "b"
			},
		},
		{
			"CREATE INDEX idx ON t (a, b)",
			func(n ast.Node) bool {
				s, ok := n.(*ast.CreateIndexStmt)
				return ok && !s.Unique && !s.IfNotExists && s.IndexName == "idx" && len(s.Columns) == 2
			},
		},
		{
			"CREATE UNIQUE INDEX IF NOT EXISTS idx ON t (a)",
			func(n ast.Node) bool {
				s, ok := n.(*ast.CreateIndexStmt)
				return ok && s.Unique && s.IfNotExists && s.IndexName == "idx" && len(s.Columns) == 1
			},
		},
		{
			"DROP INDEX idx",
			func(n ast.Node) bool {
				s, ok := n.(*ast.DropIndexStmt)
				return ok && !s.IfExists && s.IndexName == "idx"
			},
		},
		{
			"DROP INDEX IF EXISTS '0005'",
			func(n ast.Node) bool {
				s, ok := n.(*ast.DropIndexStmt)
				return ok && s.IfExists && s.IndexName == "0005"
			},
		},
	}

	for _, c := range positive {
		node, err := Parse(c.sql)
		if err != nil {
			t.Errorf("parse %q failed: %v", c.sql, err)
			continue
		}
		if !c.check(node) {
			t.Errorf("parse %q produced unexpected AST: %+v", c.sql, node)
		}
	}

	// Statements that must fail to parse but have no dedicated error message.
	negative := []string{
		"ALTER TABLE t ALTER COLUMN a TYPE int",
		"CREATE INDEX idx ON t ()",
		"CREATE TABLE `` (a int)",
	}
	for _, sql := range negative {
		if _, err := Parse(sql); err == nil {
			t.Errorf("expected parse error for %q, got nil", sql)
		}
	}

	// Unsupported column constraints must fail with a dedicated message.
	for _, c := range []struct {
		sql  string
		want string
	}{
		{"CREATE TABLE t (a int NOT NULL)", "NOT NULL constraint is not supported"},
		{"CREATE TABLE t (a int PRIMARY KEY)", "PRIMARY KEY constraint is not supported"},
		{"CREATE TABLE t (a int DEFAULT 1)", "DEFAULT constraint is not supported"},
	} {
		if _, err := Parse(c.sql); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("parse %q error = %v, want %q", c.sql, err, c.want)
		}
	}
}

// TestParseDDLReservedAsIdentifier guards backward compatibility for DDL
// keywords used outside their clause positions.
func TestParseDDLReservedAsIdentifier(t *testing.T) {
	for _, sql := range []string{
		"insert into table values ('aaa', 100)",
		"update table set col1='aaa' where a = b",
		"delete from table",
		"insert into t (column, index, key) values (1, 2, 3)",
		"select * from index",
		"select * from table",
		"insert into if values ('aaa', 100)",
		"insert into t (exists, rename, add, to, unique, primary, default, double, precision) values (1, 2, 3, 4, 5, 6, 7, 8, 9)",
		"select add from t",
		"select * from t where if NOT IN (1)",
		"select ADD(1, 2) from t",
		"select IF(a > 1, 1, 0) from t",
		"create table if (if int)",
		"alter table t add column if int",
	} {
		if _, err := Parse(sql); err != nil {
			t.Errorf("expected %q to still parse (keyword must stay usable as identifier): %v", sql, err)
		}
	}
}
