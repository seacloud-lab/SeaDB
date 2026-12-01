package formula

import (
	"fmt"
	"strings"

	"github.com/seafileltd/sea-db/engine/formula/parser"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"
	log "github.com/sirupsen/logrus"
)

// CalculateMode and FilterMode is used to determine whether to calculate the formula column referenced in the where clause.
// If mode is FilterMode, only calculate formula columns in filterColumns.
// If mode is CalculateMode, only calculate formula columns not in filterColumns,
const (
	CalculateMode = "CALCULATE"
	FilterMode    = "FILTER"
)

// Calculator is a structure for formula calculation.
type Calculator struct {
	kvBase    *bm.Base
	tableName string
	tableID   string
	formulas  map[string]*parser.FormulaNode
	// queue stores formulas in topological order, based on the dependencies among them.
	// e.g. C = {A} + {B}, where A and B are formula columns, then
	// queue = [A, B, C]
	queue         []*parser.FormulaNode
	filterColumns map[string]interface{}
}

func newFormulaNode(tableID, columnKey string, formula parser.ExprNode, refs map[string]*parser.ColumnNameExpr) *parser.FormulaNode {
	node := new(parser.FormulaNode)
	node.TableID = tableID
	node.ColumnKey = columnKey
	node.Formula = formula
	node.Refs = refs

	return node
}

// NewCalculator creates a new formula calculator.
// tableName is the table whose rows' formulas needs to be calculated.
// refColumns provides an optimization that limits involved columns in the
// calculation. Only columns in refColumns or its ancestors will be calculated.
// Close() must be called when the Calculator is no longer needed.
func NewCalculator(kvBase *bm.Base, tableName string, refColumns []string, filterColumns []string, user *utils.UserInfo) (*Calculator, error) {
	// First, parse all formulas in the table. If link formulas are used, formulas in other tables will also be parsed.
	formulas := make(map[string]*parser.FormulaNode)

	t, err := kvBase.GetTableByName(tableName, false, nil)
	if err != nil {
		err := fmt.Errorf("no such table: %s: %w", tableName, err)
		return nil, err
	}
	tableID := t.Id

	cal := new(Calculator)
	cal.filterColumns = make(map[string]interface{})
	for _, key := range filterColumns {
		cal.filterColumns[key] = struct{}{}
	}

	for _, key := range refColumns {
		if col, ok := t.ColumnsByKey[key]; ok {
			createFormulaNodes(kvBase, tableID, col, formulas, cal.filterColumns, user)
		}
	}

	// Fill dependencies for each formula
	for _, node := range formulas {
		for k := range node.Refs {
			n, ok := formulas[k]
			if ok {
				node.Dependencies = append(node.Dependencies, n)
				continue
			}
		}
	}

	// Use topological sort to check cyclic dependencies between formulas.
	cal.topologicalSort(formulas, tableID)

	cal.kvBase = kvBase
	cal.tableName = tableName
	cal.tableID = tableID
	cal.formulas = formulas

	return cal, nil
}

// FormulaNodes returns the calculable formulas in dependency order. Formulas
// with cyclic dependencies are excluded by the topological sort.
func (cal *Calculator) FormulaNodes() []*parser.FormulaNode {
	return cal.queue
}

// createFormulaNodes creates formula nodes for column and its ancestors.
func createFormulaNodes(kvBase *bm.Base, tableID string, column *sqltypes.Column, formulas map[string]*parser.FormulaNode, filterColumns map[string]interface{}, user *utils.UserInfo) {
	var formulaStr string
	var formula parser.ExprNode
	var err error
	if column.Type == "formula" {
		data, _ := column.Data.(map[string]interface{})
		formulaStr, _ = data["formula"].(string)
		if formulaStr == "" {
			column.LinkResolveError = fmt.Errorf("formula must be a non-empty string")
			return
		}
		formula, err = parser.Parse(formulaStr)
	} else {
		return
	}

	if err != nil {
		column.LinkResolveError = err
		log.Debugf("failed to parse formula %s in column %s of base %s table %s: %v", formulaStr, column.Name, kvBase.ID, tableID, err)
		return
	}
	refs := make(map[string]*parser.ColumnNameExpr)
	err = formula.Check(tableID, kvBase, refs)
	if err != nil {
		column.LinkResolveError = err
		log.Debugf("failed to check formula %s in column %s of base %s table %s: %v", formulaStr, column.Name, kvBase.ID, tableID, err)
		return
	}

	key := tableID + column.Key
	formulas[key] = newFormulaNode(tableID, column.Key, formula, refs)

	for _, expr := range refs {
		_, ok := formulas[expr.TableID+expr.Key]
		if ok {
			continue
		}
		table, err := kvBase.GetTableByID(expr.TableID, false, nil)
		if err != nil {
			continue
		}
		col, ok := table.ColumnsByKey[expr.Key]
		if !ok {
			continue
		}

		createFormulaNodes(kvBase, table.Id, col, formulas, filterColumns, user)
	}
}

// Calc calculates all the formulas in the row and set results into the row.
// If you do not need to filter rows based on where conditions, set the filterColumns parameter to nil when creating the calculator, and set the mode to CalculateMode when calling Calc.
// If you need to filter rows based on where conditions, call Calc once before filtering and set the mode to FilterMode to calculate and filter The condition uses the formula column,
// after filtering out the required rows, call Calc again and set the mode to CalculateMode to calculate the remaining formula columns.
func (cal *Calculator) Calc(row, duckDBRow sqltypes.SQLRow, mode string) error {
	for _, node := range cal.queue {
		// If it is not a column of the table to be calculated, skip the calculation.
		// The linked columns will be calculated in recursive calculations of link formulas.
		if node.TableID != cal.tableID {
			continue
		}

		_, ok := cal.filterColumns[node.ColumnKey]
		if mode == CalculateMode && ok {
			continue
		} else if mode == FilterMode && !ok {
			continue
		}
		if v := row.Get(node.ColumnKey); v != nil {
			continue
		}
		if duckDBRow != nil {
			if v := duckDBRow.Get(node.ColumnKey); v != nil {
				row.Set(node.ColumnKey, v)
				continue
			}
		}

		formula := node.Formula

		_, v, err := formula.Eval(row, cal.formulas)
		if err != nil {
			row.Set(node.ColumnKey, err)
			continue
		}
		row.Set(node.ColumnKey, v)
	}

	for _, node := range cal.queue {
		if node.TableID != cal.tableID {
			continue
		}

		v := row.Get(node.ColumnKey)
		if err, ok := v.(error); ok {
			// During calculation, all errors are stored in columns to correctly propogate errors between embedded formulas.
			// After calculation is finished, only a few errors (such as value error) are kept and returned as strings to
			// the client. All other errors are returned as NULL.
			if err == parser.ErrDivZero || err == parser.ErrValue || err == parser.ErrNum ||
				err == parser.ErrNotApplicable || err == parser.ErrNaN {
				row.Set(node.ColumnKey, err)
			} else {
				row.Set(node.ColumnKey, nil)
			}
		}
	}
	return nil
}

// Then use topological sort to check the dependencies among formula nodes.
// Any formula nodes that form cyclic references will not be calculated.
func (cal *Calculator) topologicalSort(formulas map[string]*parser.FormulaNode, tableID string) {
	for _, node := range formulas {
		if node.TableID == tableID {
			var path []string
			err := cal.visit(node, &path)
			if err != nil {
				log.Debug(err)
			}
		}
	}
}

// visit recursive traversal all dependencies nodes and exit after encountering any circular reference,
// so it won't return all circular reference one-time.
func (cal *Calculator) visit(node *parser.FormulaNode, path *[]string) error {
	*path = append(*path, fmt.Sprintf("[tableId: %s ,columnKey: %s]", node.TableID, node.ColumnKey))
	defer func() {
		node.TempMark = false
		*path = (*path)[:len(*path)-1]
	}()
	if node.PermMark {
		return nil
	}
	// not a DAG
	if node.TempMark {
		p := strings.Join(*path, " => ")

		return fmt.Errorf("formula table: %s column %s contains cyclic reference, path is : %s", node.TableID, node.ColumnKey, p)
	}
	node.TempMark = true
	for _, n := range node.Dependencies {
		err := cal.visit(n, path)
		if err != nil {
			return err
		}
	}
	node.TempMark = false
	node.PermMark = true
	cal.queue = append(cal.queue, node)

	return nil
}
