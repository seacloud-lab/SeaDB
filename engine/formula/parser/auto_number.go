package parser

import (
	"bytes"
	"strconv"
	"strings"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
)

type AutoNumberExpr struct {
	V          ExprNode
	prefixType string
	prefix     string
	digits     int
}

func (expr *AutoNumberExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	formatStr := ""
	formatValue, ok := expr.V.(*ValueExpr)
	if ok && formatValue.K == sqltypes.KindString {
		formatStr, _ = formatValue.V.(string)
	}

	expr.digits, expr.prefixType, expr.prefix = parsedAutoNumberFormat(formatStr)

	return nil
}

var (
	AUTO_NUMBER_DATE_FORMAT        = "YYYYMMDD"
	AUTO_NUMBER_PREFIX_TYPE_STRING = "string"
	AUTO_NUMBER_PREFIX_TYPE_DATE   = "date"
)

func parsedAutoNumberFormat(format string) (digits int, prefix_type string, prefix string) {
	if format == "" {
		return 1, "", ""
	}
	formatItems := strings.Split(format, "-")
	if len(formatItems) != 1 && len(formatItems) != 2 {
		return 0, "", ""
	}
	var digitString string

	if len(formatItems) == 1 {
		digitString = formatItems[0]
	} else {
		prefix = formatItems[0]
		digitString = formatItems[1]
		if prefix == AUTO_NUMBER_DATE_FORMAT {
			prefix = time.Now().Format("20060102")
			prefix_type = AUTO_NUMBER_PREFIX_TYPE_DATE
		} else {
			prefix_type = AUTO_NUMBER_PREFIX_TYPE_STRING
		}
	}
	if !isValidDigits(digitString) {
		return 0, "", ""
	}
	return len(digitString), prefix_type, prefix
}

func isValidDigits(digitString string) bool {
	if len(digitString) == 0 {
		return false
	}
	for _, r := range digitString {
		if r != '0' {
			return false
		}
	}
	return true
}

func (expr *AutoNumberExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	formatStr := ""
	formatValue, ok := expr.V.(*ValueExpr)
	if ok && formatValue.K == sqltypes.KindString {
		formatStr, _ = formatValue.V.(string)
	}

	expr.digits, expr.prefixType, expr.prefix = parsedAutoNumberFormat(formatStr)

	return sqltypes.KindString, nil
}

func (expr *AutoNumberExpr) Text() string {
	return "AUTONUMBER(" + expr.V.Text() + ")"
}

func (expr *AutoNumberExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *AutoNumberExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	if _, ok := row.(*sqltypes.JointRow); ok {
		return sqltypes.KindString, "", nil
	}
	pk := row.PrimaryKey()
	str := getFormattedAutoNumber(int(pk), expr.digits, expr.prefix)
	return sqltypes.KindString, str, nil
}

func getFormattedAutoNumber(autoNumber int, digits int, prefix string) string {
	strNum := strconv.Itoa(autoNumber)
	if digits <= 0 {
		return strNum
	}

	zerosNeeded := digits - len(strNum)
	if digits > 1 && zerosNeeded > 0 {
		strNum = strings.Repeat("0", zerosNeeded) + strNum
	}

	if prefix != "" {
		return prefix + "-" + strNum
	}

	return strNum
}

func (expr *AutoNumberExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *AutoNumberExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType: ResultTypeString,
	}
}
