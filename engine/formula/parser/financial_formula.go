package parser

import (
	"bytes"
	"math"

	"github.com/seafileltd/dtable-db/engine/sqltypes"
	"github.com/seafileltd/dtable-db/storage/basemanager"
)

type CNYExpr struct {
	V ExprNode
}

func (expr *CNYExpr) Text() string {
	return "CNY(" + expr.V.Text() + ")"
}

func (expr *CNYExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, v, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	n, err := convertNumber(v)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	res, err := Amount2CN(n)
	return sqltypes.KindString, res, err
}

var (
	SECTION_CHARS = []string{
		"", "拾", "佰", "仟", "万",
	}

	RMB_DIGITS = []string{
		"零", "壹", "贰", "叁", "肆",
		"伍", "陆", "柒", "捌", "玖",
	}
)

func Amount2CN(amount float64) (cn string, err error) {
	if amount < 0 {
		amount = -amount
	}

	amount = math.Floor(amount*100+0.5)/100 + 0.000001

	buf := &bytes.Buffer{}

	intAmount := int(amount)
	trillion := intAmount / 1e12
	if trillion > 9999 {
		return "", ErrValue
	}

	hundredMillionPart := intAmount % 1e12 / 1e8
	tenThousandPart := intAmount % 1e8 / 1e4
	thousandPart := intAmount % 1e4
	decPart := int(amount*100) % 100

	zeroCount := 0

	if intAmount >= 1e12 && trillion > 0 {
		zeroCount = parseInteger(buf, trillion, true, zeroCount)
		buf.WriteString("兆")
	}

	if intAmount >= 1e8 && hundredMillionPart > 0 {
		isFirstSection := intAmount >= 1e8 && intAmount < 1e12
		zeroCount = parseInteger(buf, hundredMillionPart, isFirstSection, zeroCount)
		buf.WriteString("亿")
	}

	if intAmount >= 1e4 && tenThousandPart > 0 {
		isFirstSection := intAmount >= 1e4 && intAmount < 1e8
		zeroCount = parseInteger(buf, tenThousandPart, isFirstSection, zeroCount)
		buf.WriteString("万")
	}

	if thousandPart > 0 {
		isFirstSection := intAmount < 1e4
		parseInteger(buf, thousandPart, isFirstSection, zeroCount)
	}

	if intAmount > 0 {
		buf.WriteString("元")
	}

	if decPart > 0 {
		parseDecimal(buf, decPart)
	} else if decPart == 0 && intAmount > 0 {
		buf.WriteString("整")
	} else {
		buf.WriteString("零元整")
	}

	return buf.String(), nil
}

func parseInteger(buf *bytes.Buffer, integer int, isFirstSection bool, zeroCount int) int {
	nDigits := int(math.Floor(math.Log10(float64(integer)))) + 1
	if !isFirstSection && integer < 1000 {
		zeroCount++
	}

	for i := 0; i < nDigits; i++ {
		factor := int(math.Pow10(nDigits - 1 - i))
		digit := integer / factor

		if digit > 0 {
			if zeroCount > 0 {
				buf.WriteString("零")
			}

			buf.WriteString(RMB_DIGITS[digit])
			buf.WriteString(SECTION_CHARS[nDigits-i-1])
			zeroCount = 0
		} else {
			zeroCount++
		}

		integer -= integer / factor * factor
	}

	return zeroCount
}

func parseDecimal(buf *bytes.Buffer, decPart int) {
	jiao := decPart / 10
	fen := decPart % 10

	if jiao > 0 {
		buf.WriteString(RMB_DIGITS[jiao])
		buf.WriteString("角")
	}

	if fen > 0 {
		if buf.Len() > 0 && jiao == 0 {
			buf.WriteString("零")
		}
		buf.WriteString(RMB_DIGITS[fen])
		buf.WriteString("分")
	}
}

func (expr *CNYExpr) Check(tblID string, kvBase *basemanager.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *CNYExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	_, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindFloat, nil
}

func (expr *CNYExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *CNYExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *CNYExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeString,
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
	}
}
