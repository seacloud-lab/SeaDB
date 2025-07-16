package parser

import (
	"bytes"
	"fmt"

	"github.com/seafileltd/dtable-db/engine/sqltypes"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
)

type ProvinceExpr struct {
	V ExprNode
}

func (expr *ProvinceExpr) Text() string {
	return "PROVINCE(" + expr.V.Text() + ")"
}

func (expr *ProvinceExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *ProvinceExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *ProvinceExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *ProvinceExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	kind, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if kind != sqltypes.KindOther {
		return sqltypes.KindError, fmt.Errorf("type mismatch: %v", expr.Text())
	}
	err = checkGeoColumnData(expr.V, []string{
		"province", "province_city", "province_city_district", "geolocation",
	})
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindString, nil
}

func (expr *ProvinceExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, val, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	v, _ := val.(map[string]interface{})
	s := v["province"]
	if s == nil {
		return sqltypes.KindString, nil, nil
	}
	return sqltypes.KindString, s, nil
}

func (expr *ProvinceExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeString,
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
	}
}

type CityExpr struct {
	V ExprNode
}

func (expr *CityExpr) Text() string {
	return "CITY(" + expr.V.Text() + ")"
}

func (expr *CityExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *CityExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *CityExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *CityExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	kind, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if kind != sqltypes.KindOther {
		return sqltypes.KindError, fmt.Errorf("type mismatch: %v", expr.Text())
	}
	err = checkGeoColumnData(expr.V, []string{
		"province_city", "province_city_district", "geolocation",
	})
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindString, nil
}

func (expr *CityExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, val, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	v, _ := val.(map[string]interface{})
	s := v["city"]
	if s == nil {
		return sqltypes.KindString, nil, nil
	}
	return sqltypes.KindString, s, nil
}

func (expr *CityExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeString,
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
	}
}

type DistrictExpr struct {
	V ExprNode
}

func (expr *DistrictExpr) Text() string {
	return "DISTRICT(" + expr.V.Text() + ")"
}

func (expr *DistrictExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *DistrictExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *DistrictExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *DistrictExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	kind, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if kind != sqltypes.KindOther {
		return sqltypes.KindError, fmt.Errorf("type mismatch: %v", expr.Text())
	}
	err = checkGeoColumnData(expr.V, []string{
		"province_city_district", "geolocation",
	})
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindString, nil
}

func (expr *DistrictExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, val, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	v, _ := val.(map[string]interface{})
	s := v["district"]
	if s == nil {
		return sqltypes.KindString, nil, nil
	}
	return sqltypes.KindString, s, nil
}

func (expr *DistrictExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeString,
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
	}
}

func checkGeoColumnData(expr ExprNode, formats []string) error {
	colExpr, ok := expr.(*SQLColumnExpr)
	if !ok {
		return fmt.Errorf("need to be a column: %v", expr.Text())
	}
	if colExpr.Type != "geolocation" {
		return fmt.Errorf("need to have geolocation type: %v", expr.Text())
	}
	colData, _ := colExpr.Data.(map[string]interface{})
	format, _ := colData["geo_format"].(string)
	for i := range formats {
		if formats[i] == format {
			return nil
		}
	}
	return fmt.Errorf("invalid geolocation format \"%v\": %v", format, expr.Text())
}

type CountryExpr struct {
	V ExprNode
}

func (expr *CountryExpr) Text() string {
	return "COUNTRY(" + expr.V.Text() + ")"
}

func (expr *CountryExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *CountryExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *CountryExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *CountryExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	kind, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if kind != sqltypes.KindOther {
		return sqltypes.KindError, fmt.Errorf("type mismatch: %v", expr.Text())
	}
	err = checkGeoColumnData(expr.V, []string{
		"country_region",
	})
	if err != nil {
		return sqltypes.KindError, err
	}
	return sqltypes.KindString, nil
}

func (expr *CountryExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	_, val, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	v, _ := val.(map[string]interface{})
	s := v["country_region"]
	if s == nil {
		return sqltypes.KindString, nil, nil
	}
	return sqltypes.KindString, s, nil
}

func (expr *CountryExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeString,
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
	}
}

type DisplayGeoExpr struct {
	V        ExprNode
	metadata map[string]interface{}
}

func (expr *DisplayGeoExpr) Text() string {
	return "DISPLAYGEO(" + expr.V.Text() + ")"
}

func (expr *DisplayGeoExpr) Translate(info *TranslationInfo, buf *bytes.Buffer) (sqltypes.Kind, error) {
	return sqltypes.KindError, ErrNotSupported
}

func (expr *DisplayGeoExpr) Walk(walker Walker) {
	if !walker(expr) {
		return
	}
	if expr.V != nil {
		expr.V.Walk(walker)
	}
}

func (expr *DisplayGeoExpr) Check(tblID string, kvBase *bm.Base, refs map[string]*ColumnNameExpr) error {
	err := expr.V.Check(tblID, kvBase, refs)
	if err != nil {
		return err
	}
	return nil
}

func (expr *DisplayGeoExpr) SQLCheck(binding *SQLCheckBinding) (sqltypes.Kind, error) {
	kind, err := expr.V.SQLCheck(binding)
	if err != nil {
		return sqltypes.KindError, err
	}
	if kind != sqltypes.KindOther {
		return sqltypes.KindError, fmt.Errorf("type mismatch: %v", expr.Text())
	}
	colExpr, ok := expr.V.(*SQLColumnExpr)
	if !ok {
		return sqltypes.KindError, fmt.Errorf("need to be a column: %v", expr.Text())
	}
	if colExpr.Type != "geolocation" {
		return sqltypes.KindError, fmt.Errorf("need to have geolocation type: %v", expr.Text())
	}
	expr.metadata, _ = colExpr.Data.(map[string]interface{})
	return sqltypes.KindString, nil
}

func (expr *DisplayGeoExpr) Eval(row sqltypes.SQLRow, formulas map[string]*FormulaNode) (sqltypes.Kind, interface{}, error) {
	kind, val, err := expr.V.Eval(row, formulas)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	if kind == sqltypes.KindString {
		return kind, val, nil
	}
	val, err = ConvertKindOtherToStr("geolocation", val, expr.metadata)
	if err != nil {
		return sqltypes.KindError, nil, err
	}
	return sqltypes.KindString, val, nil
}

func (expr *DisplayGeoExpr) CalcResultInfo() ResultInfo {
	return ResultInfo{
		ResultType:      ResultTypeString,
		OperatedColumns: expr.V.CalcResultInfo().OperatedColumns,
	}
}
