%{
package parser
import (
    "github.com/seafileltd/sea-db/engine/parser/ast"
    "github.com/seafileltd/sea-db/engine/sqltypes"
)
%}
%union {
// for terminal identifiers
ident string
// for literal values (strings, numbers)
literal interface{}
// for non-terminal nodes in ast
node ast.Node
}

%token <ident>
    invalid
    explainKwd "EXPLAIN"
    selectKwd "SELECT"
    insertKwd "INSERT"
    updateKwd "UPDATE"
    deleteKwd "DELETE"
    into "INTO"
    values "VALUES"
    set "SET"
    distinct "DISTINCT"
    as "AS"
    from "FROM"
    where "WHERE"
    group "GROUP"
    order "ORDER"
    by "BY"
    asc "ASC"
    desc "DESC"
    limit "LIMIT"
    offset "OFFSET"
    not "NOT"
    is "IS"
    and "AND"
    or "OR"
    like "LIKE"
    ilike "ILIKE"
    between "BETWEEN"
    in "IN"
    having "HAVING"
    escape "ESCAPE"
    identifier "identifier"
    quotedIdentifier "quotedIdentifier"
    has "HAS"
    anyKwd "ANY"
    all "ALL"
    none "NONE"
    of  "OF"
    exactly "EXACTLY"
    begin "BEGIN"
    commit "COMMIT"
    join "JOIN"
    on "ON"
    inner "INNER"

    createKwd "CREATE"
    tableKwd "TABLE"
    dropKwd "DROP"
    alterKwd "ALTER"
    columnKwd "COLUMN"
    renameKwd "RENAME"
    toKwd "TO"
    existsKwd "EXISTS"
    indexKwd "INDEX"
    uniqueKwd "UNIQUE"
    primaryKwd "PRIMARY"
    keyKwd "KEY"
    defaultKwd "DEFAULT"
    doubleKwd "DOUBLE"
    precisionKwd "PRECISION"
    varcharKwd "VARCHAR"
    charKwd "CHAR"
    integerKwd "INTEGER"
    bigintKwd "BIGINT"
    smallintKwd "SMALLINT"
    int2Kwd "INT2"
    int4Kwd "INT4"
    int8Kwd "INT8"
    int64Kwd "INT64"
    realKwd "REAL"
    float4Kwd "FLOAT4"
    float8Kwd "FLOAT8"
    float32Kwd "FLOAT32"
    float64Kwd "FLOAT64"
    booleanKwd "BOOLEAN"
    boolKwd "BOOL"
    timestampKwd "TIMESTAMP"
    timestamptzKwd "TIMESTAMPTZ"
    datetimeKwd "DATETIME"

    abs "ABS"
    add "ADD"
    ceiling "CEILING"
    divide "DIVIDE"
    equal "EQUAL"
    even "EVEN"
    exp  "EXP"
    floor "FLOOR"
    greater "GREATER"
    greatereq "GREATEREQ"
    intKwd "INT"
    lessthan "LESSTHAN"
    lessthaneq "LESSTHANEQ"
    lg "LG"
    ln "LN"
    log "LOG"
    mod "MOD"
    multiply "MULTIPLY"
    odd "ODD"
    power "POWER"
    round "ROUND"
    rounddown "ROUNDDOWN"
    roundup "ROUNDUP"
    sign "SIGN"
    sqrt "SQRT"
    subtract "SUBTRACT"
    unequal "UNEQUAL"

    concatenate "CONCATENATE"
    exact "EXACT"
    find "FIND"
    lenKwd "LEN"
    left "LEFT"
    lower "LOWER"
    mid "MID"
    replace "REPLACE"
    rept "REPT"
    right "RIGHT"
    search "SEARCH"
    substitute "SUBSTITUTE"
    t "T"
    text "TEXT"
    trim "TRIM"
    upper "UPPER"
    value "VALUE"
    rowid "ROWID"

    date "DATE"
    dateadd "DATEADD"
    datedif "DATEDIF"
    day "DAY"
    days "DAYS"
    eomonth "EOMONTH"
    hour "HOUR"
    hours "HOURS"
    minute "MINUTE"
    month "MONTH"
    months "MONTHS"
    networkdays "NETWORKDAYS"
    now "NOW"
    second "SECOND"
    today "TODAY"
    weekday "WEEKDAY"
    weeknum "WEEKNUM"
    year "YEAR"
    startofweek "STARTOFWEEK"
    quarter "QUARTER"
    isodate "ISODATE"
    isomonth "ISOMONTH"

    province "PROVINCE"
    city "CITY"
    district "DISTRICT"
    country "COUNTRY"
    displaygeo "DISPLAYGEO"

    average "AVERAGE"
    counta "COUNTA"
    countall "COUNTALL"
    countblank "COUNTBLANK"
    countItems "COUNTITEMS"

    andKwd
    falseKwd2
    trueKwd2
    notKwd
    orKwd
    ifKwd "IF"
    ifs "IFS"
    xor "XOR"
    switchKwd "switch"
    isempty "isempty"

    rsh ">>"
    lsh "<<"
    eq "="
    ge ">="
    le "<="
    neq "!="
    neqSynonym "<>"
    andand "&&"
    stringLit
    formulaString
    builtinMax
    builtinMin
    builtinCount
    builtinSum
    builtinAverage
    builtinListAgg
    builtinArrayAppend
    builtinArrayPrepend
    builtinArrayCat
    builtinArrayRemove
    builtinArrayReplace
    builtinCardinality
    builtinArrayPosition
    builtinArrayToString
    builtinStringToArray

    cny "CNY"

%token <literal>
    bitLit
    intLit
    floatLit
    hexLit
    trueKwd "TRUE"
    falseKwd "FALSE"
    null "NULL"
    parameter "?"

%type <ident>
    FieldAsName
    Identifier
    ListFuncName
    LikeEscapeOpt
    DataType
    SQLDataType
    DDLIndexNameOrID

%type <literal>
    Order
    CompareOp
    InOrNot
    IsOrNot
    LikeOp
    ILikeOp
    BetweenOrNot
    DistinctKwd
    ColumnList
    ValueList
    ValueGroup
    List
    StringList
    NumberList
    BoolList
    DDLUniqueOpt
    ColumnDefList
    ColumnDefListOpt

%type <node>
    StatementList
    Statement
    ExplainStmt
    SelectStmt
    InsertStmt
    ReplaceStmt
    UpdateStmt
    DeleteStmt
    BEGINStmt
    COMMITStmt
    SelectStmtBasic
    UpdateStmtBasic
    DeleteStmtBasic
    FromTableRefsClause
    WhereClause
    GroupByClause
    HavingClause
    OrderByClause
    InsertClause
    ReplaceClause
    SetClause
    LimitOption
    SelectOpt
    FieldList
    Field
    Expression
    Literal
    StringLiteral
    BooleanPrimary
    BasicExpression
    ByItem
    ByList
    TableRefs
    TableRef
    TableName
    JoinTable
    ExpressionList
    AggFuncExpr
    ListFuncExpr
    MathFuncExpr
    TextFuncExpr
    DateFuncExpr
    GeoFuncExpr
    StatFuncExpr
    LogicFuncExpr
    FinancialExpr

    CreateTableStmt
    DropTableStmt
    AlterTableStmt
    CreateIndexStmt
    DropIndexStmt
    RenameTableAction
    AddColumnAction
    DropColumnAction
    RenameColumnAction
    ColumnDef

%precedence empty
%left pipes
%left or
%left andand and
%left between
%left eq ge le neq neqSynonym '>' '<' is like ilike in has
%left exactly
%left '|'
%left '&'
%left rsh lsh
%left '-' '+'
%left '*' '/' '%'
%left '~' neg

%right not

%precedence '(' ')'
%precedence escape
%precedence ','

%start Start

%%
Start:
    StatementList

StatementList:
    Statement
    {
        myLex, ok := yylex.(*SQLLexer)
        if ok && myLex.p != nil{
            myLex.p.Result = []ast.Node{$1}
        }
    }
|   StatementList ';' Statement
    {
        if $3 != nil {
            myLex, ok := yylex.(*SQLLexer)
            if ok && myLex.p != nil{
                myLex.p.Result = append(myLex.p.Result, $3)
            }
        }
    }

Statement:
    /*empty*/
    {
        $$ = nil
    }
|   SelectStmt
|   ExplainStmt
|   InsertStmt
|   ReplaceStmt
|   UpdateStmt
|   DeleteStmt
|   BEGINStmt
|   COMMITStmt
|   CreateTableStmt
|   DropTableStmt
|   AlterTableStmt
|   CreateIndexStmt
|   DropIndexStmt

BEGINStmt:
    "BEGIN"
    {
    	$$=nil
    }

COMMITStmt:
    "COMMIT"
    {
    	$$=nil
    }

InsertStmt:
    "INSERT" "INTO" TableRef InsertClause
    {
        tbl,ok := $3.(*ast.TableRef)
        if !ok {
            yylex.Error("invalid table set")
            return -1
        }
        st := &ast.InsertStmt{
            Table: tbl,
            Insert: $4.(*ast.InsertClause),
            }
        $$ = st
    }

InsertClause:
    "VALUES" ValueGroup
    {
        insert := &ast.InsertClause{
                Values: $2.([]*ast.ValueList),
                }
        $$ = insert
    }
|   '(' ColumnList ')' "VALUES" ValueGroup
    {
        insert := &ast.InsertClause{
                Columns: $2.([]string),
                Values: $5.([]*ast.ValueList),
                }
        $$ = insert
    }

ReplaceStmt:
    "REPLACE" "INTO" TableRef ReplaceClause
    {
        tbl,ok := $3.(*ast.TableRef)
        if !ok {
            yylex.Error("invalid table set")
            return -1
        }
        st := &ast.InsertStmt{
            Table: tbl,
            Insert: $4.(*ast.InsertClause),
            Replace: true,
            }
        $$ = st
    }

ReplaceClause:
    "VALUES" ValueGroup
    {
        insert := &ast.InsertClause{
                Values: $2.([]*ast.ValueList),
                }
        $$ = insert
    }
|   '(' ColumnList ')' "VALUES" ValueGroup
    {
        insert := &ast.InsertClause{
                Columns: $2.([]string),
                Values: $5.([]*ast.ValueList),
                }
        $$ = insert
    }


UpdateStmt:
    UpdateStmtBasic WhereClause
    {
        st := $1.(*ast.UpdateStmt)
        if $2 != nil {
            st.Where = $2.(ast.ExprNode)
        }
        $$ = st
    }

UpdateStmtBasic:
    "UPDATE" TableRef "SET" SetClause
    {
        tbl,ok := $2.(*ast.TableRef)
        if !ok {
            yylex.Error("invalid table set")
            return -1
        }
        st := &ast.UpdateStmt{
            Table: tbl,
            Set: $4.(*ast.SetClause),
            }
        $$ = st
    }

SetClause:
    Identifier "="  Literal
    {
        columns := []string{$1}
        values := []ast.ExprNode{$3.(ast.ExprNode)}
        set := &ast.SetClause{
            Columns: columns,
            Values: values,
            }
        $$ = set
    }
|   Identifier "=" '-' floatLit
    {
        columns := []string{$1}
        value := &ast.ValueExpr{K: sqltypes.KindFloat64, V: -$4.(float64)}
        values := []ast.ExprNode{value}
        set := &ast.SetClause{
            Columns: columns,
            Values: values,
            }
        $$ = set
    }
|   Identifier "=" '-' intLit
    {
        columns := []string{$1}
        value := &ast.ValueExpr{K: sqltypes.KindFloat64, V: -$4.(int64)}
        values := []ast.ExprNode{value}
        set := &ast.SetClause{
            Columns: columns,
            Values: values,
            }
        $$ = set
    }
|   Identifier "=" '(' List ')'
    {
        columns := []string{$1}
        values := []ast.ExprNode{$4.(ast.ExprNode)}
        set := &ast.SetClause{
            Columns: columns,
            Values: values,
            }
        $$ = set
    }
|   Identifier "=" '[' List ']'
    {
        columns := []string{$1}
        values := []ast.ExprNode{$4.(ast.ExprNode)}
        set := &ast.SetClause{
            Columns: columns,
            Values: values,
            }
        $$ = set
    }
|   Identifier "=" ListFuncExpr
    {
        columns := []string{$1}
        values := []ast.ExprNode{$3.(ast.ExprNode)}
        set := &ast.SetClause{
            Columns: columns,
            Values: values,
            }
        $$ = set
    }
|   SetClause ',' Identifier "=" Literal
    {
        set := $1.(*ast.SetClause)
        set.Columns = append(set.Columns, $3)
        set.Values = append(set.Values, $5.(ast.ExprNode))
        $$ = set
    }
|   SetClause ',' Identifier "=" '(' List ')'
    {
        set := $1.(*ast.SetClause)
        set.Columns = append(set.Columns, $3)
        set.Values = append(set.Values, $6.(ast.ExprNode))
        $$ = set
    }
|   SetClause ',' Identifier "=" '[' List ']'
    {
        set := $1.(*ast.SetClause)
        set.Columns = append(set.Columns, $3)
        set.Values = append(set.Values, $6.(ast.ExprNode))
        $$ = set
    }
|   SetClause ',' Identifier "=" ListFuncExpr
    {
        set := $1.(*ast.SetClause)
        set.Columns = append(set.Columns, $3)
        set.Values = append(set.Values, $5.(ast.ExprNode))
        $$ = set
    }

DeleteStmt:
    DeleteStmtBasic WhereClause
    {
        st := $1.(*ast.DeleteStmt)
        if $2 != nil {
            st.Where = $2.(ast.ExprNode)
        }
        $$ = st
    }

DeleteStmtBasic:
    "DELETE" "FROM" TableRef
    {
        tbl,ok := $3.(*ast.TableRef)
        if !ok {
            yylex.Error("invalid table set")
            return -1
        }
        st := &ast.DeleteStmt{
            Table: tbl,
            }
        $$ = st
    }

ColumnList:
    Identifier
    {
        list := []string{$1}
        $$ = list
    }
|   ColumnList ',' Identifier
    {
        list := $1.([]string)
        list = append(list, $3)
        $$ = list
    }

ValueGroup:
    '(' ValueList ')'
    {
        list:=[]*ast.ValueList{$2.(*ast.ValueList)}
        $$ = list
    }
|   ValueGroup ',' '(' ValueList ')'
    {
        list:=$1.([]*ast.ValueList)
        list = append(list, $4.(*ast.ValueList))
        $$ = list
    }

ValueList:
    Literal
    {
        $$ = &ast.ValueList{Values: []*ast.ValueExpr{$1.(*ast.ValueExpr)}}
    }
|   '-' floatLit
    {
       value := &ast.ValueExpr{K: sqltypes.KindFloat64, V:-$2.(float64)}
       $$ = &ast.ValueList{Values: []*ast.ValueExpr{value}}
    }
|   '-' intLit
    {
       value := &ast.ValueExpr{K: sqltypes.KindFloat64, V:-$2.(int64)}
       $$ = &ast.ValueList{Values: []*ast.ValueExpr{value}}
    }
|   '(' List ')'
    {
        $$ = &ast.ValueList{Values: []*ast.ValueExpr{$2.(*ast.ValueExpr)}}
    }
|   '[' List ']'
    {
        $$ = &ast.ValueList{Values: []*ast.ValueExpr{$2.(*ast.ValueExpr)}}
    }
|   ValueList ',' Literal
    {
        list:=$1.(*ast.ValueList)
        list.Values = append(list.Values, $3.(*ast.ValueExpr))
        $$ = list
    }
|   ValueList ',' '-' floatLit
    {
        list:=$1.(*ast.ValueList)
        value := &ast.ValueExpr{K: sqltypes.KindFloat64, V: -$4.(float64)}
        list.Values = append(list.Values, value)
        $$ = list
    }
|   ValueList ',' '-' intLit
    {
        list:=$1.(*ast.ValueList)
        value := &ast.ValueExpr{K: sqltypes.KindFloat64, V: -$4.(int64)}
        list.Values = append(list.Values, value)
        $$ = list
    }
|   ValueList ',' '(' List ')'
    {
        list:=$1.(*ast.ValueList)
        list.Values = append(list.Values, $4.(*ast.ValueExpr))
        $$ = list
    }
|   ValueList ',' '[' List ']'
    {
        list:=$1.(*ast.ValueList)
        list.Values = append(list.Values, $4.(*ast.ValueExpr))
        $$ = list
    }

List:
    StringList
|   NumberList
    {
        v := $1.(*ast.ValueExpr)
        slice := v.V.(*sqltypes.SQLSlice)
        elements := slice.Elements
        isFloatList := false
        for _, e := range elements {
            if _, ok := e.(float64); ok {
                isFloatList = true
                break
            }
        }
        if isFloatList {
            slice.ElmtKind = sqltypes.KindFloat64
            for i, e := range elements {
                if v1, ok := e.(int64); ok {
                    slice.Elements[i] = float64(v1)
                }
            }
        }
        $$ = v
    }
|   BoolList

StringList:
    stringLit
    {
        v := []any{$1}
        slice := sqltypes.NewSQLSlice(sqltypes.KindString)
        slice.Elements = v
        $$ = &ast.ValueExpr{K: sqltypes.KindSlice, V: slice}
    }
|   StringList ',' stringLit
    {
        v := $1.(*ast.ValueExpr)
        slice := v.V.(*sqltypes.SQLSlice)
        slice.Elements = append(slice.Elements, $3)
        v.V = slice
        $$ = v
    }

NumberList:
    floatLit
    {
        v := []any{$1.(float64)}
        slice := sqltypes.NewSQLSlice(sqltypes.KindFloat64)
        slice.Elements = v
        $$ = &ast.ValueExpr{K: sqltypes.KindSlice, V: slice}
    }
|   '-' floatLit
    {
        v := []any{-$2.(float64)}
        slice := sqltypes.NewSQLSlice(sqltypes.KindFloat64)
        slice.Elements = v
        $$ = &ast.ValueExpr{K: sqltypes.KindSlice, V: slice}
    }
|   intLit
    {
        v := []any{$1.(int64)}
        slice := sqltypes.NewSQLSlice(sqltypes.KindInt)
        slice.Elements = v
        $$ = &ast.ValueExpr{K: sqltypes.KindSlice, V: slice}
    }
|   '-' intLit
    {
        v := []any{-$2.(int64)}
        slice := sqltypes.NewSQLSlice(sqltypes.KindInt)
        slice.Elements = v
        $$ = &ast.ValueExpr{K: sqltypes.KindSlice, V: slice}
    }
|   NumberList ',' floatLit
    {
        v := $1.(*ast.ValueExpr)
        slice := v.V.(*sqltypes.SQLSlice)
        slice.Elements = append(slice.Elements, $3.(float64))
        v.V = slice
        $$ = v
    }
|   NumberList ',' '-' floatLit
    {
        v := $1.(*ast.ValueExpr)
        slice := v.V.(*sqltypes.SQLSlice)
        slice.Elements = append(slice.Elements, -$4.(float64))
        v.V = slice
        $$ = v
    }
|   NumberList ',' intLit
    {
        v := $1.(*ast.ValueExpr)
        slice := v.V.(*sqltypes.SQLSlice)
        slice.Elements = append(slice.Elements, $3.(int64))
        v.V = slice
        $$ = v
    }
|   NumberList ',' '-' intLit
    {
        v := $1.(*ast.ValueExpr)
        slice := v.V.(*sqltypes.SQLSlice)
        slice.Elements = append(slice.Elements, -$4.(int64))
        v.V = slice
        $$ = v
    }

BoolList:
    trueKwd
    {
        v := []any{true}
        slice := sqltypes.NewSQLSlice(sqltypes.KindBool)
        slice.Elements = v
        $$ = &ast.ValueExpr{K: sqltypes.KindSlice, V: slice}
    }
|   falseKwd
    {
        v := []any{false}
        slice := sqltypes.NewSQLSlice(sqltypes.KindBool)
        slice.Elements = v
        $$ = &ast.ValueExpr{K: sqltypes.KindSlice, V: slice}
    }
|   BoolList ',' trueKwd
    {
        v := $1.(*ast.ValueExpr)
        slice := v.V.(*sqltypes.SQLSlice)
        slice.Elements = append(slice.Elements, true)
        v.V = slice
        $$ = v
    }
|   BoolList ',' falseKwd
    {
        v := $1.(*ast.ValueExpr)
        slice := v.V.(*sqltypes.SQLSlice)
        slice.Elements = append(slice.Elements, false)
        v.V = slice
        $$ = v
    }

ExplainStmt:
    "EXPLAIN" SelectStmt
    {
        $$ = &ast.ExplainStmt{Select: $2.(*ast.SelectStmt)}
    }

SelectStmt:
    SelectStmtBasic
|   SelectStmtBasic FromTableRefsClause WhereClause GroupByClause HavingClause OrderByClause LimitOption
    {
        st := $1.(*ast.SelectStmt)
        st.From = $2.(*ast.TableRefsClause)
        if $3 != nil {
            st.Where = $3.(ast.ExprNode)
        }
        if $4 != nil {
            st.GroupBy = $4.(*ast.GroupByClause)
        }
        if $5 != nil {
            st.Having = $5.(*ast.HavingClause)
        }
        if $6 != nil {
            st.OrderBy = $6.(*ast.OrderByClause)
        }
        if $7 != nil {
            st.Limit = $7.(*ast.Limit)
        }

        $$ = st
    }

SelectStmtBasic:
    "SELECT" SelectOpt FieldList
    {
        fields := &ast.FieldList{Fields: $3.(*ast.SelectFieldList).List}
        st := &ast.SelectStmt{
            SelectOpt: $2.(*ast.SelectOpt),
            Distinct: $2.(*ast.SelectOpt).Distinct,
            Fields: fields,
            }
        $$ = st
    }

SelectOpt:
    /* empty */
    {
        $$ = &ast.SelectOpt{Distinct: false}
    }
|   "DISTINCT"
    {
        $$ = &ast.SelectOpt{Distinct: true}
    }

FieldList:
    Field
    {
        field := $1.(*ast.SelectField)
        list := []*ast.SelectField{field}
        $$ = &ast.SelectFieldList{List: list}
    }
|   FieldList ',' Field
    {
        fl := $1.(*ast.SelectFieldList)
        list := fl.List
        newField := $3.(*ast.SelectField)
        fl.List = append(list, newField)
        $$ = fl
    }

Field:
    '*'
    {
        $$ = &ast.SelectField{WildCard:&ast.WildCardField{}}
    }
|   Identifier '.' '*'
    {
        wildCard := &ast.WildCardField{Table: $1}
        $$ = &ast.SelectField{WildCard: wildCard}
    }
|   Identifier '.' Identifier '.' '*'
    {
        wildCard := &ast.WildCardField{BaseID: $1, Table: $3}
        $$ = &ast.SelectField{WildCard: wildCard}
    }
|   Expression FieldAsName
    {
        $$ = &ast.SelectField{Expr: $1.(ast.ExprNode), AsName: $2}
    }

FieldAsName:
    {
        $$ = ""
    }
|   Identifier
    {
        $$ = $1
    }
|   "AS" Identifier
    {
        $$ = $2
    }

FromTableRefsClause:
    "FROM" TableRefs
    {
        $$ = &ast.TableRefsClause{Refs: $2.(*ast.TableRefs)}
    }

TableRefs:
    TableRef
    {
        item := []ast.ResultSet{$1.(ast.ResultSet)}
        $$ = &ast.TableRefs{List: item}
    }
|   TableRefs ',' TableRef
    {
        items := $1.(*ast.TableRefs)
        list := items.List
        item := $3.(ast.ResultSet)
        items.List = append(list, item)
        $$ = items
    }

TableRef:
    TableName
    {
        $$ = &ast.TableRef{Name: $1.(*ast.TableName)}
    }
|   TableName "AS" Identifier
    {
        $$ = &ast.TableRef{Name: $1.(*ast.TableName), AsName: $3}
    }
|   TableName Identifier
    {
        $$ = &ast.TableRef{Name: $1.(*ast.TableName), AsName: $2}
    }
|   JoinTable
    {
        $$ = $1
    }
|   '(' JoinTable ')'
    {
        $$ = $2
    }

TableName:
    Identifier
    {
        $$ = &ast.TableName{Name: $1}
    }
|   Identifier '.' Identifier
    {
        $$ = &ast.TableName{Schema: $1, Name: $3}
    }

JoinTable:
    TableRef "LEFT" "JOIN" TableRef "ON" Expression
    {
        $$ = &ast.JoinTable{Type: ast.LeftJoin, Left: $1.(ast.ResultSet), Right: $4.(ast.ResultSet), On: $6.(ast.ExprNode)}
    }
|   TableRef "INNER" "JOIN" TableRef "ON" Expression
    {
        $$ = &ast.JoinTable{Type: ast.InnerJoin, Left: $1.(ast.ResultSet), Right: $4.(ast.ResultSet), On: $6.(ast.ExprNode)}
    }
|   TableRef "JOIN" TableRef "ON" Expression
    {
        $$ = &ast.JoinTable{Type: ast.InnerJoin, Left: $1.(ast.ResultSet), Right: $3.(ast.ResultSet), On: $5.(ast.ExprNode)}
    }

WhereClause:
    /* empty */
    {
        $$ = nil
    }
|   "WHERE" Expression
    {
        $$ = $2
    }

GroupByClause:
    /* empty */
    {
        $$ = nil
    }
|   "GROUP" "BY" ByList
    {
        $$ = &ast.GroupByClause{Items: $3.(*ast.ByList)}
    }

OrderByClause:
    /* empty */
    {
        $$ = nil
    }
|   "ORDER" "BY" ByList
    {
        $$ = &ast.OrderByClause{Items: $3.(*ast.ByList)}
    }

ByList:
    ByItem
    {
        item := []*ast.ByItem{$1.(*ast.ByItem)}
        $$ = &ast.ByList{List: item}
    }
|   ByList ',' ByItem
    {
        items := $1.(*ast.ByList)
        list := items.List
        item := $3.(*ast.ByItem)
        items.List = append(list, item)
        $$ = items
    }

ByItem:
    Expression
    {
        $$ = &ast.ByItem{Expr: $1.(ast.ExprNode), NullOrder: true}
    }
|   Expression Order
    {
        $$ = &ast.ByItem{Expr: $1.(ast.ExprNode), Desc: $2.(bool)}
    }

Order:
    "ASC"
    {
        $$ = false
    }
|   "DESC"
    {
        $$ = true
    }

HavingClause:
    /* empty */
    {
        $$ = nil
    }
|   "HAVING" Expression
    {
        $$ = &ast.HavingClause{Expr: $2.(ast.ExprNode)}
    }

LimitOption:
    /* empty */
    {
        $$ = nil
    }
|   "LIMIT" intLit
    {
        $$ = &ast.Limit{Count: $2.(int64)}
    }
|	"LIMIT" intLit ',' intLit
    {
        $$ = &ast.Limit{Offset: $2.(int64), Count: $4.(int64)}
    }
|	"LIMIT" intLit "OFFSET" intLit
    {
        $$ = &ast.Limit{Offset: $4.(int64), Count: $2.(int64)}
    }

Expression:
    Expression "AND" Expression
    {
        if expr, ok := $1.(*ast.BoolExpr); ok && expr.BoolOp == ast.AndExprType {
            expr.Args = append(expr.Args, $3.(ast.ExprNode))
            $$ = $1
        } else {
            $$ = &ast.BoolExpr{BoolOp: ast.AndExprType, Args: []ast.ExprNode{$1.(ast.ExprNode), $3.(ast.ExprNode)}}
        }
    }
|   Expression "OR" Expression
    {
        if expr, ok := $1.(*ast.BoolExpr); ok && expr.BoolOp == ast.OrExprType {
            expr.Args = append(expr.Args, $3.(ast.ExprNode))
            $$ = $1
        } else {
            $$ = &ast.BoolExpr{BoolOp: ast.OrExprType, Args: []ast.ExprNode{$1.(ast.ExprNode), $3.(ast.ExprNode)}}
        }
    }
|   BooleanPrimary IsOrNot trueKwd %prec is
    {
        $$ = &ast.IsTruthExpr{Expr: $1.(ast.ExprNode), Not: !$2.(bool), True: true}
    }
|   BooleanPrimary IsOrNot falseKwd %prec is
    {
        $$ = &ast.IsTruthExpr{Expr: $1.(ast.ExprNode), Not: !$2.(bool), True: false}
    }
|   BooleanPrimary

BooleanPrimary:
    BooleanPrimary CompareOp BasicExpression %prec eq
    {
        $$ = &ast.BinaryOpExpr{Op: $2.(ast.OpCode), L: $1.(ast.ExprNode), R: $3.(ast.ExprNode)}
    }
|   BooleanPrimary IsOrNot "NULL" %prec is
    {
        $$ = &ast.IsNullExpr{Expr: $1.(ast.ExprNode), Not: !$2.(bool)}
    }
|   BooleanPrimary "IS" "EXACTLY" '(' ExpressionList ')' %prec is
    {
        $$ = &ast.ExtendedSliceExpr{Expr: $1.(ast.ExprNode), List: $5.(*ast.ExprList), Condition: "isExactly"}
    }
|   BasicExpression

BasicExpression:
    Literal
|   Identifier
    {
        $$ = &ast.ColumnNameExpr{Name: $1}
    }
|   Identifier '.' Identifier
    {
        $$ = &ast.ColumnNameExpr{Table: $1, Name: $3}
    }
|   Identifier '.' Identifier '.' Identifier
    {
        $$ = &ast.ColumnNameExpr{BaseID: $1, Table: $3, Name: $5}
    }
|   BasicExpression '*' BasicExpression %prec '*'
    {
        $$ = &ast.BinaryOpExpr{Op: ast.Mul, L: $1.(ast.ExprNode), R: $3.(ast.ExprNode)}
    }
|   BasicExpression '/' BasicExpression %prec '/'
    {
        $$ = &ast.BinaryOpExpr{Op: ast.Div, L: $1.(ast.ExprNode), R: $3.(ast.ExprNode)}
    }
|   BasicExpression '%' BasicExpression %prec '%'
    {
        $$ = &ast.BinaryOpExpr{Op: ast.Mod, L: $1.(ast.ExprNode), R: $3.(ast.ExprNode)}
    }
|   BasicExpression '+' BasicExpression %prec '+'
    {
        $$ = &ast.BinaryOpExpr{Op: ast.Plus, L: $1.(ast.ExprNode), R: $3.(ast.ExprNode)}
    }
|   BasicExpression '-' BasicExpression %prec '-'
    {
        $$ = &ast.BinaryOpExpr{Op: ast.Minus, L: $1.(ast.ExprNode), R: $3.(ast.ExprNode)}
    }
|   BasicExpression "<<" BasicExpression %prec lsh
    {
        $$ = &ast.BinaryOpExpr{Op: ast.LeftShift, L: $1.(ast.ExprNode), R: $3.(ast.ExprNode)}
    }
|   BasicExpression ">>" BasicExpression %prec rsh
    {
        $$ = &ast.BinaryOpExpr{Op: ast.RightShift, L: $1.(ast.ExprNode), R: $3.(ast.ExprNode)}
    }
|   BasicExpression '&' BasicExpression %prec '&'
    {
        $$ = &ast.BinaryOpExpr{Op: ast.And, L: $1.(ast.ExprNode), R: $3.(ast.ExprNode)}
    }
|   BasicExpression '|' BasicExpression %prec '|'
    {
        $$ = &ast.BinaryOpExpr{Op: ast.Or, L: $1.(ast.ExprNode), R: $3.(ast.ExprNode)}
    }
|   BasicExpression LikeOp BasicExpression LikeEscapeOpt
    {
        escape := $4
        if len(escape) > 1 {
            yylex.Error("invalid escape arguments")
            return -1
        } else if len(escape) == 0 {
            escape = "\\"
        }
        $$ = &ast.PatternLikeExpr{
            Expr:      $1.(ast.ExprNode),
            Pattern:   $3.(ast.ExprNode),
            Not:       !$2.(bool),
            MatchCase: true,
            Escape:    escape[0],
        }
    }
|   BasicExpression ILikeOp BasicExpression LikeEscapeOpt
    {
        escape := $4
        if len(escape) > 1 {
            yylex.Error("invalid escape arguments")
            return -1
        } else if len(escape) == 0 {
            escape = "\\"
        }
        $$ = &ast.PatternLikeExpr{
            Expr:      $1.(ast.ExprNode),
            Pattern:   $3.(ast.ExprNode),
            Not:       !$2.(bool),
            MatchCase: false,
            Escape:    escape[0],
        }
    }
|   BasicExpression InOrNot '(' ExpressionList ')'
    {
        $$ = &ast.PatternInExpr{Expr: $1.(ast.ExprNode), Not: !$2.(bool), List: $4.(*ast.ExprList)}
    }
|   BasicExpression InOrNot Identifier
    {
        column := &ast.ColumnNameExpr{Name: $3}
        $$ = &ast.PatternInExpr{Expr: $1.(ast.ExprNode), Not: !$2.(bool), ListColumn: column}
    }
|   BasicExpression InOrNot Identifier '.' Identifier
    {
        column := &ast.ColumnNameExpr{Table: $3, Name: $5}
        $$ = &ast.PatternInExpr{Expr: $1.(ast.ExprNode), Not: !$2.(bool), ListColumn: column}
    }
|   BasicExpression InOrNot Identifier '.' Identifier '.' Identifier
    {
        column := &ast.ColumnNameExpr{BaseID: $3, Table: $5, Name: $7}
        $$ = &ast.PatternInExpr{Expr: $1.(ast.ExprNode), Not: !$2.(bool), ListColumn: column}
    }
|   BasicExpression "HAS" "ANY" "OF" '(' ExpressionList ')'
    {
        $$ = &ast.ExtendedSliceExpr{Expr: $1.(ast.ExprNode), List: $6.(*ast.ExprList), Condition: "hasAnyOf"}
    }
|   BasicExpression "HAS" "ALL" "OF" '(' ExpressionList ')'
    {
        $$ = &ast.ExtendedSliceExpr{Expr: $1.(ast.ExprNode), List: $6.(*ast.ExprList), Condition: "hasAllOf"}
    }
|   BasicExpression "HAS" "NONE" "OF" '(' ExpressionList ')'
    {
        $$ = &ast.ExtendedSliceExpr{Expr: $1.(ast.ExprNode), List: $6.(*ast.ExprList), Condition: "hasNoneOf"}
    }
|   BasicExpression BetweenOrNot BasicExpression "AND" BasicExpression
    {
        $$ = &ast.BetweenExpr{Expr: $1.(ast.ExprNode), L: $3.(ast.ExprNode), R: $5.(ast.ExprNode), Not: !$2.(bool)}
    }
|   '+' BasicExpression %prec neg
    {
        $$ = &ast.UnaryOpExpr{Op: ast.Plus, V: $2.(ast.ExprNode)}
    }
|   '-' BasicExpression %prec neg
    {
        $$ = &ast.UnaryOpExpr{Op: ast.Minus, V: $2.(ast.ExprNode)}
    }
|   '~' BasicExpression %prec neg
    {
        $$ = &ast.UnaryOpExpr{Op: ast.BitNeg, V: $2.(ast.ExprNode)}
    }
|   '!' BasicExpression %prec neg
    {
        $$ = &ast.BoolExpr{BoolOp: ast.NotExprType, Args: []ast.ExprNode{$2.(ast.ExprNode)}}
    }
|   "NOT" BasicExpression %prec neg
    {
        $$ = &ast.BoolExpr{BoolOp: ast.NotExprType, Args: []ast.ExprNode{$2.(ast.ExprNode)}}
    }
|   '(' Expression ')'
    {
        expr := $2.(ast.ExprNode)
        $$ = &ast.ParenthesesExpr{Expr: expr}
    }
|   '[' List ']'
    {
        $$ = $2.(ast.ExprNode)
    }
|   AggFuncExpr
|   ListFuncExpr
|   MathFuncExpr
|   TextFuncExpr
|   DateFuncExpr
|   GeoFuncExpr
|   StatFuncExpr
|   LogicFuncExpr
|   FinancialExpr

MathFuncExpr:
    abs '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "ABS(" + $3 + ")"}
    }
|   add '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "ADD(" + $3 + ")"}
    }
|   ceiling '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "CEILING(" + $3 + ")"}
    }
|   divide '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "DIVIDE(" + $3 + ")"}
    }
|   equal '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "EQUAL(" + $3 + ")"}
    }
|   even '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "EVEN(" + $3 + ")"}
    }
|   exp '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "EXP(" + $3 + ")"}
    }
|   floor '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "FLOOR(" + $3 + ")"}
    }
|   greater '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "GREATER(" + $3 + ")"}
    }
|   greatereq '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "GREATEREQ(" + $3 + ")"}
    }
|   intKwd '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "INT(" + $3 + ")"}
    }
|   lessthan '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "LESSTHAN(" + $3 + ")"}
    }
|   lessthaneq '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "LESSTHANEQ(" + $3 + ")"}
    }
|   lg '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "LG(" + $3 + ")"}
    }
|   ln '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "LN(" + $3 + ")"}
    }
|   log '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "LOG(" + $3 + ")"}
    }
|   mod '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "MOD(" + $3 + ")"}
    }
|   multiply '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "MULTIPLY(" + $3 + ")"}
    }
|   odd '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "ODD(" + $3 + ")"}
    }
|   power '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "POWER(" + $3 + ")"}
    }
|   round '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "ROUND(" + $3 + ")"}
    }
|   rounddown '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "ROUNDDOWN(" + $3 + ")"}
    }
|   roundup '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "ROUNDUP(" + $3 + ")"}
    }
|   sign '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "SIGN(" + $3 + ")"}
    }
|   sqrt '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "SQRT(" + $3 + ")"}
    }
|   subtract '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "SUBTRACT(" + $3 + ")"}
    }
|   unequal '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "UNEQUAL(" + $3 + ")"}
    }

TextFuncExpr:
    concatenate '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "CONCATENATE(" + $3 + ")"}
    }
|   exact '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "EXACT(" + $3 + ")"}
    }
|   find '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "FIND(" + $3 + ")"}
    }
|   lenKwd '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "LEN(" + $3 + ")"}
    }
|   left '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "LEFT(" + $3 + ")"}
    }
|   lower '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "LOWER(" + $3 + ")"}
    }
|   mid '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "MID(" + $3 + ")"}
    }
|   replace '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "REPLACE(" + $3 + ")"}
    }
|   rept '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "REPT(" + $3 + ")"}
    }
|   right '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "RIGHT(" + $3 + ")"}
    }
|   search '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "SEARCH(" + $3 + ")"}
    }
|   substitute '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "SUBSTITUTE(" + $3 + ")"}
    }
|   t '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "T(" + $3 + ")"}
    }
|   text '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "TEXT(" + $3 + ")"}
    }
|   trim '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "TRIM(" + $3 + ")"}
    }
|   upper '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "UPPER(" + $3 + ")"}
    }
|   value '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "VALUE(" + $3 + ")"}
    }
|   rowid '(' ')'
    {
        $$ = &ast.FormulaExpr{V:"ROWID()"}
    }

DateFuncExpr:
    date '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "DATE(" + $3 + ")"}
    }
|   dateadd '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "DATEADD(" + $3 + ")"}
    }
|   datedif '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "DATEDIF(" + $3 + ")"}
    }
|   day '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "DAY(" + $3 + ")"}
    }
|   days '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "DAYS(" + $3 + ")"}
    }
|   eomonth '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "EOMONTH(" + $3 + ")"}
    }
|   hour '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "HOUR(" + $3 + ")"}
    }
|   hours '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "HOURS(" + $3 + ")"}
    }
|   minute '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "MINUTE(" + $3 + ")"}
    }
|   month '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "MONTH(" + $3 + ")"}
    }
|   months '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "MONTHS(" + $3 + ")"}
    }
|   networkdays '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "NETWORKDAYS(" + $3 + ")"}
    }
|   now '(' ')'
    {
        $$ = &ast.FormulaExpr{V: "NOW()"}
    }
|   second '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "SECOND(" + $3 + ")"}
    }
|   today '(' ')'
    {
        $$ = &ast.FormulaExpr{V: "TODAY()"}
    }
|   weekday '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "WEEKDAY(" + $3 + ")"}
    }
|   weeknum '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "WEEKNUM(" + $3 + ")"}
    }
|   year '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "YEAR(" + $3 + ")"}
    }
|   startofweek '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "STARTOFWEEK(" + $3 + ")"}
    }
|   quarter '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "QUARTER(" + $3 + ")"}
    }
|   isodate '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "ISODATE(" + $3 + ")"}
    }
|   isomonth '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "ISOMONTH(" + $3 + ")"}
    }

GeoFuncExpr:
    province '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "PROVINCE(" + $3 + ")"}
    }
|   city '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "CITY(" + $3 + ")"}
    }
|   district '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "DISTRICT(" + $3 + ")"}
    }
|   country '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "COUNTRY(" + $3 + ")"}
    }
|   displaygeo '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "DISPLAYGEO(" + $3 + ")"}
    }

StatFuncExpr:
    average '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "AVERAGE(" + $3 + ")"}
    }
|   counta '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "COUNTA(" + $3 + ")"}
    }
|   countall '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "COUNTALL(" + $3 + ")"}
    }
|   countblank '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "COUNTBLANK(" + $3 + ")"}
    }
|   countItems '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "COUNTITEMS(" + $3 + ")"}
    }

LogicFuncExpr:
    andKwd '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "AND(" + $3 + ")"}
    }
|   falseKwd2 '(' ')'
    {
        $$ = &ast.FormulaExpr{V: "FALSE()"}
    }
|   notKwd '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "NOT(" + $3 + ")"}
    }
|   orKwd '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "OR(" + $3 + ")"}
    }
|   trueKwd2 '(' ')'
    {
        $$ = &ast.FormulaExpr{V: "TRUE()"}
    }
|   ifKwd '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "IF(" + $3 + ")"}
    }
|   ifs '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "IFS(" + $3 + ")"}
    }
|   xor '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "XOR(" + $3 + ")"}
    }
|   switchKwd '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "SWITCH(" + $3 + ")"}
    }
|   isempty '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "ISEMPTY(" + $3 + ")"}
    }

FinancialExpr:
    cny '(' formulaString ')'
    {
        $$ = &ast.FormulaExpr{V: "CNY(" + $3 + ")"}
    }

AggFuncExpr:
    builtinListAgg '(' Expression ')'
    {
        $$ = &ast.AggListFuncExpr{Expr:$3.(ast.ExprNode)}
    }
|
    builtinMax '(' DistinctKwd Expression ')'
    {
        $$ = &ast.AggMaxFuncExpr{Expr:$4.(ast.ExprNode), Distinct: $3.(bool)}
    }
|   builtinMin '(' DistinctKwd Expression ')'
    {
        $$ = &ast.AggMinFuncExpr{Expr:$4.(ast.ExprNode), Distinct:$3.(bool)}
    }
|   builtinCount '(' Expression ')'
    {
        $$ = &ast.AggCountFuncExpr{Expr:$3.(ast.ExprNode)}
    }
|   builtinCount '(' "DISTINCT" ExpressionList ')'
    {
        $$ = &ast.AggCountFuncExpr{List:$4.(*ast.ExprList), Distinct:true}
    }
|   builtinCount '(' '*' ')'
    {
        $$ = &ast.AggCountFuncExpr{WildCard:true}
    }
|   builtinSum '(' DistinctKwd Expression ')'
    {
        $$ = &ast.AggSumFuncExpr{Expr:$4.(ast.ExprNode), Distinct:$3.(bool)}
    }
|   builtinAverage '(' DistinctKwd Expression ')'
    {
        $$ = &ast.AggAvgFuncExpr{Expr:$4.(ast.ExprNode), Distinct:$3.(bool)}
    }

ListFuncName:
    builtinArrayAppend
    {
        $$ = "ARRAY_APPEND"
    }
|   builtinArrayPrepend
    {
        $$ = "ARRAY_PREPEND"
    }
|   builtinArrayCat
    {
        $$ = "ARRAY_CAT"
    }
|   builtinArrayRemove
    {
        $$ = "ARRAY_REMOVE"
    }
|   builtinArrayReplace
    {
        $$ = "ARRAY_REPLACE"
    }
|   builtinCardinality
    {
        $$ = "CARDINALITY"
    }
|   builtinArrayPosition
    {
        $$ = "ARRAY_POSITION"
    }
|   builtinArrayToString
    {
        $$ = "ARRAY_TO_STRING"
    }
|   builtinStringToArray
    {
        $$ = "STRING_TO_ARRAY"
    }

ListFuncExpr:
    ListFuncName '(' ExpressionList ')'
    {
        $$ = &ast.ListFuncExpr{Name: $1, Args: $3.(*ast.ExprList).List}
    }

DistinctKwd:
    /* empty */
    {
        $$ = false
    }
|   "DISTINCT"
    {
        $$ = true
    }

ExpressionList:
    Expression
    {
        expr := []ast.ExprNode{$1.(ast.ExprNode)}
        $$ = &ast.ExprList{List: expr}
    }
|   ExpressionList ',' Expression
    {
        exprList := $1.(*ast.ExprList)
        list := exprList.List
        exprList.List = append(list, $3.(ast.ExprNode))
        $$ = exprList
    }

Literal:
    floatLit
    {
        $$ = &ast.ValueExpr{K: sqltypes.KindFloat64, V: $1}
    }
|   intLit
    {
        $$ = &ast.ValueExpr{K: sqltypes.KindInt, V: $1}
    }
|   StringLiteral
|   trueKwd
    {
        $$ = &ast.ValueExpr{K: sqltypes.KindBool, V: true}
    }
|   falseKwd
    {
        $$ = &ast.ValueExpr{K: sqltypes.KindBool, V: false}
    }
|   null
    {
        $$ = &ast.ValueExpr{K: sqltypes.KindNULL, V: nil}
    }
|   parameter
    {
        $$ = &ast.ValueExpr{Paramed: true}
    }

StringLiteral:
    stringLit
    {
        $$ = &ast.ValueExpr{K: sqltypes.KindString, V: $1}
    }
|   StringLiteral stringLit
    {
        expr := $1.(*ast.ValueExpr)
        str := expr.V.(string)
        $$ = &ast.ValueExpr{K: sqltypes.KindString, V: str + $2}
    }

Identifier:
    identifier

CompareOp:
    ">="
    {
        $$ = ast.GE
    }
|   '>'
    {
        $$ = ast.GT
    }
|   "<="
    {
        $$ = ast.LE
    }
|   '<'
    {
        $$ = ast.LT
    }
|   "!="
    {
        $$ = ast.NE
    }
|   "<>"
    {
        $$ = ast.NE
    }
|   "="
    {
        $$ = ast.EQ
    }

LikeOp:
    "LIKE"
    {
        $$ = true
    }
|   "NOT" "LIKE"
    {
        $$ = false
    }

ILikeOp:
   "ILIKE"
    {
        $$ = true
    }
|   "NOT" "ILIKE"
    {
        $$ = false
    }

IsOrNot:
    "IS"
    {
        $$ = true
    }
|   "IS" "NOT"
    {
        $$ = false
    }

LikeEscapeOpt:
    %prec empty
    {
        $$ = "\\"
    }
|   "ESCAPE" stringLit
    {
        $$ = $2
    }

BetweenOrNot:
    "BETWEEN"
    {
        $$ = true
    }
|   "NOT" "BETWEEN"
    {
        $$ = false
    }

InOrNot:
    "IN"
    {
        $$ = true
    }
|   "NOT" "IN"
    {
        $$ = false
    }

CreateTableStmt:
    "CREATE" "TABLE" TableName ColumnDefListOpt
    {
        $$ = &ast.CreateTableStmt{
            Table:   $3.(*ast.TableName),
            Columns: $4.([]*ast.ColumnDef),
        }
    }
|   "CREATE" "TABLE" DDLIfNotExists TableName ColumnDefListOpt
    {
        $$ = &ast.CreateTableStmt{
            IfNotExists: true,
            Table:       $4.(*ast.TableName),
            Columns:     $5.([]*ast.ColumnDef),
        }
    }

DDLIfNotExists:
    "IF" "NOT" "EXISTS"

DDLIfExists:
    "IF" "EXISTS"

ColumnDefListOpt:
    /* empty */
    {
        $$ = []*ast.ColumnDef{}
    }
|   '(' ColumnDefList ')'
    {
        $$ = $2.([]*ast.ColumnDef)
    }

ColumnDefList:
    ColumnDef
    {
        $$ = []*ast.ColumnDef{$1.(*ast.ColumnDef)}
    }
|   ColumnDefList ',' ColumnDef
    {
        $$ = append($1.([]*ast.ColumnDef), $3.(*ast.ColumnDef))
    }

ColumnDef:
    Identifier DataType ColumnConstraintList
    {
        $$ = &ast.ColumnDef{Name: $1, DataType: $2}
    }

ColumnConstraintList:
    /* empty */
|   ColumnConstraintList ColumnConstraint

ColumnConstraint:
    "NOT" "NULL"
    {
        yylex.Error("NOT NULL constraint is not supported")
        return -1
    }
|   "PRIMARY" "KEY"
    {
        yylex.Error("PRIMARY KEY constraint is not supported")
        return -1
    }
|   "DEFAULT" Literal
    {
        yylex.Error("DEFAULT constraint is not supported")
        return -1
    }
|   "DEFAULT" Identifier
    {
        yylex.Error("DEFAULT constraint is not supported")
        return -1
    }

DataType:
    Identifier
    {
        $$ = $1
    }
|   Identifier '(' intLit ')'
    {
        $$ = $1
    }
|   SQLDataType
    {
        $$ = $1
    }
|   "VARCHAR" '(' intLit ')'
    {
        $$ = $1
    }
|   "CHAR" '(' intLit ')'
    {
        $$ = $1
    }
|   "DOUBLE" "PRECISION"
    {
        $$ = "double precision"
    }

SQLDataType:
    "TEXT"
|   "VARCHAR"
|   "CHAR"
|   "INTEGER"
|   "INT"
|   "BIGINT"
|   "SMALLINT"
|   "INT2"
|   "INT4"
|   "INT8"
|   "INT64"
|   "REAL"
|   "FLOAT4"
|   "FLOAT8"
|   "FLOAT32"
|   "FLOAT64"
|   "DOUBLE"
|   "BOOLEAN"
|   "BOOL"
|   "DATE"
|   "TIMESTAMP"
|   "TIMESTAMPTZ"
|   "DATETIME"

DropTableStmt:
    "DROP" "TABLE" TableName
    {
        $$ = &ast.DropTableStmt{Table: $3.(*ast.TableName)}
    }
|   "DROP" "TABLE" DDLIfExists TableName
    {
        $$ = &ast.DropTableStmt{IfExists: true, Table: $4.(*ast.TableName)}
    }

AlterTableStmt:
    "ALTER" "TABLE" TableName RenameTableAction
    {
        $$ = &ast.AlterTableStmt{Table: $3.(*ast.TableName), Action: $4.(ast.AlterTableAction)}
    }
|   "ALTER" "TABLE" TableName AddColumnAction
    {
        $$ = &ast.AlterTableStmt{Table: $3.(*ast.TableName), Action: $4.(ast.AlterTableAction)}
    }
|   "ALTER" "TABLE" TableName DropColumnAction
    {
        $$ = &ast.AlterTableStmt{Table: $3.(*ast.TableName), Action: $4.(ast.AlterTableAction)}
    }
|   "ALTER" "TABLE" TableName RenameColumnAction
    {
        $$ = &ast.AlterTableStmt{Table: $3.(*ast.TableName), Action: $4.(ast.AlterTableAction)}
    }

RenameTableAction:
    "RENAME" "TO" TableName
    {
        $$ = &ast.RenameTableAction{NewName: $3.(*ast.TableName)}
    }

AddColumnAction:
    "ADD" "COLUMN" Identifier DataType
    {
        $$ = &ast.AddColumnAction{
            Column: &ast.ColumnDef{Name: $3, DataType: $4},
        }
    }
|   "ADD" "COLUMN" DDLIfNotExists Identifier DataType
    {
        $$ = &ast.AddColumnAction{
            IfNotExists: true,
            Column:      &ast.ColumnDef{Name: $4, DataType: $5},
        }
    }

DropColumnAction:
    "DROP" "COLUMN" Identifier
    {
        $$ = &ast.DropColumnAction{ColumnName: $3}
    }
|   "DROP" "COLUMN" DDLIfExists Identifier
    {
        $$ = &ast.DropColumnAction{IfExists: true, ColumnName: $4}
    }

RenameColumnAction:
    "RENAME" "COLUMN" Identifier "TO" Identifier
    {
        $$ = &ast.RenameColumnAction{OldName: $3, NewName: $5}
    }

CreateIndexStmt:
    "CREATE" DDLUniqueOpt "INDEX" Identifier "ON" TableName '(' ColumnList ')'
    {
        $$ = &ast.CreateIndexStmt{
            Unique:      $2.(bool),
            IndexName:   $4,
            Table:       $6.(*ast.TableName),
            Columns:     $8.([]string),
        }
    }
|   "CREATE" DDLUniqueOpt "INDEX" DDLIfNotExists Identifier "ON" TableName '(' ColumnList ')'
    {
        $$ = &ast.CreateIndexStmt{
            Unique:      $2.(bool),
            IfNotExists: true,
            IndexName:   $5,
            Table:       $7.(*ast.TableName),
            Columns:     $9.([]string),
        }
    }

DDLUniqueOpt:
    /* empty */
    {
        $$ = false
    }
|   "UNIQUE"
    {
        $$ = true
    }

DropIndexStmt:
    "DROP" "INDEX" DDLIndexNameOrID
    {
        $$ = &ast.DropIndexStmt{IndexName: $3}
    }
|   "DROP" "INDEX" DDLIfExists DDLIndexNameOrID
    {
        $$ = &ast.DropIndexStmt{IfExists: true, IndexName: $4}
    }

DDLIndexNameOrID:
    Identifier
    {
        $$ = $1
    }
|   StringLiteral
    {
        $$ = $1.(*ast.ValueExpr).V.(string)
    }

%%
