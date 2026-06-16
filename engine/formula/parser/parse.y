%{
package parser
import (
    "fmt"
    "math"

    "github.com/seafileltd/sea-db/engine/sqltypes"
)
%}
%union {
// for terminal identifiers
ident string
// for literal values (strings, numbers)
literal interface{}
// for non-terminal nodes in ast
node ExprNode
}

%token <ident>
    invalid
    pi "PI"
    e "E"
    identifier "identifier"
    quotedIdentifier "quotedIdentifier"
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
    sum "SUM"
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
    autonumber "AUTONUMBER"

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
    isoweeknum "ISOWEEKNUM"

    province "PROVINCE"
    city "CITY"
    district "DISTRICT"
    country "COUNTRY"
    displaygeo "DISPLAYGEO"

    average "AVERAGE"
    count "COUNT"
    counta "COUNTA"
    countall "COUNTALL"
    countblank "COUNTBLANK"
    countItems "COUNTITEMS"
    max "MAX"
    min "MIN"
    large "LARGE"
    small "SMALL"

    not "NOT"
    isExactly "ISEXACTLY"

    hasAnyOf "HASANYOF"
    hasAllOf "HASALLOF"
    hasNoneOf "HASNONEOF"
    like "LIKE"
    notLike "NOTLIKE"
    ilike "ILIKE"
    notILike "NOTILIKE"
    escape "ESCAPE"

    isAnyOf "ISANYOF"
    isNoneOf "ISNONEOF"

    and "AND"
    ifKwd "IF"
    ifs "IFS"
    or "OR"
    xor "XOR"
    switchKwd "switch"
    isempty "isempty"
    iserror "iserror"

    cny "CNY"

    eq "="
    ge ">="
    le "<="
    neq "!="
    neqSynonym "<>"
    stringLit

%token <literal>
    intLit
    floatLit
    trueKwd "TRUE"
    falseKwd "FALSE"
    parameter "?"

%type <ident>
    Identifier
    LikeEscapeOpt

%type <literal>
    LikeOp
    ILikeOp
    CompareOp
    ExpressionList

%type <node>
    Expression
    Literal
    StringLiteral
    MathFunc
    TextFunc
    DateFunc
    GeoFunc
    StatFunc
    LogicFunc
    FinancialFunc

%precedence empty
%left eq
%left ge le neq neqSynonym not
%left '>' '<'
%left '-' '+'
%left '*' '/'
%left '^'
%left '&'
%left '%'
%left neg

%precedence '(' ')'
%precedence ','

%start Start

%%
Start:
    Expression
    {
        if p != nil {
            p.Result = $1
        }
    }

Expression:
    Literal
|   pi
    {
        $$ = &ValueExpr{K: sqltypes.KindFloat64, V: math.Pi}
    }
|   e
    {
        $$ = &ValueExpr{K: sqltypes.KindFloat64, V: math.E}
    }
|   Identifier
    {
        $$=&SQLColumnExpr{Name:$1}
    }
|   Identifier '.' Identifier
    {
        $$=&SQLColumnExpr{TableName: $1, Name: $3}
    }
|   Identifier '.' Identifier '.' Identifier
    {
        $$=&SQLColumnExpr{BaseID:$1, TableName: $3, Name: $5}
    }
|   '{' Identifier '}'
    {
        $$=&ColumnNameExpr{Name:$2}
    }
|   '(' Expression ')'
    {
        $$ = $2
    }
|   Expression CompareOp Expression %prec eq
    {
        $$ = &BinaryOpExpr{Op: $2.(OpCode), L: $1.(ExprNode), R: $3.(ExprNode)}
    }
|   Expression '*' Expression %prec '*'
    {
        $$ = &BinaryOpExpr{Op: Mul, L: $1.(ExprNode), R: $3.(ExprNode)}
    }
|   Expression '/' Expression %prec '/'
    {
        $$ = &BinaryOpExpr{Op: Div, L: $1.(ExprNode), R: $3.(ExprNode)}
    }
|   Expression '%' Expression %prec '%'
    {
        $$ = &BinaryOpExpr{Op: Mod, L: $1.(ExprNode), R: $3.(ExprNode)}
    }
|   Expression '+' Expression %prec '+'
    {
        $$ = &BinaryOpExpr{Op: Plus, L: $1.(ExprNode), R: $3.(ExprNode)}
    }
|   Expression '-' Expression %prec '-'
    {
        $$ = &BinaryOpExpr{Op: Minus, L: $1.(ExprNode), R: $3.(ExprNode)}
    }
|   Expression '&' Expression %prec '&'
    {
        $$ = &BinaryOpExpr{Op: And, L: $1.(ExprNode), R: $3.(ExprNode)}
    }
|   Expression '^' Expression %prec '^'
    {
        $$ = &BinaryOpExpr{Op: Power, L: $1.(ExprNode), R: $3.(ExprNode)}
    }
|   '+' Expression %prec neg
    {
        $$ = &UnaryOpExpr{Op: Plus, V: $2.(ExprNode)}
    }
|   '-' Expression %prec neg
    {
        $$ = &UnaryOpExpr{Op: Minus, V: $2.(ExprNode)}
    }
|   MathFunc
|   TextFunc
|   DateFunc
|   GeoFunc
|   StatFunc
|   LogicFunc
|   FinancialFunc

MathFunc:
    abs '(' Expression ')'
    {
        $$ = &AbsExpr{V: $3.(ExprNode)}
    }
|   add '(' Expression ',' Expression ')'
    {
        $$ = &AddExpr{V1: $3.(ExprNode), V2: $5.(ExprNode)}
    }
|   ceiling '(' Expression ')'
    {
        $$ = &CeilingExpr{V: $3.(ExprNode)}
    }
|   ceiling '(' Expression ',' Expression ')'
    {
        $$ = &CeilingExpr{V: $3.(ExprNode), Significance: $5.(ExprNode)}
    }
|   divide '(' Expression ',' Expression ')'
    {
        $$ = &DivideExpr{V1: $3.(ExprNode), V2: $5.(ExprNode)}
    }
|   equal '(' Expression ',' Expression ')'
    {
        $$ = &EqualExpr{V1: $3.(ExprNode), V2: $5.(ExprNode)}
    }
|   even '(' Expression ')'
    {
        $$ = &EvenExpr{V: $3.(ExprNode)}
    }
|   exp '(' Expression ')'
    {
        $$ = &ExpExpr{V: $3.(ExprNode)}
    }
|   floor '(' Expression ')'
    {
        $$ = &FloorExpr{V: $3.(ExprNode)}
    }
|   floor '(' Expression ',' Expression ')'
    {
        $$ = &FloorExpr{V: $3.(ExprNode), Significance: $5.(ExprNode)}
    }
|   greater '(' Expression ',' Expression ')'
    {
        $$ = &GreaterExpr{V1: $3.(ExprNode), V2: $5.(ExprNode)}
    }
|   greatereq '(' Expression ',' Expression ')'
    {
        $$ = &GreaterEqExpr{V1: $3.(ExprNode), V2: $5.(ExprNode)}
    }
|   intKwd '(' Expression ')'
    {
        $$ = &IntExpr{V: $3.(ExprNode)}
    }
|   lessthan '(' Expression ',' Expression ')'
    {
        $$ = &LessThanExpr{V1: $3.(ExprNode), V2: $5.(ExprNode)}
    }
|   lessthaneq '(' Expression ',' Expression ')'
    {
        $$ = &LessThanEqExpr{V1: $3.(ExprNode), V2: $5.(ExprNode)}
    }
|   lg '(' Expression ')'
    {
        $$ = &LgExpr{V: $3.(ExprNode)}
    }
|   ln '(' Expression ')'
    {
        $$ = &LnExpr{V: $3.(ExprNode)}
    }
|   log '(' Expression ')'
    {
        $$ = &LogExpr{V: $3.(ExprNode)}
    }
|   log '(' Expression ',' Expression ')'
    {
        $$ = &LogExpr{V: $3.(ExprNode), Base: $5.(ExprNode)}
    }
|   mod '(' Expression ',' Expression ')'
    {
        $$ = &ModExpr{V1: $3.(ExprNode), V2: $5.(ExprNode)}
    }
|   multiply '(' Expression ',' Expression ')'
    {
        $$ = &MultiplyExpr{V1: $3.(ExprNode), V2: $5.(ExprNode)}
    }
|   odd '(' Expression ')'
    {
        $$ = &OddExpr{V: $3.(ExprNode)}
    }
|   power '(' Expression ',' Expression ')'
    {
        $$ = &PowerExpr{Base: $3.(ExprNode), V: $5.(ExprNode)}
    }
|   round '(' Expression ')'
    {
        $$ = &RoundExpr{V: $3.(ExprNode)}
    }
|   round '(' Expression ',' Expression ')'
    {
        $$ = &RoundExpr{V: $3.(ExprNode), Digits: $5.(ExprNode)}
    }
|   rounddown '(' Expression ')'
    {
        $$ = &RoundDownExpr{V: $3.(ExprNode)}
    }
|   rounddown '(' Expression ',' Expression ')'
    {
        $$ = &RoundDownExpr{V: $3.(ExprNode), Digits: $5.(ExprNode)}
    }
|   roundup '(' Expression ')'
    {
        $$ = &RoundUpExpr{V: $3.(ExprNode)}
    }
|   roundup '(' Expression ',' Expression ')'
    {
        $$ = &RoundUpExpr{V: $3.(ExprNode), Digits: $5.(ExprNode)}
    }
|   sign '(' Expression ')'
    {
        $$ = &SignExpr{V: $3.(ExprNode)}
    }
|   sqrt '(' Expression ')'
    {
        $$ = &SqrtExpr{V: $3.(ExprNode)}
    }
|   subtract '(' Expression ',' Expression ')'
    {
        $$ = &SubtractExpr{V1: $3.(ExprNode), V2: $5.(ExprNode)}
    }
|   sum '(' ExpressionList ')'
    {
        $$ = &SumExpr{List: $3.(*ExprList)}
    }
|   unequal '(' Expression ',' Expression ')'
    {
        $$ = &UnEqualExpr{V1: $3.(ExprNode), V2: $5.(ExprNode)}
    }

TextFunc:
    concatenate '(' ExpressionList ')'
    {
        $$ = &ConcatenateExpr{List: $3.(*ExprList)}
    }
|   exact '(' Expression ',' Expression ')'
    {
        $$ = &ExactExpr{V1: $3.(ExprNode), V2: $5.(ExprNode)}
    }
|   find '(' Expression ')'
    {
        $$ = &FindExpr{Find: $3.(ExprNode)}
    }
|   find '(' Expression ',' Expression ')'
    {
        $$ = &FindExpr{Find: $3.(ExprNode), Src: $5.(ExprNode)}
    }
|   find '(' Expression ',' Expression ',' Expression ')'
    {
        $$ = &FindExpr{Find: $3.(ExprNode), Src: $5.(ExprNode), Pos: $7.(ExprNode)}
    }
|   lenKwd '(' Expression ')'
    {
        $$ = &LenExpr{V: $3.(ExprNode)}
    }
|   left '(' Expression ')'
    {
        $$ = &LeftExpr{V: $3.(ExprNode)}
    }
|   left '(' Expression ',' Expression ')'
    {
        $$ = &LeftExpr{V: $3.(ExprNode), Count: $5.(ExprNode)}
    }
|   lower '(' Expression ')'
    {
        $$ = &LowerExpr{V: $3.(ExprNode)}
    }
|   mid '(' Expression ',' Expression ',' Expression ')'
    {
        $$ = &MidExpr{V: $3.(ExprNode), Pos: $5.(ExprNode), Count: $7.(ExprNode)}
    }
|   replace '(' Expression ',' Expression ',' Expression ',' Expression ')'
    {
        $$ = &ReplaceExpr{Src: $3.(ExprNode), Pos: $5.(ExprNode), Count: $7.(ExprNode), Dst: $9.(ExprNode)}
    }
|   rept '(' Expression ',' Expression ')'
    {
        $$ = &ReptExpr{V: $3.(ExprNode), Count: $5.(ExprNode)}
    }
|   right '(' Expression ')'
    {
        $$ = &RightExpr{V: $3.(ExprNode)}
    }
|   right '(' Expression ',' Expression ')'
    {
        $$ = &RightExpr{V: $3.(ExprNode), Count: $5.(ExprNode)}
    }
|   search '(' Expression ',' Expression ')'
    {
        $$ = &SearchExpr{Find: $3.(ExprNode), Src: $5.(ExprNode)}
    }
|   search '(' Expression ',' Expression ',' Expression ')'
    {
        $$ = &SearchExpr{Find: $3.(ExprNode), Src: $5.(ExprNode), Pos: $7.(ExprNode)}
    }
|   substitute '(' Expression ',' Expression ',' Expression ')'
    {
        $$ = &SubstituteExpr{V: $3.(ExprNode), Old: $5.(ExprNode), New: $7.(ExprNode)}
    }
|   substitute '(' Expression ',' Expression ',' Expression ',' Expression ')'
    {
        $$ = &SubstituteExpr{V: $3.(ExprNode), Old: $5.(ExprNode), New: $7.(ExprNode), Index: $9.(ExprNode)}
    }
|   t '(' Expression ')'
    {
        $$ = &TExpr{V: $3.(ExprNode)}
    }
|   text '(' Expression ')'
    {
        $$ = &TextExpr{V: $3.(ExprNode)}
    }
|   text '(' Expression ',' Expression ')'
    {
        $$ = &TextExpr{V: $3.(ExprNode), Format: $5.(ExprNode)}
    }
|   trim '(' Expression ')'
    {
        $$ = &TrimExpr{V: $3.(ExprNode)}
    }
|   upper '(' Expression ')'
    {
        $$ = &UpperExpr{V: $3.(ExprNode)}
    }
|   value '(' Expression ')'
    {
        $$ = &ValueKwdExpr{V: $3.(ExprNode)}
    }
|   LikeOp '(' Expression ',' Expression ',' LikeEscapeOpt ')'
    {
        escape := $7
        if len(escape) > 1 {
            err=fmt.Errorf("invalid escape arguments")
            return err
        } else if len(escape) == 0 {
            escape = "\\"
        }
        $$ = &PatternLikeExpr{
            Expr:      $3.(ExprNode),
            Pattern:   $5.(ExprNode),
            Not:       !$1.(bool),
            MatchCase: true,
            Escape:    escape[0],
        }
    }
|   LikeOp '(' Expression ',' Expression ')'
    {
        escape := "\\"
        $$ = &PatternLikeExpr{
            Expr:      $3.(ExprNode),
            Pattern:   $5.(ExprNode),
            Not:       !$1.(bool),
            MatchCase: true,
            Escape:    escape[0],
        }
    }
|   ILikeOp '(' Expression ',' Expression ',' LikeEscapeOpt ')'
    {
        escape := $7
        if len(escape) > 1 {
            err=fmt.Errorf("invalid escape arguments")
            return err
        } else if len(escape) == 0 {
            escape = "\\"
        }
        $$ = &PatternLikeExpr{
            Expr:      $3.(ExprNode),
            Pattern:   $5.(ExprNode),
            Not:       !$1.(bool),
            MatchCase: false,
            Escape:    escape[0],
        }
    }
|   ILikeOp '(' Expression ',' Expression ')'
    {
        escape := "\\"
        $$ = &PatternLikeExpr{
            Expr:      $3.(ExprNode),
            Pattern:   $5.(ExprNode),
            Not:       !$1.(bool),
            MatchCase: false,
            Escape:    escape[0],
        }
    }
|   rowid '(' ')'
    {
        $$=&RowIdExpr{}
    }
|   autonumber '(' Expression ')'
    {
        $$ = &AutoNumberExpr{V: $3.(ExprNode)}
    }

DateFunc:
    date '(' Expression ',' Expression ',' Expression ')'
    {
        $$ = &DateExpr{Year: $3.(ExprNode), Month: $5.(ExprNode), Day: $7.(ExprNode)}
    }
|   dateadd '(' Expression ')'
    {
        $$ = &DateAddExpr{V: $3.(ExprNode)}
    }
|   dateadd '(' Expression ',' Expression ')'
    {
        $$ = &DateAddExpr{V: $3.(ExprNode), Count: $5.(ExprNode)}
    }
|   dateadd '(' Expression ',' Expression ',' Expression ')'
    {
        $$ = &DateAddExpr{V: $3.(ExprNode), Count: $5.(ExprNode), Unit: $7.(ExprNode)}
    }
|   datedif '(' Expression ',' Expression ')'
    {
        $$ = &DateDifExpr{Start: $3.(ExprNode), End: $5.(ExprNode)}
    }
|   datedif '(' Expression ',' Expression ',' Expression ')'
    {
        $$ = &DateDifExpr{Start: $3.(ExprNode), End: $5.(ExprNode), Unit: $7.(ExprNode)}
    }
|   day '(' Expression ')'
    {
        $$ = &DayExpr{V: $3.(ExprNode)}
    }
|   days '(' Expression ',' Expression ')'
    {
        $$ = &DaysExpr{Start: $3.(ExprNode), End: $5.(ExprNode)}
    }
|   eomonth '(' Expression ',' Expression ')'
    {
        $$ = &EoMonthExpr{Start: $3.(ExprNode), Months: $5.(ExprNode)}
    }
|   hour '(' Expression ')'
    {
        $$ = &HourExpr{V: $3.(ExprNode)}
    }
|   hours '(' Expression ',' Expression ')'
    {
        $$ = &HoursExpr{Start: $3.(ExprNode), End: $5.(ExprNode)}
    }
|   minute '(' Expression ')'
    {
        $$ = &MinuteExpr{V: $3.(ExprNode)}
    }
|   month '(' Expression ')'
    {
        $$ = &MonthExpr{V: $3.(ExprNode)}
    }
|   months '(' Expression ',' Expression ')'
    {
        $$ = &MonthsExpr{Start: $3.(ExprNode), End: $5.(ExprNode)}
    }
|   networkdays '(' Expression ',' Expression ')'
    {
        $$ = &NetWorkDaysExpr{Start: $3.(ExprNode), End: $5.(ExprNode)}
    }
|   networkdays '(' Expression ',' Expression ',' ExpressionList ')'
    {
        $$ = &NetWorkDaysExpr{Start: $3.(ExprNode), End: $5.(ExprNode), List: $7.(*ExprList)}
    }
|   now '(' ')'
    {
        $$ = &NowExpr{}
    }
|   second '(' Expression ')'
    {
        $$ = &SecondExpr{V: $3.(ExprNode)}
    }
|   today '(' ')'
    {
        $$ = &TodayExpr{}
    }
|   weekday '(' Expression ')'
    {
        $$ = &WeekDayExpr{V: $3.(ExprNode)}
    }
|   weekday '(' Expression ',' Expression ')'
    {
        $$ = &WeekDayExpr{V: $3.(ExprNode), Start: $5.(ExprNode)}
    }
|   weeknum '(' Expression ')'
    {
        $$ = &WeekNumExpr{V: $3.(ExprNode)}
    }
|   weeknum '(' Expression ',' Expression ')'
    {
        $$ = &WeekNumExpr{V: $3.(ExprNode), Start: $5.(ExprNode)}
    }
|   year '(' Expression ')'
    {
        $$ = &YearExpr{V: $3.(ExprNode)}
    }
|   startofweek '(' Expression ')'
    {
        $$ = &StartOfWeekExpr{V: $3.(ExprNode)}
    }
|   startofweek '(' Expression ',' Expression ')'
    {
        $$ = &StartOfWeekExpr{V: $3.(ExprNode), Start: $5.(ExprNode)}
    }
|   quarter '(' Expression ')'
    {
        $$ = &QuarterExpr{V: $3.(ExprNode)}
    }
|   isodate '(' Expression ')'
    {
        $$ = &ISODateExpr{V: $3.(ExprNode)}
    }
|   isomonth '(' Expression ')'
    {
        $$ = &ISOMonthExpr{V: $3.(ExprNode)}
    }
|   isoweeknum '(' Expression ')'
    {
        $$ = &ISOWeekNumExpr{V: $3.(ExprNode)}
    }

GeoFunc:
    province '(' Expression ')'
    {
        $$ = &ProvinceExpr{V: $3.(ExprNode)}
    }
|   city '(' Expression ')'
    {
        $$ = &CityExpr{V: $3.(ExprNode)}
    }
|   district '(' Expression ')'
    {
        $$ = &DistrictExpr{V: $3.(ExprNode)}
    }
|   country '(' Expression ')'
    {
        $$ = &CountryExpr{V: $3.(ExprNode)}
    }
|   displaygeo '(' Expression ')'
    {
        $$ = &DisplayGeoExpr{V: $3.(ExprNode)}
    }

StatFunc:
    average '(' ExpressionList ')'
    {
        $$ = &AverageExpr{List: $3.(*ExprList)}
    }
|   count '(' ExpressionList ')'
    {
        $$ = &CountExpr{List: $3.(*ExprList)}
    }
|   counta '(' ExpressionList ')'
    {
        $$ = &CountaExpr{List: $3.(*ExprList)}
    }
|   countall '(' ExpressionList ')'
    {
        $$ = &CountAllExpr{List: $3.(*ExprList)}
    }
|   countblank '(' ExpressionList ')'
    {
        $$ = &CountBlankExpr{List: $3.(*ExprList)}
    }
|   countItems '(' Expression ')'
    {
        $$ = &CountItemsExpr{V: $3.(ExprNode)}
    }
|   max '(' ExpressionList ')'
    {
        $$ = &MaxExpr{List: $3.(*ExprList)}
    }
|   min '(' ExpressionList ')'
    {
        $$ = &MinExpr{List: $3.(*ExprList)}
    }
|   large '(' ExpressionList ')'
    {
        $$ = &LargeExpr{List: $3.(*ExprList)}
    }
|   small '(' ExpressionList ')'
    {
        $$ = &SmallExpr{List: $3.(*ExprList)}
    }

LogicFunc:
    and '(' ExpressionList ')'
    {
        $$ = &AndExpr{List: $3.(*ExprList)}
    }
|   falseKwd '(' ')'
    {
        $$ = &ValueExpr{K: sqltypes.KindBool, V: false}
    }
|   ifKwd '(' Expression ',' Expression ')'
    {
        $$ = &IfExpr{Logic: $3.(ExprNode), V1: $5.(ExprNode)}
    }
|   ifKwd '(' Expression ',' Expression ',' Expression ')'
    {
        $$ = &IfExpr{Logic: $3.(ExprNode), V1: $5.(ExprNode), V2: $7.(ExprNode)}
    }
|   ifs '(' ExpressionList ')'
    {
        $$ = &IfsExpr{List: $3.(*ExprList)}
    }
|   not '(' Expression ')'
    {
        $$ = &NotExpr{V: $3.(ExprNode)}
    }
|   or '(' ExpressionList ')'
    {
        $$ = &OrExpr{List: $3.(*ExprList)}
    }
|   trueKwd '(' ')'
    {
        $$ = &ValueExpr{K: sqltypes.KindBool, V: true}
    }
|   xor '(' ExpressionList ')'
    {
        $$ = &XorExpr{List: $3.(*ExprList)}
    }
|   switchKwd '(' Expression ',' ExpressionList ')'
    {
        $$ = &SwitchExpr{Logic: $3.(ExprNode), List: $5.(*ExprList)}
    }
|   isempty '(' Expression ')'
    {
        $$ = &IsEmptyExpr{V: $3.(ExprNode)}
    }
|   isExactly '(' Expression ',' ExpressionList ')'
    {
        $$ = &ExtendedSliceExpr{Expr: $3.(ExprNode), List: $5.(*ExprList), Condition: "isExactly"}
    }
|   hasAnyOf '(' Expression ',' ExpressionList ')'
    {
        $$ = &ExtendedSliceExpr{Expr: $3.(ExprNode), List: $5.(*ExprList), Condition: "hasAnyOf"}
    }
|   hasAllOf '(' Expression ',' ExpressionList ')'
    {
        $$ = &ExtendedSliceExpr{Expr: $3.(ExprNode), List: $5.(*ExprList), Condition: "hasAllOf"}
    }
|   hasNoneOf '(' Expression ',' ExpressionList ')'
    {
        $$ = &ExtendedSliceExpr{Expr: $3.(ExprNode), List: $5.(*ExprList), Condition: "hasNoneOf"}
    }
|   isAnyOf '(' Expression ',' ExpressionList ')'
    {
        $$ = &IsAnyOfExpr{Expr: $3.(ExprNode), List: $5.(*ExprList)}
    }
|   isNoneOf '(' Expression ',' ExpressionList ')'
    {
        $$ = &IsNoneOfExpr{Expr: $3.(ExprNode), List: $5.(*ExprList)}
    }
|   iserror '(' Expression ')'
    {
	  $$ = &IsErrorExpr{V: $3.(ExprNode)}
    }

FinancialFunc:
    cny '(' Expression ')'
    {
        $$ = &CNYExpr{V: $3.(ExprNode)}
    }

ExpressionList:
    Expression
    {
        expr := []ExprNode{$1.(ExprNode)}
        $$ = &ExprList{List: expr}
    }
|   ExpressionList ',' Expression
    {
        exprList := $1.(*ExprList)
        list := exprList.List
        exprList.List = append(list, $3.(ExprNode))
        $$ = exprList
    }

Literal:
    floatLit
    {
        $$ = &ValueExpr{K: sqltypes.KindFloat64, V: $1}
    }
|   StringLiteral
|   trueKwd
    {
        $$ = &ValueExpr{K: sqltypes.KindBool, V: true}
    }
|   falseKwd
    {
        $$ = &ValueExpr{K: sqltypes.KindBool, V: false}
    }
|   parameter
    {
        $$ = &ValueExpr{Paramed: true}
    }

StringLiteral:
    stringLit
    {
        $$ = &ValueExpr{K: sqltypes.KindString, V: $1}
    }
|   StringLiteral stringLit
    {
        expr := $1.(*ValueExpr)
        str := expr.V.(string)
        $$ = &ValueExpr{K: sqltypes.KindString, V: str + $2}
    }

Identifier:
    identifier

LikeEscapeOpt:
    %prec empty
    {
        $$ = "\\"
    }
|   "ESCAPE" stringLit
    {
        $$ = $2
    }


LikeOp:
    like
    {
        $$ = true
    }
|   notLike
    {
        $$ = false
    }

ILikeOp:
    ilike
    {
        $$ = true
    }
|   notILike
    {
        $$ = false
    }

CompareOp:
    ">="
    {
        $$ = GE
    }
|   '>'
    {
        $$ = GT
    }
|   "<="
    {
        $$ = LE
    }
|   '<'
    {
        $$ = LT
    }
|   "!="
    {
        $$ = NE
    }
|   "<>"
    {
        $$ = NE
    }
|   "="
    {
        $$ = EQ
    }

%%
