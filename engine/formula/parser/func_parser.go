package parser

import (
	"bytes"
	"fmt"
	"strconv"
	"unicode"

	"github.com/seafileltd/sea-db/engine/lexer"
)

type Lexer struct {
	*lexer.L
	buf bytes.Buffer
}

type Parser struct {
	Result ExprNode
}

func NewParser() *Parser {
	return &Parser{}
}

type trieNode struct {
	childs [256]*trieNode
	token  int
	fn     func(l *lexer.L) int
}

var ruleTable trieNode

func init() {
	ruleTable.token = 0

	initTokenByte('*', int('*'))
	initTokenByte('/', int('/'))
	initTokenByte('+', int('+'))
	initTokenByte('>', int('>'))
	initTokenByte('<', int('<'))
	initTokenByte('(', int('('))
	initTokenByte(')', int(')'))
	initTokenByte(',', int(','))
	initTokenByte('&', int('&'))
	initTokenByte('%', int('%'))
	initTokenByte('|', int('|'))
	initTokenByte('^', int('^'))
	initTokenByte('!', int('!'))
	initTokenByte('~', int('~'))
	initTokenByte('=', eq)

	initTokenString(">=", ge)
	initTokenString("<=", le)
	initTokenString("!=", neq)
	initTokenString("<>", neqSynonym)
	initTokenString("?", parameter)

	initTokenFunc("-", startWithDash)
	initTokenFunc(".", isIdentDot)
	initTokenFunc("_$ACDEFGHIJKLMNOPQRSTUVWXYZacdefghijklmnopqrstuvwxyz", scanIdentifier)
	initTokenFunc("`", scanQuotedIdent)
	initTokenFunc("0123456789", startWithNumber)
	initTokenFunc("'\"", startString)
	initTokenFunc("{", scanColumn)
}

func initTokenByte(c byte, tok int) {
	if ruleTable.childs[c] == nil {
		ruleTable.childs[c] = &trieNode{}
	}
	ruleTable.childs[c].token = tok
}

func initTokenString(str string, tok int) {
	node := &ruleTable
	for _, c := range str {
		if node.childs[c] == nil {
			node.childs[c] = &trieNode{}
		}
		node = node.childs[c]
	}
	node.token = tok
}

func initTokenFunc(str string, fn func(l *lexer.L) int) {
	for i := 0; i < len(str); i++ {
		c := str[i]
		if ruleTable.childs[c] == nil {
			ruleTable.childs[c] = &trieNode{}
		}
		ruleTable.childs[c].fn = fn
	}
}

var tokenMap = map[string]int{
	"ABS":         abs,
	"ADD":         add,
	"CEILING":     ceiling,
	"DIVIDE":      divide,
	"E":           e,
	"EQUAL":       equal,
	"EVEN":        even,
	"EXP":         exp,
	"FLOOR":       floor,
	"GREATER":     greater,
	"GREATEREQ":   greatereq,
	"INT":         intKwd,
	"LESSTHAN":    lessthan,
	"LESSTHANEQ":  lessthaneq,
	"LG":          lg,
	"LN":          ln,
	"LOG":         log,
	"MOD":         mod,
	"MULTIPLY":    multiply,
	"ODD":         odd,
	"PI":          pi,
	"POWER":       power,
	"ROUND":       round,
	"ROUNDDOWN":   rounddown,
	"ROUNDUP":     roundup,
	"SIGN":        sign,
	"SQRT":        sqrt,
	"SUBTRACT":    subtract,
	"SUM":         sum,
	"UNEQUAL":     unequal,
	"CONCATENATE": concatenate,
	"EXACT":       exact,
	"FIND":        find,
	"LEN":         lenKwd,
	"LEFT":        left,
	"LOWER":       lower,
	"MID":         mid,
	"REPLACE":     replace,
	"REPT":        rept,
	"RIGHT":       right,
	"SEARCH":      search,
	"SUBSTITUTE":  substitute,
	"T":           t,
	"TEXT":        text,
	"TRIM":        trim,
	"UPPER":       upper,
	"VALUE":       value,
	"ROWID":       rowid,
	"DATE":        date,
	"DATEADD":     dateadd,
	"DATEDIF":     datedif,
	"DAY":         day,
	"DAYS":        days,
	"EOMONTH":     eomonth,
	"HOUR":        hour,
	"HOURS":       hours,
	"MINUTE":      minute,
	"MONTH":       month,
	"MONTHS":      months,
	"NETWORKDAYS": networkdays,
	"NOW":         now,
	"SECOND":      second,
	"TODAY":       today,
	"WEEKDAY":     weekday,
	"WEEKNUM":     weeknum,
	"YEAR":        year,
	"STARTOFWEEK": startofweek,
	"QUARTER":     quarter,
	"ISODATE":     isodate,
	"ISOMONTH":    isomonth,
	"ISOWEEKNUM":  isoweeknum,
	"PROVINCE":    province,
	"CITY":        city,
	"DISTRICT":    district,
	"COUNTRY":     country,
	"DISPLAYGEO":  displaygeo,

	"AVERAGE":    average,
	"COUNT":      count,
	"COUNTA":     counta,
	"COUNTALL":   countall,
	"COUNTBLANK": countblank,
	"COUNTITEMS": countItems,
	"MAX":        max,
	"MIN":        min,
	"LARGE":      large,
	"SMALL":      small,
	"AND":        and,
	"IF":         ifKwd,
	"IFS":        ifs,
	"OR":         or,
	"XOR":        xor,
	"SWITCH":     switchKwd,
	"ISEMPTY":    isempty,
	"ISERROR":    iserror,
	"NOT":        not,
	"TRUE":       trueKwd,
	"FALSE":      falseKwd,

	"LIKE":      like,
	"NOTLIKE":   notLike,
	"ILIKE":     ilike,
	"NOTILIKE":  notILike,
	"ESCAPE":    escape,
	"ISEXACTLY": isExactly,
	"HASANYOF":  hasAnyOf,
	"HASALLOF":  hasAllOf,
	"HASNONEOF": hasNoneOf,
	"ISANYOF":   isAnyOf,
	"ISNONEOF":  isNoneOf,

	"CNY": cny,
}

// return 0 if the identifier is not a keyword
// else return keyword's token
func isTokenIdentifier(l *Lexer, tok *lexer.Token) int {
	// An identifier before or after '.' means it is part of a qualified identifier
	if tok.Offset < l.Len() && l.ReadByteByOffset(tok.Offset) == '.' {
		return 0
	}

	if tok.Start > 0 && l.ReadByteByOffset(tok.Start-1) == '.' {
		return 0
	}

	// An identifier before '}' means it is a column.
	// It is to avoid judging column references like {MAX} as keywords (functions).
	if tok.Offset < l.Len() && l.ReadByteByOffset(tok.Offset) == '}' {
		return 0
	}

	buf := &l.buf
	buf.Reset()
	buf.Grow(len(tok.Value))
	data := buf.Bytes()[:len(tok.Value)]
	for i := 0; i < len(tok.Value); i++ {
		if tok.Value[i] >= 'a' && tok.Value[i] <= 'z' {
			data[i] = tok.Value[i] + 'A' - 'a'
		} else {
			data[i] = tok.Value[i]
		}
	}

	tok1 := tokenMap[string(data)]
	return tok1
}

func Parse(stmt string) (ExprNode, error) {
	lex := lexer.New(stmt, scan)
	myLex := &Lexer{lex, bytes.Buffer{}}
	myLex.Start()
	defer myLex.Stop()
	p := NewParser()
	err := yyParse(myLex, p)
	if err != nil {
		return nil, err
	}

	return p.Result, err
}

func scan(l *lexer.L) lexer.StateFunc {
	ch0 := l.Next()
	if unicode.IsSpace(ch0) {
		ch0 = skipWhitespace(l)
	}

	if ch0 == lexer.EOFRune {
		return nil
	}

	if isIdentExtend(ch0) {
		scanIdentifier(l)
		return scan
	}

	node := &ruleTable
	for ch0 >= 0 && ch0 < 128 {
		if node.childs[ch0] == nil || ch0 == lexer.EOFRune {
			l.Rewind()
			break
		}
		node = node.childs[ch0]
		if node.fn != nil {
			tok := node.fn(l)
			if tok == invalid {
				return nil
			}
			return scan
		}
		ch0 = l.Next()
	}

	if node.token == 0 {
		l.Emit(invalid)
		return nil
	}

	if isIdentExtend(ch0) {
		l.Rewind()
	}

	l.Emit(node.token)
	return scan
}

func skipWhitespace(l *lexer.L) rune {
	for {
		l.Ignore()
		ch := l.Next()
		if !unicode.IsSpace(ch) {
			return ch
		}
	}
}

func isLetter(ch rune) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z')
}

func isDigit(ch rune) bool {
	return ch >= '0' && ch <= '9'
}

func isIdentChar(ch rune) bool {
	return isLetter(ch) || isDigit(ch) || ch == '_' || ch == '$' || isIdentExtend(ch)
}

func isIdentExtend(ch rune) bool {
	// sometimes formula contains special whitespace,
	// like NBSP (0xA0), it should not be considered as an identifier.
	return ch >= 0x80 && ch <= '\uffff' && !unicode.IsSpace(ch)
}

func scanIdentifier(l *lexer.L) int {
	for {
		ch := l.Next()
		if !isIdentChar(ch) {
			l.Rewind()
			l.Emit(identifier)
			l.SetIdentDot(ch == '.')
			return identifier
		}
	}
}

func startWithDash(l *lexer.L) int {
	l.Emit(int('-'))

	return int('-')
}

// check if the dot is after the identifier
func isIdentDot(l *lexer.L) int {
	if l.GetIdentDot() {
		l.Emit(int('.'))
		return int('.')
	}

	if isDigit(l.Peek()) {
		l.Rewind()
		tok := scanFloat(l)
		if tok == identifier {
			l.Emit(invalid)
			return invalid
		}
		l.Emit(tok)
		return tok
	}

	l.Emit(int('.'))
	return int('.')
}

func scanFloat(l *lexer.L) int {
	// float = D1 . D2 e D3
	scanDigits(l)
	ch0 := l.Next()
	if ch0 == '.' {
		scanDigits(l)
		ch0 = l.Next()
	}

	if ch0 == 'e' || ch0 == 'E' {
		ch0 = l.Next()
		if ch0 == '-' || ch0 == '+' {
			ch0 = l.Next()
		}

		if isDigit(ch0) {
			scanDigits(l)
			return floatLit
		} else {
			l.PopAll()
			for {
				ch := l.Next()
				if !isIdentChar(ch) {
					l.Rewind()
					break
				}
			}
			return identifier
		}
	}

	l.Rewind()
	return floatLit
}

func scanDigits(l *lexer.L) {
	for {
		ch := l.Next()
		if !isDigit(ch) {
			l.Rewind()
			return
		}
	}
}

func startWithNumber(l *lexer.L) int {
	if l.GetIdentDot() {
		return scanIdentifier(l)
	}

	l.Rewind()

	tok := intLit

	scanDigits(l)

	if l.Peek() == '.' || l.Peek() == 'e' || l.Peek() == 'E' {
		tok = scanFloat(l)
		if tok == identifier {
			l.Emit(invalid)
			return invalid
		}
		l.Emit(tok)
		return tok
	}

	if isIdentChar(l.Peek()) {
		l.Emit(identifier)
		return identifier
	}

	l.Emit(tok)
	return tok
}

func scanQuotedIdent(l *lexer.L) int {
	l.Ignore()
	for {
		ch := l.Next()
		if ch == lexer.EOFRune {
			l.Rewind()
			l.Emit(invalid)
			return invalid
		}
		if ch == '`' {
			if l.Peek() != '`' {
				// 'quoted identifier'
				l.Rewind()
				l.Emit(quotedIdentifier)
				l.Next()
				l.Ignore()
				l.SetIdentDot(false)
				return quotedIdentifier
			}
		}
	}
}

func startString(l *lexer.L) int {
	return scanString(l)
}

// this is a '\' means escape
const escapeRune rune = 92

// this is a '
const singleQuotationMark rune = 39

// this is a "
const doubleQuotationMark rune = 34

// In Our formula there are four transfer symbols are allowed
// 1. A string in double quotes,we allow backslash with double quotes to denote a literal double quote just like this \",
// it will be identified as ". Notice: single quote escape is not required, but we allow this usage: \',
// it will be treated as a single quote.
//
// 2. A string in single quotes,we allow backslash with single quotes to denote a literal single quote just like this \',
// it will be identified as '. Notice: double quote escape is not required, but we allow this usage: \".
// it will be treated as a double quota.
//
// 3. We allow two consecutive backslashes represent the backslash itself, just like \\, it will be identified as \
//
// 4. \n is identified as a line feed (LF, 0x0A), so that CONCATENATE can join values with a newline separator.
func scanString(l *lexer.L) int {
	l.Rewind()
	ending := l.Next()
	var buf bytes.Buffer

	for {
		ch0 := l.Next()
		if ch0 == lexer.EOFRune {
			l.Rewind()
			l.Emit(invalid)
			return invalid
		}
		// We return when we read the ending quote.
		if ch0 == ending {
			l.EmitFromBuf(buf, stringLit)
			return stringLit
		}
		// We meet an escape rune.
		if ch0 == escapeRune {
			// The single quote and double quote need to be escaped
			if l.Peek() == singleQuotationMark || l.Peek() == doubleQuotationMark {
				// the backslash will not be kept.
				ch0 = l.Next()
				buf.WriteRune(ch0)
				continue
			}
			// double backslash will be treated as a single backslash
			if l.Peek() == escapeRune {
				l.Next()
				buf.WriteRune(ch0)
				continue
			}
			// \n -> real line feed, so CONCATENATE(..., "\n", ...) can produce a newline.
			if l.Peek() == 'n' {
				l.Next()
				buf.WriteRune('\n')
				continue
			}
			// if the backslash is not followed by a valid rune
			l.Rewind()
			l.Emit(invalid)
			return invalid
		}
		buf.WriteRune(ch0)
	}
}

// {link.column} {Date Detail}
func scanColumn(l *lexer.L) int {
	l.Emit(int('{'))
	for {
		ch := l.Next()
		if ch == lexer.EOFRune {
			l.Rewind()
			l.Emit(invalid)
			return invalid
		}
		if l.Peek() == '.' {
			l.Emit(identifier)
			l.Next()
			l.Emit(int('.'))
		} else if l.Peek() == '}' {
			l.Emit(identifier)
			l.Next()
			l.Emit(int('}'))
			return identifier
		}
	}
}

func (l *Lexer) Lex(lval *yySymType) int {
	tok, done := l.NextToken()

	if done {
		return 0
	}

	token := tok.Type
	if tok.Type == identifier {
		lval.ident = tok.Value
		if tok1 := isTokenIdentifier(l, tok); tok1 != 0 {
			token = tok1
		}
	}

	switch token {
	case intLit:
		n, err := toInt(tok.Value)
		if err != nil {
			return invalid
		}
		lval.literal = float64(n)
		return floatLit
	case floatLit:
		f, err := toFloat(tok.Value)
		if err != nil {
			return invalid
		}
		lval.literal = f
		return floatLit
	case stringLit:

		lval.ident = tok.Value
		return stringLit
	case quotedIdentifier:
		lval.ident = tok.Value
		return identifier
	}

	return token
}

func (l *Lexer) Error(s string) {
}

func toInt(str string) (int64, error) {
	n, err := strconv.ParseInt(str, 10, 64)
	if err != nil {
		return 0, err
	}

	return n, nil
}

func toFloat(str string) (float64, error) {
	n, err := strconv.ParseFloat(str, 64)
	if err != nil {
		return 0, err
	}

	return n, nil
}

func (lval *yySymType) Text() string {
	if lval == nil {
		return ""
	}
	if lval.ident != "" {
		return lval.ident
	}
	if lval.literal != nil {
		return fmt.Sprint(lval.literal)
	}
	if lval.node != nil {
		return lval.node.Text()
	}
	return ""
}
