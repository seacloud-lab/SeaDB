package parser

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/seafileltd/sea-db/engine/lexer"
	"github.com/seafileltd/sea-db/engine/parser/ast"
)

// SQLLexer is a wrapper for lexer
type SQLLexer struct {
	*lexer.L
	// buf is a reusable buffer to hold the token value temporarily,
	// to avoid repetitive memory allocation.
	buf bytes.Buffer

	p   *SQLParser
	err error
}

// SQLParser holds the root nodes parsed from (possibly multiple) statements.
type SQLParser struct {
	Result []ast.Node
}

func NewSQLParser() *SQLParser {
	return &SQLParser{}
}

// We match tokens with a trie (radix tree) data structure.
// Once a certain prefix is matched, the corresponding fn is called to parse the rest of the token.
type trieNode struct {
	childs [256]*trieNode
	token  int
	fn     func(l *lexer.L) int
}

var ruleTable trieNode

func init() {
	ruleTable.token = 0

	initTokenByte('/', int('/'))
	initTokenByte('+', int('+'))
	initTokenByte('>', int('>'))
	initTokenByte('<', int('<'))
	initTokenByte('(', int('('))
	initTokenByte(')', int(')'))
	initTokenByte(';', int(';'))
	initTokenByte(',', int(','))
	initTokenByte('&', int('&'))
	initTokenByte('%', int('%'))
	initTokenByte('|', int('|'))
	initTokenByte('!', int('!'))
	initTokenByte('~', int('~'))
	initTokenByte('[', int('['))
	initTokenByte(']', int(']'))
	initTokenByte('=', eq)

	initTokenString(">=", ge)
	initTokenString("<=", le)
	initTokenString("!=", neq)
	initTokenString("<>", neqSynonym)
	initTokenString("<<", lsh)
	initTokenString(">>", rsh)
	initTokenString("?", parameter)

	initTokenFunc("*", startWithStar)
	initTokenFunc("-", startWithDash)
	initTokenFunc("Xx", startWithXx)
	initTokenFunc("Bb", startWithBb)
	initTokenFunc(".", isIdentDot)
	initTokenFunc("_$ACDEFGHIJKLMNOPQRSTUVWYZacdefghijklmnopqrstuvwyz", scanIdentifier)
	initTokenFunc("`", scanQuotedIdent)
	initTokenFunc("0123456789", startWithNumber)
	initTokenFunc("'\"", startString)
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

var formulaMap = map[string]int{
	"ABS":         abs,
	"ADD":         add,
	"CEILING":     ceiling,
	"DIVIDE":      divide,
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
	"POWER":       power,
	"ROUND":       round,
	"ROUNDDOWN":   rounddown,
	"ROUNDUP":     roundup,
	"SIGN":        sign,
	"SQRT":        sqrt,
	"SUBTRACT":    subtract,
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
	"PROVINCE":    province,
	"CITY":        city,
	"DISTRICT":    district,
	"COUNTRY":     country,
	"DISPLAYGEO":  displaygeo,
	"AVERAGE":     average,
	"COUNTA":      counta,
	"COUNTALL":    countall,
	"COUNTBLANK":  countblank,
	"COUNTITEMS":  countItems,
	"AND":         andKwd,
	"FALSE":       falseKwd2,
	"TRUE":        trueKwd2,
	"NOT":         notKwd,
	"OR":          orKwd,
	"IF":          ifKwd,
	"IFS":         ifs,
	"XOR":         xor,
	"SWITCH":      switchKwd,
	"ISEMPTY":     isempty,
}

var tokenMap = map[string]int{
	"EXPLAIN":     explainKwd,
	"SELECT":      selectKwd,
	"INSERT":      insertKwd,
	"REPLACE":     replace,
	"UPDATE":      updateKwd,
	"DELETE":      deleteKwd,
	"BEGIN":       begin,
	"COMMIT":      commit,
	"DISTINCT":    distinct,
	"INTO":        into,
	"VALUES":      values,
	"SET":         set,
	"AS":          as,
	"FROM":        from,
	"WHERE":       where,
	"GROUP":       group,
	"ORDER":       order,
	"BY":          by,
	"ASC":         asc,
	"DESC":        desc,
	"LIMIT":       limit,
	"OFFSET":      offset,
	"NOT":         not,
	"IS":          is,
	"AND":         and,
	"OR":          or,
	"LIKE":        like,
	"ILIKE":       ilike,
	"BETWEEN":     between,
	"IN":          in,
	"HAVING":      having,
	"ESCAPE":      escape,
	"NULL":        null,
	"TRUE":        trueKwd,
	"FALSE":       falseKwd,
	"HAS":         has,
	"ANY":         anyKwd,
	"ALL":         all,
	"NONE":        none,
	"OF":          of,
	"EXACTLY":     exactly,
	"LEFT":        left,
	"INNER":       inner,
	"JOIN":        join,
	"ON":          on,
	"CREATE":      createKwd,
	"TABLE":       tableKwd,
	"DROP":        dropKwd,
	"ALTER":       alterKwd,
	"COLUMN":      columnKwd,
	"RENAME":      renameKwd,
	"TO":          toKwd,
	"EXISTS":      existsKwd,
	"INDEX":       indexKwd,
	"UNIQUE":      uniqueKwd,
	"IF":          ifKwd,
	"ADD":         add,
	"PRIMARY":     primaryKwd,
	"KEY":         keyKwd,
	"DEFAULT":     defaultKwd,
	"DOUBLE":      doubleKwd,
	"PRECISION":   precisionKwd,
	"TEXT":        text,
	"VARCHAR":     varcharKwd,
	"CHAR":        charKwd,
	"INTEGER":     integerKwd,
	"INT":         intKwd,
	"BIGINT":      bigintKwd,
	"SMALLINT":    smallintKwd,
	"INT2":        int2Kwd,
	"INT4":        int4Kwd,
	"INT8":        int8Kwd,
	"INT64":       int64Kwd,
	"REAL":        realKwd,
	"FLOAT4":      float4Kwd,
	"FLOAT8":      float8Kwd,
	"FLOAT32":     float32Kwd,
	"FLOAT64":     float64Kwd,
	"BOOLEAN":     booleanKwd,
	"BOOL":        boolKwd,
	"DATE":        date,
	"TIMESTAMP":   timestampKwd,
	"TIMESTAMPTZ": timestamptzKwd,
	"DATETIME":    datetimeKwd,
}

var aggFuncTokenMap = map[string]int{
	"MAX":      builtinMax,
	"MIN":      builtinMin,
	"COUNT":    builtinCount,
	"SUM":      builtinSum,
	"AVG":      builtinAverage,
	"LIST_AGG": builtinListAgg,
}

var listFuncTokenMap = map[string]int{
	"ARRAY_APPEND":    builtinArrayAppend,
	"ARRAY_PREPEND":   builtinArrayPrepend,
	"ARRAY_CAT":       builtinArrayCat,
	"ARRAY_REMOVE":    builtinArrayRemove,
	"ARRAY_REPLACE":   builtinArrayReplace,
	"CARDINALITY":     builtinCardinality,
	"ARRAY_POSITION":  builtinArrayPosition,
	"ARRAY_TO_STRING": builtinArrayToString,
	"STRING_TO_ARRAY": builtinStringToArray,
}

// isTokenKeyword returns 0 if the token is not a keyword else return keyword's token type.
func isTokenKeyword(l *SQLLexer, tok *lexer.Token) int {
	// A token before or after '.' means it is part of a qualified identifier
	if tok.Offset < l.Len() && l.ReadByteByOffset(tok.Offset) == '.' {
		return 0
	}

	if tok.Start > 0 && l.ReadByteByOffset(tok.Start-1) == '.' {
		return 0
	}

	// Turn the token to upper case.
	// l.buf is reused to avoid repetitive memory allocation for each token.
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

	checkAggFuncToken := false
	offset := tok.Offset
	if offset < l.Len() && l.ReadByteByOffset(offset) == '(' {
		checkAggFuncToken = true
	}
	if checkAggFuncToken {
		kw := aggFuncTokenMap[string(data)]
		if kw > 0 {
			return kw
		}
		kw = listFuncTokenMap[string(data)]
		if kw > 0 {
			return kw
		}
	}

	kw := tokenMap[string(data)]
	return kw
}

// Parse is the entry point for parsing a statement string.
func Parse(stmt string) (ast.Node, error) {
	nodes, err := ParseMulti(stmt)
	if err != nil {
		return nil, err
	} else if len(nodes) == 0 {
		return nil, nil
	}
	node := nodes[0]

	if x, ok := node.(*ast.SelectStmt); ok {
		hash := sha1.Sum([]byte(stmt))
		x.Hash = hex.EncodeToString(hash[:])
	}

	return node, nil
}

// ParseMulti is the entry point for parsing a statement string contains multi sql.
func ParseMulti(stmt string) ([]ast.Node, error) {
	// Go doesn't provide official library for lexer. We have to implement it.
	lex := lexer.New(stmt, scan)
	myLex := &SQLLexer{lex, bytes.Buffer{}, NewSQLParser(), nil}
	// The lexer and the parser works in an async manner.
	// The scan() function emits tokens into a channel, which is read by the parser code (yyParse()).
	// The parser get the next token by calling SQLLexer.Lex().
	myLex.Start()
	defer myLex.Stop()

	// The generated yyParse() function is modified to add a second argument.
	// p is used to hold the parse results (see parse.y code).
	if yyParse(myLex) != 0 {
		return nil, myLex.err
	}

	// filter nil node
	result := make([]ast.Node, 0, len(myLex.p.Result))
	for _, node := range myLex.p.Result {
		if node != nil {
			result = append(result, node)
		}
	}

	return result, myLex.err
}

// scan is called by the lexer for each rune read from the input.
// As long as the return value of scan() is not nil, the lexer continues.
// It turns the input string into tokens. The tokens are emitted to the generated code in yyParse().
func scan(l *lexer.L) lexer.StateFunc {
	ch0 := l.Next()
	if unicode.IsSpace(ch0) {
		ch0 = skipWhitespace(l)
	}

	if ch0 == lexer.EOFRune {
		return nil
	}

	// Supports non-ASCII identifiers, such as column names.
	// Also if a token begins with non-ASCII rune, it cannot be a keyword.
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
	return ch >= 0x80 && ch <= '\uffff' && !unicode.IsSpace(ch)
}

func scanIdentifier(l *lexer.L) int {
	for {
		ch := l.Next()
		if !isIdentChar(ch) {
			l.Rewind()

			key := strings.ToUpper(l.Current())
			tok := scanFormula(l, key, ch)
			if tok != 0 {
				return tok
			}

			l.Emit(identifier)
			l.SetIdentDot(ch == '.')
			return identifier
		}
	}
}

// abs(111) is a formula
func scanFormula(l *lexer.L, key string, next rune) int {
	tok := formulaMap[key]
	if tok != 0 && next == '(' {
		l.Emit(tok)
		l.Next()
		l.Emit(int('('))
		scanParam(l)
		l.Rewind()
		if l.Current() != "" {
			l.Emit(formulaString)
		}
		ch := l.Next()
		if ch == lexer.EOFRune {
			return invalid
		}
		l.Emit(int(')'))
		return tok
	}

	return 0
}

// scanParam will find the content in the brackets as a string.
// When a left parenthesis is found, a right parenthesis will be matched.
func scanParam(l *lexer.L) {
	left := 0
	for {
		ch := l.Next()
		switch ch {
		case lexer.EOFRune:
			return
		case ')':
			if left == 0 {
				return
			}
			left--
		case '(':
			left++
		}
	}
}

func startWithStar(l *lexer.L) int {
	l.SetIdentDot(false)
	l.Emit(int('*'))

	return int('*')
}

func startWithDash(l *lexer.L) int {
	l.Emit(int('-'))

	return int('-')
}

func startWithXx(l *lexer.L) int {
	if l.Peek() == '\'' {
		l.Next()
		scanHex(l)
		if l.Peek() == '\'' {
			l.Next()
			l.Emit(hexLit)
			return hexLit
		} else {
			l.Emit(invalid)
		}
		return invalid
	}

	return scanIdentifier(l)
}

func scanHex(l *lexer.L) {
	for {
		ch := l.Next()
		if !isHex(ch) {
			l.Rewind()
			return
		}
	}
}

func isHex(ch rune) bool {
	return ch >= '0' && ch <= '9' ||
		ch >= 'a' && ch <= 'f' ||
		ch >= 'A' && ch <= 'F'
}

func startWithBb(l *lexer.L) int {
	if l.Peek() == '\'' {
		l.Next()
		scanBit(l)
		if l.Peek() == '\'' {
			l.Next()
			l.Emit(bitLit)
			return bitLit
		} else {
			l.Emit(invalid)
		}
		return invalid
	}

	return scanIdentifier(l)
}

func scanBit(l *lexer.L) {
	for {
		ch := l.Next()
		if ch != '0' && ch != '1' {
			l.Rewind()
			return
		}
	}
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
	ch0 := l.Next()

	tok := intLit
	if ch0 == '0' {
		tok = intLit
		ch1 := l.Peek()
		switch {
		case ch1 >= '0' && ch1 <= '7':
			l.Next()
			scanOct(l)
		case ch1 == 'x' || ch1 == 'X':
			l.Next()
			p1 := len(l.Current())
			scanHex(l)
			p2 := len(l.Current())
			// 0x, 0x7fz3 are identifier
			if p1 == p2 || isDigit(l.Peek()) {
				return scanIdentifier(l)
			}
			tok = hexLit
		case ch1 == 'b':
			l.Next()
			p1 := len(l.Current())
			scanBit(l)
			p2 := len(l.Current())
			// 0b, 0b123, 0b1ab are identifier
			if p1 == p2 || isDigit(l.Peek()) {
				return scanIdentifier(l)
			}
			tok = bitLit
		case ch1 == '.':
			tok = scanFloat(l)
			if tok == identifier {
				l.Emit(identifier)
				return identifier
			}
			l.Emit(tok)
			return tok
		case ch1 == 'B':
			return scanIdentifier(l)
		}
	}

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

func scanOct(l *lexer.L) {
	for {
		ch := l.Next()
		if ch < '0' || ch > '7' {
			l.Rewind()
			return
		}
	}
}

func scanQuotedIdent(l *lexer.L) int {
	l.Ignore()

	useBuf := false
	var buf bytes.Buffer

	for {
		ch := l.Next()
		if ch == lexer.EOFRune {
			l.Rewind()
			l.Emit(invalid)
			return invalid
		}

		if ch == '`' {
			end := len(l.Current())
			next := l.Next()
			if next != '`' {
				// Rewind would move back three bytes for a one-byte decoding error.
				if next == utf8.RuneError && len(l.Current()) == end+1 {
					l.Emit(invalid)
					return invalid
				}
				l.Rewind()
				if end == 1 {
					l.Emit(invalid)
					return invalid
				}
				if useBuf {
					l.EmitFromBuf(buf, quotedIdentifier)
				} else {
					l.Rewind()
					l.Emit(quotedIdentifier)
					l.Next()
					l.Ignore()
				}
				l.SetIdentDot(false)
				return quotedIdentifier
			}

			if !useBuf {
				useBuf = true
				buf.WriteString(l.Current()[:end-1])
			}
		}

		if useBuf {
			buf.WriteRune(ch)
		}
	}
}

func startString(l *lexer.L) int {
	return scanString(l)
}

func scanString(l *lexer.L) int {
	l.Rewind()
	ending := l.Next()
	l.Ignore()

	useBuf := false
	var buf bytes.Buffer

	for {
		ch := l.Next()
		if ch == lexer.EOFRune {
			l.Rewind()
			l.Emit(invalid)
			return invalid
		}

		if ch == ending {
			end := len(l.Current())
			next := l.Next()
			if next != ending {
				// Rewind would move back three bytes for a one-byte decoding error.
				if next == utf8.RuneError && len(l.Current()) == end+1 {
					l.Emit(invalid)
					return invalid
				}
				l.Rewind()
				if useBuf {
					l.EmitFromBuf(buf, stringLit)
				} else {
					l.Rewind()
					l.Emit(stringLit)
					l.Next()
					l.Ignore()
				}
				return stringLit
			}

			if !useBuf {
				useBuf = true
				buf.WriteString(l.Current()[:end-1])
			}
		}

		if useBuf {
			buf.WriteRune(ch)
		}
	}
}

// Implement the yyLexer interface expected by yyParse().
// See https://pkg.go.dev/modernc.org/goyacc#section-readme
func (l *SQLLexer) Lex(lval *yySymType) int {
	tok, done := l.NextToken()

	if done {
		return 0
	}

	token := tok.Type
	if tok.Type == identifier {
		lval.ident = tok.Value
		if kw := isTokenKeyword(l, tok); kw != 0 {
			token = kw
		}
	}

	switch token {
	case intLit:
		n, err := toInt(tok.Value)
		if err != nil {
			return invalid
		}
		lval.literal = n
		return intLit
	case floatLit:
		f, err := toFloat(tok.Value)
		if err != nil {
			return invalid
		}
		lval.literal = f
		return floatLit
	case hexLit:
		h, err := toHex(tok.Value)
		if err != nil {
			return invalid
		}
		lval.literal = float64(h)
		return floatLit
	case bitLit:
		b, err := toBit(tok.Value)
		if err != nil {
			return invalid
		}
		lval.literal = float64(b)
		return floatLit
	case null:
		lval.literal = nil
		return null
	case stringLit:
		lval.ident = tok.Value
		return stringLit
	case quotedIdentifier:
		lval.ident = tok.Value
		return identifier
	case formulaString:
		lval.ident = tok.Value
		return formulaString
	}

	return token
}

func (l *SQLLexer) Error(s string) {
	l.err = errors.New(s)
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

func toHex(str string) (int64, error) {
	return ParseHexStr(str)
}

func toBit(str string) (int64, error) {
	return ParseBitStr(str)
}

func ParseHexStr(s string) (int64, error) {
	if len(s) == 0 {
		return 0, fmt.Errorf("invalid empty string for parsing hexadecimal literal")
	}

	if s[0] == 'x' || s[0] == 'X' {
		// format is x'val' or X'val'
		s = strings.Trim(s[1:], "'")
		if len(s)%2 != 0 {
			return 0, fmt.Errorf("invalid hexadecimal format, must even numbers, but %d", len(s))
		}
	} else if strings.HasPrefix(s, "0x") {
		s = s[2:]
	} else {
		return 0, fmt.Errorf("invalid hexadecimal format %s", s)
	}

	if len(s) == 0 {
		return 0, nil
	}

	if len(s)%2 != 0 {
		s = "0" + s
	}

	value, err := strconv.ParseInt(s, 16, 64)
	if err != nil {
		return 0, err
	}
	return value, nil
}

func ParseBitStr(s string) (int64, error) {
	if len(s) == 0 {
		return 0, fmt.Errorf("invalid empty string for parsing bit type")
	}

	if s[0] == 'b' || s[0] == 'B' {
		// format is b'val' or B'val'
		s = strings.Trim(s[1:], "'")
	} else if strings.HasPrefix(s, "0b") {
		s = s[2:]
	} else {
		// here means format is not b'val', B'val' or 0bval.
		return 0, fmt.Errorf("invalid bit type format %s", s)
	}

	if len(s) == 0 {
		return 0, nil
	}

	value, err := strconv.ParseInt(s, 2, 64)
	if err != nil {
		return 0, err
	}
	return value, nil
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
