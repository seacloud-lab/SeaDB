package parser

import (
	"bytes"
	"fmt"
	"os"
	"testing"

	"github.com/seafileltd/sea-db/engine/lexer"
)

type TestCase struct {
	in  string
	out interface{}
}

func TestMain(m *testing.M) {
	code := m.Run()
	os.Exit(code)
}

func TestFilter(t *testing.T) {
	table := []TestCase{
		{`/`, int('/')},
		{`+`, int('+')},
		{`>`, int('>')},
		{`<`, int('<')},
		{`(`, int('(')},
		{`)`, int(')')},
		{`;`, int(';')},
		{`,`, int(',')},
		{`&`, int('&')},
		{`%`, int('%')},
		{`|`, int('|')},
		{`!`, int('!')},
		{`=`, eq},
		{`>=`, ge},
		{`<=`, le},
		{`!=`, neq},
		{`<>`, neqSynonym},
		{`<<`, lsh},
		{`>>`, rsh},
		{`*`, int('*')},
		{`-`, int('-')},
		{`EXPLAIN`, explainKwd},
		{`SELECT`, selectKwd},
		{`DISTINCT`, distinct},
		{`AS`, as},
		{`FROM`, from},
		{`WHERE`, where},
		{`GROUP`, group},
		{`ORDER`, order},
		{`BY`, by},
		{`ASC`, asc},
		{`DESC`, desc},
		{`LIMIT`, limit},
		{`OFFSET`, offset},
		{`NOT`, not},
		{`IS`, is},
		{`AND`, and},
		{`OR`, or},
		{`LIKE`, like},
		{`ILIKE`, ilike},
		{`BETWEEN`, between},
		{`IN`, in},
		{`HAVING`, having},
		{`ESCAPE`, escape},
		{`ESCAPE`, escape},
		{`'''a'''`, stringLit},
		{`''a''`, stringLit},
		{`""a""`, stringLit},
		{"'a'\xff", invalid},
		{"'a''b'\xff", invalid},
		{`'a`, invalid},
		{`"a""`, invalid},
		{"0.2314", floatLit},
		{"1234567890123456789012345678901234567890", invalid}, //over flow
		{"132.313", floatLit},
		{"132.3e231", floatLit},
		{"132.3e-231", floatLit},
		{"001e-12", floatLit},
		{"23416", intLit},
		{"123test", identifier},
		{"0", intLit},
		{"0x3c26", floatLit},
		{"x'1C76734725455A'", floatLit},
		{"0b01", floatLit},
		{fmt.Sprintf("t1%c", 0), identifier},
		{".*", int('.')},       // `.`, `*`
		{".1_t_1_x", floatLit}, // `.1`, `_t_1_x`
		{"9e9e", floatLit},     // 9e9e = 9e9 + e
		{".1e", invalid},
		{".1e23", floatLit},    // `.1e23`
		{".123", floatLit},     // `.123`
		{".1*23", floatLit},    // `.1`, `*`, `23`
		{".1,23", floatLit},    // `.1`, `,`, `23`
		{".1 23", floatLit},    // `.1`, `23`
		{".1$23", floatLit},    // `.1`, `$23`
		{".1a23", floatLit},    // `.1`, `a23`
		{".1e23$23", floatLit}, // `.1e23`, `$23`
		{".1e23a23", floatLit}, // `.1e23`, `a23`
		{".1C23", floatLit},    // `.1`, `C23`
		{".1\u0081", floatLit}, // `.1`, `\u0081`
		{".1\uff34", floatLit}, // `.1`, `\uff34`
		{"``", invalid},
		{"`a``", invalid},
		{"`a``b", invalid},
		{"`a`\xff", invalid},
		{"`a``b`\xff", invalid},
		{`b''`, floatLit},
		{`b'0101'`, floatLit},
		{`0b0101`, floatLit},
		{"3.1efa", invalid},
		{".1efa", invalid},
		{"`quoted identifier`", identifier},
		{"'string ''''\"identifier'", stringLit},
		{"abs(abs(column)+1)", abs},
	}

	for _, v := range table {
		lex := lexer.New(v.in, scan)
		myLex := &SQLLexer{lex, bytes.Buffer{}, nil, nil}
		myLex.Start()
		lval := new(yySymType)
		out := myLex.Lex(lval)
		if out != v.out.(int) {
			t.Errorf("failed to assert %d != %d, input: %s", out, v.out, v.in)
		}
	}
}

func TestStringLiteral(t *testing.T) {
	for _, v := range []struct {
		in, out, nextIdent string
	}{
		{`'abc'`, "abc", ""},
		{`''`, "", ""},
		{`'O''Brien'`, "O'Brien", ""},
		{`'''a'`, "'a", ""},
		{`'a'''`, "a'", ""},
		{`'"a''"'`, `"a'"`, ""},
		{`"x""y"`, `x"y`, ""},
		{`""""`, `"`, ""},
		{"'原🙂'\ufffd列", "原🙂", "\ufffd列"},
		{"'''前🙂''中''后'''\ufffd列", "'前🙂'中'后'", "\ufffd列"},
		{"'a\xffb'", "a\xffb", ""},
		{"'a\xff''b\xff'", "a\xff'b\ufffd", ""},
	} {
		lex := lexer.New(v.in, scan)
		myLex := &SQLLexer{lex, bytes.Buffer{}, nil, nil}
		myLex.Start()
		lval := new(yySymType)
		if out := myLex.Lex(lval); out != stringLit || lval.ident != v.out {
			t.Errorf("input %q: got token %d value %q, want %q", v.in, out, lval.ident, v.out)
		}
		if v.nextIdent != "" {
			if out := myLex.Lex(lval); out != identifier || lval.ident != v.nextIdent {
				t.Errorf("input %q: got next token %d value %q, want identifier %q", v.in, out, lval.ident, v.nextIdent)
			}
		}
		if out := myLex.Lex(lval); out != 0 {
			t.Errorf("input %q: got extra token %d", v.in, out)
		}
		myLex.Stop()
	}
}

func TestQuotedIdentifier(t *testing.T) {
	for _, v := range []struct {
		in, out, nextIdent string
	}{
		{"`abc`", "abc", ""},
		{"`a``b`", "a`b", ""},
		{"````", "`", ""},
		{"`a```", "a`", ""},
		{"```a`", "`a", ""},
		{"`Bob's ``Display Name```", "Bob's `Display Name`", ""},
		{"`a``b` c", "a`b", "c"},
		{"`a``b`c", "a`b", "c"},
		{"`前``🙂`列", "前`🙂", "列"},
		{"`a\xffb`", "a\xffb", ""},
		{"`a\xff``b\xff`", "a\xff`b\ufffd", ""},
	} {
		lex := lexer.New(v.in, scan)
		myLex := &SQLLexer{lex, bytes.Buffer{}, nil, nil}
		myLex.Start()
		lval := new(yySymType)
		if out := myLex.Lex(lval); out != identifier || lval.ident != v.out {
			t.Errorf("input %q: got token %d value %q, want %q", v.in, out, lval.ident, v.out)
		}
		if v.nextIdent != "" {
			if out := myLex.Lex(lval); out != identifier || lval.ident != v.nextIdent {
				t.Errorf("input %q: got next token %d value %q, want identifier %q", v.in, out, lval.ident, v.nextIdent)
			}
		}
		if out := myLex.Lex(lval); out != 0 {
			t.Errorf("input %q: got extra token %d", v.in, out)
		}
		myLex.Stop()
	}
}
