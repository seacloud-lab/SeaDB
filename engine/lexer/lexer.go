// This package provides a Lexer that functions similarly to Rob Pike's discussion
// about lexer design in this [talk](https://www.youtube.com/watch?v=HxaD_trXwRE).
//
// You can define your token types by using the `lexer.TokenType` type (`int`) via
//
//	const (
//	        StringToken lexer.TokenType = iota
//	        IntegerToken
//	        // etc...
//	)
//
// And then you define your own state functions (`lexer.StateFunc`) to handle
// analyzing the string.
//
//	func StringState(l *lexer.L) lexer.StateFunc {
//	        l.Next() // eat starting "
//	        l.Ignore() // drop current value
//	        while l.Peek() != '"' {
//	                l.Next()
//	        }
//	        l.Emit(StringToken)
//
//	        return SomeStateFunction
//	}
//
// This Lexer is meant to emit tokens in such a fashion that it can be consumed
// by go yacc.
package lexer

import (
	"bytes"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/dgraph-io/ristretto/z"
)

type StateFunc func(*L) StateFunc

const (
	EOFRune rune = -1
)

type Token struct {
	Type   int
	Value  string
	Start  int
	Offset int
}

type L struct {
	source          string
	start, position int
	startState      StateFunc
	Err             error
	tokens          chan Token
	ErrorHandler    func(e string)
	rewind          runeStack
	identifierDot   bool
	// closer is used to notify lex when Parse completes to avoid gorountine leaks.
	closer *z.Closer
}

// New creates a returns a lexer ready to parse the given source code.
func New(src string, start StateFunc) *L {
	return &L{
		source:        src,
		startState:    start,
		start:         0,
		position:      0,
		rewind:        newRuneStack(),
		identifierDot: false,
	}
}

// Start begins executing the Lexer in an asynchronous manner (using a goroutine).
func (l *L) Start() {
	l.closer = z.NewCloser(1)
	// Take half the string length as a buffer size.
	buffSize := len(l.source) / 2
	if buffSize <= 0 {
		buffSize = 1
	}
	l.tokens = make(chan Token, buffSize)
	go l.run()
}

// Stop stops executing the Lexer in an asynchronous manner (using a goroutine).
func (l *L) Stop() {
	l.closer.Signal()
	l.closer.Wait()
}

// Current returns the value being being analyzed at this moment.
func (l *L) Current() string {
	return l.source[l.start:l.position]
}

// Emit will receive a token type and push a new token with the current analyzed
// value into the tokens channel.
func (l *L) Emit(t int) {
	tok := Token{
		Type:   t,
		Value:  l.Current(),
		Start:  l.start,
		Offset: l.position,
	}
	select {
	case l.tokens <- tok:
	case <-l.closer.HasBeenClosed():
	}
	l.start = l.position
	l.rewind.clear()
}

// EmitFromBuf will receive a buf and a token type then push a new token with the current analyzed
// value into the tokens channel.
func (l *L) EmitFromBuf(buf bytes.Buffer, t int) {
	tok := Token{
		Type:   t,
		Value:  buf.String(),
		Start:  l.start,
		Offset: l.position,
	}
	select {
	case l.tokens <- tok:
	case <-l.closer.HasBeenClosed():
	}
	l.start = l.position
	l.rewind.clear()
}

// Ignore clears the rewind stack and then sets the current beginning position
// to the current position in the source which effectively ignores the section
// of the source being analyzed.
func (l *L) Ignore() {
	l.rewind.clear()
	l.start = l.position
}

// Peek performs a Next operation immediately followed by a Rewind returning the
// peeked rune.
func (l *L) Peek() rune {
	r := l.Next()
	l.Rewind()

	return r
}

// Rewind will take the last rune read (if any) and rewind back. Rewinds can
// occur more than once per call to Next but you can never rewind past the
// last point a token was emitted.
func (l *L) Rewind() {
	r := l.rewind.pop()
	if r > EOFRune {
		size := utf8.RuneLen(r)
		l.position -= size
		if l.position < l.start {
			l.position = l.start
		}
	}
}

// PopAll pops all rune which have beed pushed

func (l *L) PopAll() {
	for {
		if l.rewind.empty() {
			return
		}
		l.Rewind()
	}
}

// Next pulls the next rune from the Lexer and returns it, moving the position
// forward in the source.
func (l *L) Next() rune {
	var (
		r rune
		s int
	)
	str := l.source[l.position:]
	if len(str) == 0 {
		r, s = EOFRune, 0
	} else {
		r, s = utf8.DecodeRuneInString(str)
	}
	l.position += s
	l.rewind.push(r)

	return r
}

// Take receives a string containing all acceptable strings and will contine
// over each consecutive character in the source until a token not in the given
// string is encountered. This should be used to quickly pull token parts.
func (l *L) Take(chars string) {
	r := l.Next()
	for strings.ContainsRune(chars, r) {
		r = l.Next()
	}
	l.Rewind() // last next wasn't a match
}

// NextToken returns the next token from the lexer and a value to denote whether
// or not the token is finished.
func (l *L) NextToken() (*Token, bool) {
	if tok, ok := <-l.tokens; ok {
		return &tok, false
	} else {
		return nil, true
	}
}

func (l *L) GetTokens() []Token {
	var tokens []Token
	for {
		tok, ok := <-l.tokens
		if !ok {
			return tokens
		}
		tokens = append(tokens, tok)
	}
}

// Partial yyLexer implementation

func (l *L) Error(e string) {
	if l.ErrorHandler != nil {
		l.Err = errors.New(e)
		l.ErrorHandler(e)
	} else {
		panic(e)
	}
}

// Private methods

func (l *L) run() {
	defer func() {
		close(l.tokens)
		l.closer.Done()
	}()

	state := l.startState
	for state != nil {
		select {
		case <-l.closer.HasBeenClosed():
			return
		default:
			state = state(l)
		}
	}
}

// SetIdentDot sets identifierdot value

func (l *L) SetIdentDot(dot bool) {
	l.identifierDot = dot
}

// GetDot gets identifierdot value

func (l *L) GetIdentDot() bool {
	return l.identifierDot
}

// ReadByteByOffset reads a byte from offset

func (l *L) ReadByteByOffset(offset int) byte {
	return l.source[offset]
}

//Len returns the length of source

func (l *L) Len() int {
	return len(l.source)
}
