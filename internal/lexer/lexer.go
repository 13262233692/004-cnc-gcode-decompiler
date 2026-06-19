package lexer

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode"
)

type TokenType int

const (
	TokenEOF TokenType = iota
	TokenWord
	TokenNumber
	TokenAddress
	TokenComment
	TokenNewline
	TokenPercent
	TokenSemicolon
	TokenLParen
	TokenRParen
)

type Token struct {
	Type    TokenType
	Literal string
	Line    int
	Pos     int
}

type Lexer struct {
	reader    *bufio.Reader
	line      int
	pos       int
	curLine   strings.Builder
}

func NewLexer(r io.Reader) *Lexer {
	return &Lexer{
		reader: bufio.NewReaderSize(r, 64*1024),
		line:   1,
		pos:    0,
	}
}

func (l *Lexer) NextToken() (Token, error) {
	for {
		r, _, err := l.reader.ReadRune()
		if err != nil {
			if err == io.EOF {
				return Token{Type: TokenEOF, Line: l.line, Pos: l.pos}, nil
			}
			return Token{}, err
		}
		l.pos++

		switch {
		case r == '\n':
			l.line++
			l.pos = 0
			l.curLine.Reset()
			return Token{Type: TokenNewline, Literal: "\n", Line: l.line - 1, Pos: l.pos}, nil
		case r == '\r':
			continue
		case r == '%':
			return Token{Type: TokenPercent, Literal: "%", Line: l.line, Pos: l.pos}, nil
		case r == ';':
			comment, err := l.readUntilNewline()
			if err != nil && err != io.EOF {
				return Token{}, err
			}
			return Token{Type: TokenComment, Literal: strings.TrimSpace(comment), Line: l.line, Pos: l.pos}, nil
		case r == '(':
			comment, err := l.readUntilRune(')')
			if err != nil && err != io.EOF {
				return Token{}, err
			}
			return Token{Type: TokenComment, Literal: strings.TrimSpace(comment), Line: l.line, Pos: l.pos}, nil
		case unicode.IsSpace(r):
			continue
		case unicode.IsLetter(r):
			word := l.readWord(r)
			return Token{Type: TokenAddress, Literal: strings.ToUpper(word), Line: l.line, Pos: l.pos - len(word)}, nil
		case unicode.IsDigit(r) || r == '.' || r == '-' || r == '+':
			num := l.readNumber(r)
			return Token{Type: TokenNumber, Literal: num, Line: l.line, Pos: l.pos - len(num)}, nil
		default:
			return Token{Type: TokenWord, Literal: string(r), Line: l.line, Pos: l.pos}, nil
		}
	}
}

func (l *Lexer) readWord(first rune) string {
	var sb strings.Builder
	sb.WriteRune(first)
	for {
		r, _, err := l.reader.ReadRune()
		if err != nil {
			break
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			sb.WriteRune(r)
			l.pos++
		} else {
			l.reader.UnreadRune()
			break
		}
	}
	return sb.String()
}

func (l *Lexer) readNumber(first rune) string {
	var sb strings.Builder
	sb.WriteRune(first)
	hasDot := first == '.'
	for {
		r, _, err := l.reader.ReadRune()
		if err != nil {
			break
		}
		if unicode.IsDigit(r) {
			sb.WriteRune(r)
			l.pos++
		} else if r == '.' && !hasDot {
			sb.WriteRune(r)
			hasDot = true
			l.pos++
		} else {
			l.reader.UnreadRune()
			break
		}
	}
	return sb.String()
}

func (l *Lexer) readUntilNewline() (string, error) {
	var sb strings.Builder
	for {
		r, _, err := l.reader.ReadRune()
		if err != nil {
			return sb.String(), err
		}
		if r == '\n' {
			l.line++
			l.pos = 0
			l.reader.UnreadRune()
			return sb.String(), nil
		}
		sb.WriteRune(r)
		l.pos++
	}
}

func (l *Lexer) readUntilRune(end rune) (string, error) {
	var sb strings.Builder
	for {
		r, _, err := l.reader.ReadRune()
		if err != nil {
			return sb.String(), err
		}
		l.pos++
		if r == end {
			return sb.String(), nil
		}
		if r == '\n' {
			l.line++
			l.pos = 0
		}
		sb.WriteRune(r)
	}
}

func ParseFloat(s string) (float64, error) {
	return strconv.ParseFloat(s, 64)
}

func ParseInt(s string) (int, error) {
	return strconv.Atoi(s)
}

type GCodeBlock struct {
	LineNumber int
	RawLine    string
	Words      map[string]float64
	Comment    string
	GCode      []int
	MCode      []int
}

func ParseBlock(raw string) (*GCodeBlock, error) {
	block := &GCodeBlock{
		RawLine: raw,
		Words:   make(map[string]float64),
	}

	raw = strings.TrimSpace(raw)
	if raw == "" {
		return block, nil
	}

	if strings.HasPrefix(raw, "(") && strings.HasSuffix(raw, ")") {
		block.Comment = strings.TrimSpace(raw[1 : len(raw)-1])
		return block, nil
	}
	if strings.HasPrefix(raw, ";") {
		block.Comment = strings.TrimSpace(raw[1:])
		return block, nil
	}

	i := 0
	for i < len(raw) {
		ch := raw[i]

		if ch == '(' {
			end := strings.IndexByte(raw[i:], ')')
			if end != -1 {
				block.Comment = strings.TrimSpace(raw[i+1 : i+end])
				i += end + 1
			} else {
				block.Comment = strings.TrimSpace(raw[i+1:])
				i = len(raw)
			}
			continue
		}
		if ch == ';' {
			block.Comment = strings.TrimSpace(raw[i+1:])
			break
		}
		if ch == '%' {
			i++
			continue
		}

		if unicode.IsSpace(rune(ch)) {
			i++
			continue
		}

		if unicode.IsLetter(rune(ch)) {
			addr := strings.ToUpper(string(ch))
			i++
			numStart := i
			for i < len(raw) && (unicode.IsDigit(rune(raw[i])) || raw[i] == '.' || raw[i] == '-' || raw[i] == '+') {
				i++
			}
			numStr := raw[numStart:i]
			if numStr != "" {
				val, err := strconv.ParseFloat(numStr, 64)
				if err == nil {
					block.Words[addr] = val

					if addr == "G" {
						block.GCode = append(block.GCode, int(val))
					} else if addr == "M" {
						block.MCode = append(block.MCode, int(val))
					}
				}
			}
			continue
		}

		i++
	}

	return block, nil
}

func (b *GCodeBlock) HasGCode(code int) bool {
	for _, g := range b.GCode {
		if g == code {
			return true
		}
	}
	return false
}

func (b *GCodeBlock) HasMCode(code int) bool {
	for _, m := range b.MCode {
		if m == code {
			return true
		}
	}
	return false
}

func (b *GCodeBlock) Get(addr string) (float64, bool) {
	val, ok := b.Words[strings.ToUpper(addr)]
	return val, ok
}

func (b *GCodeBlock) String() string {
	return fmt.Sprintf("Line %d: G=%v M=%v Words=%v Comment=%q",
		b.LineNumber, b.GCode, b.MCode, b.Words, b.Comment)
}
