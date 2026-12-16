package profiler

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/Medhansh404/seismo/internal/model"
)

const (
	sqlDefaultMaxRows = 100
	sqlHardMaxRows    = 500
)

// QueryResult holds tabular rows returned by QuerySpans.
type QueryResult struct {
	Columns   []string `json:"columns"`
	Rows      [][]any  `json:"rows"`
	RowCount  int      `json:"row_count"`
	Truncated bool     `json:"truncated"`
}

type sqlColType int

const (
	sqlTypeString sqlColType = iota
	sqlTypeInt
	sqlTypeFloat
)

type sqlColSpec struct {
	name string
	typ  sqlColType
	get  func(model.SpanHeader) any
}

var sqlAllColumns = []sqlColSpec{
	{name: "span_id", typ: sqlTypeString, get: func(s model.SpanHeader) any { return s.SpanID }},
	{name: "trace_id", typ: sqlTypeString, get: func(s model.SpanHeader) any { return s.TraceID }},
	{name: "parent_span_id", typ: sqlTypeString, get: func(s model.SpanHeader) any { return s.ParentSpanID }},
	{name: "name", typ: sqlTypeString, get: func(s model.SpanHeader) any { return s.Name }},
	{name: "kind", typ: sqlTypeString, get: func(s model.SpanHeader) any { return string(s.Kind) }},
	{name: "model", typ: sqlTypeString, get: func(s model.SpanHeader) any { return s.Model }},
	{name: "provider", typ: sqlTypeString, get: func(s model.SpanHeader) any { return s.Provider }},
	{name: "workflow_node", typ: sqlTypeString, get: func(s model.SpanHeader) any { return s.WorkflowNode }},
	{name: "status", typ: sqlTypeString, get: func(s model.SpanHeader) any { return string(s.Status) }},
	{name: "error_signature", typ: sqlTypeString, get: func(s model.SpanHeader) any { return s.ErrorSignature }},
	{name: "duration_ms", typ: sqlTypeFloat, get: func(s model.SpanHeader) any { return float64(s.Duration()) / float64(time.Millisecond) }},
	{name: "ttft_ms", typ: sqlTypeFloat, get: func(s model.SpanHeader) any { return s.TTFTMs }},
	{name: "input_tokens", typ: sqlTypeInt, get: func(s model.SpanHeader) any { return s.Tokens.Input }},
	{name: "output_tokens", typ: sqlTypeInt, get: func(s model.SpanHeader) any { return s.Tokens.Output }},
	{name: "reasoning_tokens", typ: sqlTypeInt, get: func(s model.SpanHeader) any { return s.Tokens.Reasoning }},
	{name: "cached_tokens", typ: sqlTypeInt, get: func(s model.SpanHeader) any { return s.Tokens.CachedInput }},
	{name: "total_tokens", typ: sqlTypeInt, get: func(s model.SpanHeader) any { return s.Tokens.Total() }},
	{name: "cache_hit_ratio", typ: sqlTypeFloat, get: func(s model.SpanHeader) any { return s.Tokens.CacheHitRatio() }},
	{name: "cost_usd", typ: sqlTypeFloat, get: func(s model.SpanHeader) any { return s.CostUSD }},
	{name: "start_time", typ: sqlTypeString, get: func(s model.SpanHeader) any { return sqlFormatTime(s.StartTime) }},
	{name: "end_time", typ: sqlTypeString, get: func(s model.SpanHeader) any { return sqlFormatTime(s.EndTime) }},
}

var sqlColumnMap = func() map[string]sqlColSpec {
	m := make(map[string]sqlColSpec, len(sqlAllColumns))
	for _, c := range sqlAllColumns {
		m[c.name] = c
	}
	return m
}()

var sqlMutatingKeywords = map[string]bool{
	"INSERT": true,
	"UPDATE": true,
	"DELETE": true,
	"DROP":   true,
	"ALTER":  true,
	"CREATE": true,
	"ATTACH": true,
	"PRAGMA": true,
}

func sqlFormatTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

type sqlTokKind int

const (
	sqlTokIdent sqlTokKind = iota
	sqlTokString
	sqlTokNumber
	sqlTokOp
	sqlTokComma
	sqlTokLParen
	sqlTokRParen
	sqlTokStar
	sqlTokSemicolon
	sqlTokMinus
)

type sqlToken struct {
	kind sqlTokKind
	val  string
}

func sqlTokenize(input string) ([]sqlToken, error) {
	var tokens []sqlToken
	i := 0
	n := len(input)
	for i < n {
		ch := input[i]
		if unicode.IsSpace(rune(ch)) {
			i++
			continue
		}
		if ch == '\'' {
			var sb strings.Builder
			i++
			closed := false
			for i < n {
				if input[i] == '\'' {
					if i+1 < n && input[i+1] == '\'' {
						sb.WriteByte('\'')
						i += 2
						continue
					}
					closed = true
					i++
					break
				}
				sb.WriteByte(input[i])
				i++
			}
			if !closed {
				return nil, errors.New("unterminated string literal")
			}
			tokens = append(tokens, sqlToken{kind: sqlTokString, val: sb.String()})
			continue
		}
		if ch >= '0' && ch <= '9' {
			start := i
			hasDot := false
			for i < n && ((input[i] >= '0' && input[i] <= '9') || (input[i] == '.' && !hasDot)) {
				if input[i] == '.' {
					hasDot = true
				}
				i++
			}
			tokens = append(tokens, sqlToken{kind: sqlTokNumber, val: input[start:i]})
			continue
		}
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_' {
			start := i
			for i < n && ((input[i] >= 'a' && input[i] <= 'z') || (input[i] >= 'A' && input[i] <= 'Z') || (input[i] >= '0' && input[i] <= '9') || input[i] == '_') {
				i++
			}
			tokens = append(tokens, sqlToken{kind: sqlTokIdent, val: input[start:i]})
			continue
		}
		if i+1 < n {
			two := input[i : i+2]
			if two == "!=" || two == "<>" || two == "<=" || two == ">=" {
				tokens = append(tokens, sqlToken{kind: sqlTokOp, val: two})
				i += 2
				continue
			}
		}
		switch ch {
		case '=', '<', '>':
			tokens = append(tokens, sqlToken{kind: sqlTokOp, val: string(ch)})
		case ',':
			tokens = append(tokens, sqlToken{kind: sqlTokComma, val: ","})
		case '(':
			tokens = append(tokens, sqlToken{kind: sqlTokLParen, val: "("})
		case ')':
			tokens = append(tokens, sqlToken{kind: sqlTokRParen, val: ")"})
		case '*':
			tokens = append(tokens, sqlToken{kind: sqlTokStar, val: "*"})
		case ';':
			tokens = append(tokens, sqlToken{kind: sqlTokSemicolon, val: ";"})
		case '-':
			tokens = append(tokens, sqlToken{kind: sqlTokMinus, val: "-"})
		default:
			return nil, fmt.Errorf("unexpected character %q", ch)
		}
		i++
	}
	return tokens, nil
}

func sqlValidateReadOnly(tokens []sqlToken) ([]sqlToken, error) {
	if len(tokens) == 0 {
		return nil, errors.New("empty SQL query")
	}
	if tokens[len(tokens)-1].kind == sqlTokSemicolon {
		tokens = tokens[:len(tokens)-1]
	}
	if len(tokens) == 0 {
		return nil, errors.New("empty SQL query")
	}
	if tokens[0].kind != sqlTokIdent || strings.ToUpper(tokens[0].val) != "SELECT" {
		return nil, errors.New("only read-only SELECT queries are allowed")
	}
	for _, tok := range tokens {
		if tok.kind == sqlTokSemicolon {
			return nil, errors.New("multi-statement queries are not allowed")
		}
		if tok.kind == sqlTokIdent && sqlMutatingKeywords[strings.ToUpper(tok.val)] {
			return nil, fmt.Errorf("mutating keyword %q is not allowed", strings.ToUpper(tok.val))
		}
	}
	return tokens, nil
}

type sqlSelectItem struct {
	star  bool
	aggFn string
	col   string
	alias string
}

func (s sqlSelectItem) outputName() string {
	if s.alias != "" {
		return s.alias
	}
	if s.aggFn != "" {
		return fmt.Sprintf("%s(%s)", strings.ToLower(s.aggFn), s.col)
	}
	return s.col
}

type sqlOrderItem struct {
	aggFn string
	col   string
	desc  bool
}

type sqlExpr struct {
	op    string
	left  *sqlExpr
	right *sqlExpr
	col   string
	val   any
}

type sqlQueryAST struct {
	items   []sqlSelectItem
	where   *sqlExpr
	groupBy []string
	orderBy []sqlOrderItem
	limit   *int
}

type sqlParser struct {
	tokens []sqlToken
	pos    int
}

func (p *sqlParser) peek() (sqlToken, bool) {
	if p.pos >= len(p.tokens) {
		return sqlToken{}, false
	}
	return p.tokens[p.pos], true
}

func (p *sqlParser) next() (sqlToken, bool) {
	if p.pos >= len(p.tokens) {
		return sqlToken{}, false
	}
	tok := p.tokens[p.pos]
	p.pos++
	return tok, true
}

func (p *sqlParser) matchKeyword(kw string) bool {
	tok, ok := p.peek()
	if ok && tok.kind == sqlTokIdent && strings.EqualFold(tok.val, kw) {
		p.pos++
		return true
	}
	return false
}

func (p *sqlParser) parse() (*sqlQueryAST, error) {
	if !p.matchKeyword("SELECT") {
		return nil, errors.New("expected SELECT")
	}
	items, err := p.parseSelectItems()
	if err != nil {
		return nil, err
	}
	if !p.matchKeyword("FROM") {
		return nil, errors.New("expected FROM")
	}
	tbl, ok := p.next()
	if !ok || tbl.kind != sqlTokIdent {
		return nil, errors.New("expected table name after FROM")
	}
	if !strings.EqualFold(tbl.val, "spans") {
		return nil, fmt.Errorf("unknown table %q: only \"spans\" is supported", tbl.val)
	}

	q := &sqlQueryAST{items: items}
	if p.matchKeyword("WHERE") {
		expr, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		q.where = expr
	}
	if p.matchKeyword("GROUP") {
		if !p.matchKeyword("BY") {
			return nil, errors.New("expected BY after GROUP")
		}
		cols, err := p.parseColList()
		if err != nil {
			return nil, err
		}
		q.groupBy = cols
	}
	if p.matchKeyword("ORDER") {
		if !p.matchKeyword("BY") {
			return nil, errors.New("expected BY after ORDER")
		}
		order, err := p.parseOrderBy()
		if err != nil {
			return nil, err
		}
		q.orderBy = order
	}
	if p.matchKeyword("LIMIT") {
		lim, err := p.parseLimit()
		if err != nil {
			return nil, err
		}
		q.limit = &lim
	}
	if tok, ok := p.peek(); ok {
		return nil, fmt.Errorf("unexpected token %q", tok.val)
	}
	if err := sqlValidateAST(q); err != nil {
		return nil, err
	}
	return q, nil
}

func (p *sqlParser) parseSelectItems() ([]sqlSelectItem, error) {
	var items []sqlSelectItem
	for {
		tok, ok := p.next()
		if !ok {
			return nil, errors.New("expected select item")
		}
		var item sqlSelectItem
		if tok.kind == sqlTokStar {
			item.star = true
		} else if tok.kind == sqlTokIdent {
			if nextTok, ok := p.peek(); ok && nextTok.kind == sqlTokLParen {
				aggFn := strings.ToUpper(tok.val)
				if !sqlIsAggFunc(aggFn) {
					return nil, fmt.Errorf("unsupported function %q", tok.val)
				}
				p.pos++
				argTok, ok := p.next()
				if !ok {
					return nil, fmt.Errorf("expected argument for %s", aggFn)
				}
				if argTok.kind == sqlTokStar {
					if aggFn != "COUNT" {
						return nil, fmt.Errorf("%s(*) is not supported", aggFn)
					}
					item.col = "*"
				} else if argTok.kind == sqlTokIdent {
					col := strings.ToLower(argTok.val)
					if _, exists := sqlColumnMap[col]; !exists {
						return nil, fmt.Errorf("unknown column %q", argTok.val)
					}
					item.col = col
				} else {
					return nil, fmt.Errorf("invalid argument %q for %s", argTok.val, aggFn)
				}
				rp, ok := p.next()
				if !ok || rp.kind != sqlTokRParen {
					return nil, fmt.Errorf("expected ) after %s argument", aggFn)
				}
				item.aggFn = aggFn
			} else {
				col := strings.ToLower(tok.val)
				if _, exists := sqlColumnMap[col]; !exists {
					return nil, fmt.Errorf("unknown column %q", tok.val)
				}
				item.col = col
			}
			if p.matchKeyword("AS") {
				aliasTok, ok := p.next()
				if !ok || aliasTok.kind != sqlTokIdent {
					return nil, errors.New("expected alias after AS")
				}
				item.alias = aliasTok.val
			}
		} else {
			return nil, fmt.Errorf("unexpected token %q in SELECT list", tok.val)
		}
		items = append(items, item)
		if nextTok, ok := p.peek(); ok && nextTok.kind == sqlTokComma {
			p.pos++
			continue
		}
		break
	}
	return items, nil
}

func (p *sqlParser) parseOr() (*sqlExpr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.matchKeyword("OR") {
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &sqlExpr{op: "OR", left: left, right: right}
	}
	return left, nil
}

func (p *sqlParser) parseAnd() (*sqlExpr, error) {
	left, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for p.matchKeyword("AND") {
		right, err := p.parsePrimary()
		if err != nil {
			return nil, err
		}
		left = &sqlExpr{op: "AND", left: left, right: right}
	}
	return left, nil
}

func (p *sqlParser) parsePrimary() (*sqlExpr, error) {
	if tok, ok := p.peek(); ok && tok.kind == sqlTokLParen {
		p.pos++
		expr, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		rp, ok := p.next()
		if !ok || rp.kind != sqlTokRParen {
			return nil, errors.New("expected closing ) in WHERE clause")
		}
		return expr, nil
	}
	colTok, ok := p.next()
	if !ok || colTok.kind != sqlTokIdent {
		return nil, errors.New("expected column name in WHERE clause")
	}
	col := strings.ToLower(colTok.val)
	if _, exists := sqlColumnMap[col]; !exists {
		return nil, fmt.Errorf("unknown column %q", colTok.val)
	}
	opTok, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected operator after %q", colTok.val)
	}
	var op string
	if opTok.kind == sqlTokOp {
		op = opTok.val
	} else if opTok.kind == sqlTokIdent && strings.EqualFold(opTok.val, "LIKE") {
		op = "LIKE"
	} else {
		return nil, fmt.Errorf("unsupported operator %q", opTok.val)
	}
	val, err := p.parseLiteral()
	if err != nil {
		return nil, err
	}
	return &sqlExpr{op: op, col: col, val: val}, nil
}

func (p *sqlParser) parseLiteral() (any, error) {
	tok, ok := p.next()
	if !ok {
		return nil, errors.New("expected literal value")
	}
	if tok.kind == sqlTokString {
		return tok.val, nil
	}
	neg := false
	if tok.kind == sqlTokMinus {
		neg = true
		tok, ok = p.next()
		if !ok || tok.kind != sqlTokNumber {
			return nil, errors.New("expected numeric literal after -")
		}
	}
	if tok.kind == sqlTokNumber {
		f, err := strconv.ParseFloat(tok.val, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid number %q", tok.val)
		}
		if neg {
			f = -f
		}
		return f, nil
	}
	return nil, fmt.Errorf("expected string or numeric literal, got %q", tok.val)
}

func (p *sqlParser) parseColList() ([]string, error) {
	var cols []string
	for {
		tok, ok := p.next()
		if !ok || tok.kind != sqlTokIdent {
			return nil, errors.New("expected column name in GROUP BY")
		}
		col := strings.ToLower(tok.val)
		if _, exists := sqlColumnMap[col]; !exists {
			return nil, fmt.Errorf("unknown column %q", tok.val)
		}
		cols = append(cols, col)
		if nextTok, ok := p.peek(); ok && nextTok.kind == sqlTokComma {
			p.pos++
			continue
		}
		break
	}
	return cols, nil
}

func (p *sqlParser) parseOrderBy() ([]sqlOrderItem, error) {
	var items []sqlOrderItem
	for {
		tok, ok := p.next()
		if !ok || tok.kind != sqlTokIdent {
			return nil, errors.New("expected column or aggregate in ORDER BY")
		}
		var item sqlOrderItem
		if nextTok, ok := p.peek(); ok && nextTok.kind == sqlTokLParen {
			aggFn := strings.ToUpper(tok.val)
			if !sqlIsAggFunc(aggFn) {
				return nil, fmt.Errorf("unsupported function %q in ORDER BY", tok.val)
			}
			p.pos++
			argTok, ok := p.next()
			if !ok {
				return nil, fmt.Errorf("expected argument for %s in ORDER BY", aggFn)
			}
			if argTok.kind == sqlTokStar {
				if aggFn != "COUNT" {
					return nil, fmt.Errorf("%s(*) is not supported", aggFn)
				}
				item.col = "*"
			} else if argTok.kind == sqlTokIdent {
				col := strings.ToLower(argTok.val)
				if _, exists := sqlColumnMap[col]; !exists {
					return nil, fmt.Errorf("unknown column %q", argTok.val)
				}
				item.col = col
			} else {
				return nil, fmt.Errorf("invalid argument %q for %s", argTok.val, aggFn)
			}
			rp, ok := p.next()
			if !ok || rp.kind != sqlTokRParen {
				return nil, fmt.Errorf("expected ) after %s argument", aggFn)
			}
			item.aggFn = aggFn
		} else {
			item.col = tok.val
		}
		if p.matchKeyword("DESC") {
			item.desc = true
		} else {
			p.matchKeyword("ASC")
		}
		items = append(items, item)
		if nextTok, ok := p.peek(); ok && nextTok.kind == sqlTokComma {
			p.pos++
			continue
		}
		break
	}
	return items, nil
}

func (p *sqlParser) parseLimit() (int, error) {
	tok, ok := p.next()
	if !ok || tok.kind != sqlTokNumber {
		return 0, errors.New("expected non-negative integer after LIMIT")
	}
	n, err := strconv.Atoi(tok.val)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid LIMIT %q", tok.val)
	}
	return n, nil
}

func sqlIsAggFunc(fn string) bool {
	switch fn {
	case "COUNT", "SUM", "AVG", "MIN", "MAX":
		return true
	default:
		return false
	}
}

func sqlValidateAST(q *sqlQueryAST) error {
	hasAgg := false
	for _, it := range q.items {
		if it.aggFn != "" {
			hasAgg = true
			if (it.aggFn == "SUM" || it.aggFn == "AVG") && sqlColumnMap[it.col].typ == sqlTypeString {
				return fmt.Errorf("%s requires a numeric column, got %q", it.aggFn, it.col)
			}
		}
	}
	grouped := hasAgg || len(q.groupBy) > 0
	if grouped {
		groupSet := make(map[string]bool, len(q.groupBy))
		for _, g := range q.groupBy {
			groupSet[g] = true
		}
		for _, it := range q.items {
			if it.star {
				return errors.New("SELECT * cannot be combined with aggregates or GROUP BY")
			}
			if it.aggFn == "" && !groupSet[it.col] {
				return fmt.Errorf("column %q must appear in GROUP BY or an aggregate", it.col)
			}
		}
	}
	for _, ob := range q.orderBy {
		if ob.aggFn != "" {
			if !grouped {
				return fmt.Errorf("aggregate %s in ORDER BY requires grouped query", ob.aggFn)
			}
			if (ob.aggFn == "SUM" || ob.aggFn == "AVG") && sqlColumnMap[ob.col].typ == sqlTypeString {
				return fmt.Errorf("%s requires a numeric column, got %q", ob.aggFn, ob.col)
			}
		}
	}
	return nil
}

// QuerySpans executes a bounded, read-only SQL query over SpanHeader metadata.
func QuerySpans(trace *Trace, sqlQuery string, maxRows int) (*QueryResult, error) {
	if trace == nil {
		return nil, errors.New("trace is required")
	}
	tokens, err := sqlTokenize(strings.TrimSpace(sqlQuery))
	if err != nil {
		return nil, err
	}
	tokens, err = sqlValidateReadOnly(tokens)
	if err != nil {
		return nil, err
	}
	p := &sqlParser{tokens: tokens}
	ast, err := p.parse()
	if err != nil {
		return nil, err
	}

	filtered := make([]model.SpanHeader, 0, len(trace.Spans))
	for _, sp := range trace.Spans {
		if ast.where != nil {
			ok, err := sqlEvalExpr(ast.where, sp)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
		}
		filtered = append(filtered, sp)
	}

	hasAgg := len(ast.groupBy) > 0
	for _, it := range ast.items {
		if it.aggFn != "" {
			hasAgg = true
			break
		}
	}

	var cols []string
	var rows [][]any
	if hasAgg {
		cols, rows, err = sqlExecGrouped(ast, filtered)
	} else {
		cols, rows, err = sqlExecFlat(ast, filtered)
	}
	if err != nil {
		return nil, err
	}

	limit := maxRows
	if limit <= 0 {
		limit = sqlDefaultMaxRows
	}
	if limit > sqlHardMaxRows {
		limit = sqlHardMaxRows
	}
	if ast.limit != nil && *ast.limit < limit {
		limit = *ast.limit
	}

	truncated := false
	if len(rows) > limit {
		rows = rows[:limit]
		truncated = true
	}
	if rows == nil {
		rows = [][]any{}
	}
	return &QueryResult{
		Columns:   cols,
		Rows:      rows,
		RowCount:  len(rows),
		Truncated: truncated,
	}, nil
}

func sqlEvalExpr(e *sqlExpr, s model.SpanHeader) (bool, error) {
	switch e.op {
	case "AND":
		l, err := sqlEvalExpr(e.left, s)
		if err != nil || !l {
			return false, err
		}
		return sqlEvalExpr(e.right, s)
	case "OR":
		l, err := sqlEvalExpr(e.left, s)
		if err != nil || l {
			return l, err
		}
		return sqlEvalExpr(e.right, s)
	}

	spec := sqlColumnMap[e.col]
	colVal := spec.get(s)
	if e.op == "LIKE" {
		pat, ok := e.val.(string)
		if !ok {
			return false, errors.New("LIKE requires a string pattern")
		}
		return sqlMatchLike(fmt.Sprint(colVal), pat), nil
	}

	cmp, err := sqlCompareValues(colVal, e.val)
	if err != nil {
		return false, err
	}
	switch e.op {
	case "=":
		return cmp == 0, nil
	case "!=", "<>":
		return cmp != 0, nil
	case "<":
		return cmp < 0, nil
	case "<=":
		return cmp <= 0, nil
	case ">":
		return cmp > 0, nil
	case ">=":
		return cmp >= 0, nil
	default:
		return false, fmt.Errorf("unsupported operator %q", e.op)
	}
}

func sqlMatchLike(s, pattern string) bool {
	sr := []rune(strings.ToLower(s))
	pr := []rune(strings.ToLower(pattern))
	si, pi := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(sr) {
		if pi < len(pr) && (pr[pi] == '_' || pr[pi] == sr[si]) {
			si++
			pi++
		} else if pi < len(pr) && pr[pi] == '%' {
			starIdx = pi
			matchIdx = si
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < len(pr) && pr[pi] == '%' {
		pi++
	}
	return pi == len(pr)
}

func sqlToFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case int:
		return float64(x), true
	case float64:
		return x, true
	default:
		return 0, false
	}
}

func sqlCompareValues(a, b any) (int, error) {
	if a == nil && b == nil {
		return 0, nil
	}
	if a == nil {
		return -1, nil
	}
	if b == nil {
		return 1, nil
	}
	af, aNum := sqlToFloat(a)
	bf, bNum := sqlToFloat(b)
	if aNum && bNum {
		switch {
		case af < bf:
			return -1, nil
		case af > bf:
			return 1, nil
		default:
			return 0, nil
		}
	}
	as, aStr := a.(string)
	bs, bStr := b.(string)
	if aStr && bStr {
		return strings.Compare(as, bs), nil
	}
	return 0, fmt.Errorf("cannot compare %T with %T", a, b)
}

func sqlExecFlat(ast *sqlQueryAST, spans []model.SpanHeader) ([]string, [][]any, error) {
	expanded := make([]sqlSelectItem, 0, len(ast.items))
	for _, it := range ast.items {
		if it.star {
			for _, c := range sqlAllColumns {
				expanded = append(expanded, sqlSelectItem{col: c.name})
			}
		} else {
			expanded = append(expanded, it)
		}
	}

	cols := make([]string, len(expanded))
	aliasIdx := make(map[string]int, len(expanded))
	for i, it := range expanded {
		cols[i] = it.outputName()
		if it.alias != "" {
			aliasIdx[strings.ToLower(it.alias)] = i
		}
	}

	// Validate ORDER BY targets upfront even when zero rows match.
	for _, ob := range ast.orderBy {
		lower := strings.ToLower(ob.col)
		if _, isAlias := aliasIdx[lower]; !isAlias {
			if _, isCol := sqlColumnMap[lower]; !isCol {
				return nil, nil, fmt.Errorf("unknown ORDER BY column %q", ob.col)
			}
		}
	}

	rows := make([][]any, len(spans))
	sortKeys := make([][]any, len(spans))
	for i, sp := range spans {
		row := make([]any, len(expanded))
		for j, it := range expanded {
			row[j] = sqlColumnMap[it.col].get(sp)
		}
		rows[i] = row
		if len(ast.orderBy) > 0 {
			keys := make([]any, len(ast.orderBy))
			for k, ob := range ast.orderBy {
				lower := strings.ToLower(ob.col)
				if idx, ok := aliasIdx[lower]; ok {
					keys[k] = row[idx]
				} else {
					keys[k] = sqlColumnMap[lower].get(sp)
				}
			}
			sortKeys[i] = keys
		}
	}

	if len(ast.orderBy) > 0 {
		sqlSortRows(rows, sortKeys, ast.orderBy)
	}
	return cols, rows, nil
}

func sqlExecGrouped(ast *sqlQueryAST, spans []model.SpanHeader) ([]string, [][]any, error) {
	cols := make([]string, len(ast.items))
	aliasIdx := make(map[string]int, len(ast.items))
	nameIdx := make(map[string]int, len(ast.items))
	for i, it := range ast.items {
		cols[i] = it.outputName()
		nameIdx[strings.ToLower(cols[i])] = i
		if it.alias != "" {
			aliasIdx[strings.ToLower(it.alias)] = i
		}
	}

	groupSet := make(map[string]bool, len(ast.groupBy))
	for _, g := range ast.groupBy {
		groupSet[g] = true
	}
	for _, ob := range ast.orderBy {
		if ob.aggFn != "" {
			continue
		}
		lower := strings.ToLower(ob.col)
		if _, ok := aliasIdx[lower]; ok {
			continue
		}
		if _, ok := nameIdx[lower]; ok {
			continue
		}
		if !groupSet[lower] {
			return nil, nil, fmt.Errorf("unknown ORDER BY column %q", ob.col)
		}
	}

	type sqlGroup struct {
		keyVals []any
		spans   []model.SpanHeader
	}
	var groups []*sqlGroup
	if len(ast.groupBy) == 0 {
		groups = []*sqlGroup{{spans: spans}}
	} else {
		groupMap := make(map[string]*sqlGroup)
		for _, sp := range spans {
			vals := make([]any, len(ast.groupBy))
			var kb strings.Builder
			for i, gcol := range ast.groupBy {
				v := sqlColumnMap[gcol].get(sp)
				vals[i] = v
				if i > 0 {
					kb.WriteByte('\x00')
				}
				kb.WriteString(fmt.Sprint(v))
			}
			k := kb.String()
			grp, ok := groupMap[k]
			if !ok {
				grp = &sqlGroup{keyVals: vals}
				groupMap[k] = grp
				groups = append(groups, grp)
			}
			grp.spans = append(grp.spans, sp)
		}
	}

	rows := make([][]any, len(groups))
	sortKeys := make([][]any, len(groups))
	for i, grp := range groups {
		row := make([]any, len(ast.items))
		for j, it := range ast.items {
			if it.aggFn != "" {
				v, err := sqlComputeAgg(it.aggFn, it.col, grp.spans)
				if err != nil {
					return nil, nil, err
				}
				row[j] = v
			} else {
				row[j] = sqlColumnMap[it.col].get(grp.spans[0])
			}
		}
		rows[i] = row
		if len(ast.orderBy) > 0 {
			keys := make([]any, len(ast.orderBy))
			for k, ob := range ast.orderBy {
				if ob.aggFn != "" {
					v, err := sqlComputeAgg(ob.aggFn, ob.col, grp.spans)
					if err != nil {
						return nil, nil, err
					}
					keys[k] = v
					continue
				}
				lower := strings.ToLower(ob.col)
				if idx, ok := aliasIdx[lower]; ok {
					keys[k] = row[idx]
				} else if idx, ok := nameIdx[lower]; ok {
					keys[k] = row[idx]
				} else {
					keys[k] = sqlColumnMap[lower].get(grp.spans[0])
				}
			}
			sortKeys[i] = keys
		}
	}

	if len(ast.orderBy) > 0 {
		sqlSortRows(rows, sortKeys, ast.orderBy)
	}
	return cols, rows, nil
}

func sqlComputeAgg(fn, col string, spans []model.SpanHeader) (any, error) {
	switch fn {
	case "COUNT":
		if col == "*" {
			return int64(len(spans)), nil
		}
		spec := sqlColumnMap[col]
		var n int64
		for _, sp := range spans {
			v := spec.get(sp)
			if s, ok := v.(string); ok {
				if s != "" {
					n++
				}
			} else {
				n++
			}
		}
		return n, nil
	case "SUM":
		if len(spans) == 0 {
			return nil, nil
		}
		spec := sqlColumnMap[col]
		if spec.typ == sqlTypeInt {
			var sum int64
			for _, sp := range spans {
				sum += spec.get(sp).(int64)
			}
			return sum, nil
		}
		var sum float64
		for _, sp := range spans {
			f, _ := sqlToFloat(spec.get(sp))
			sum += f
		}
		return sum, nil
	case "AVG":
		if len(spans) == 0 {
			return nil, nil
		}
		spec := sqlColumnMap[col]
		var sum float64
		for _, sp := range spans {
			f, _ := sqlToFloat(spec.get(sp))
			sum += f
		}
		return sum / float64(len(spans)), nil
	case "MIN", "MAX":
		if len(spans) == 0 {
			return nil, nil
		}
		spec := sqlColumnMap[col]
		best := spec.get(spans[0])
		for _, sp := range spans[1:] {
			cur := spec.get(sp)
			cmp, err := sqlCompareValues(cur, best)
			if err != nil {
				return nil, err
			}
			if (fn == "MIN" && cmp < 0) || (fn == "MAX" && cmp > 0) {
				best = cur
			}
		}
		return best, nil
	default:
		return nil, fmt.Errorf("unsupported aggregate %q", fn)
	}
}

func sqlSortRows(rows [][]any, sortKeys [][]any, orderBy []sqlOrderItem) {
	indices := make([]int, len(rows))
	for i := range indices {
		indices[i] = i
	}
	sort.SliceStable(indices, func(i, j int) bool {
		ki, kj := sortKeys[indices[i]], sortKeys[indices[j]]
		for k, ob := range orderBy {
			cmp, err := sqlCompareValues(ki[k], kj[k])
			if err != nil || cmp == 0 {
				continue
			}
			if ob.desc {
				return cmp > 0
			}
			return cmp < 0
		}
		return false
	})
	sorted := make([][]any, len(rows))
	for i, idx := range indices {
		sorted[i] = rows[idx]
	}
	copy(rows, sorted)
}
