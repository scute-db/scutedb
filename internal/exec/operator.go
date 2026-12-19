package exec

import (
	"errors"
	"fmt"
	"strings"

	"github.com/scute-db/scutedb/internal/record"
	"github.com/scute-db/scutedb/internal/table"
)

type Row = table.Row

type Operator interface {
	Columns() []string
	Next() bool
	Row() Row
	Err() error
	Close() error
	Buffered() int
	explain() (string, []Operator)
}

func names(cols []record.Column) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.Name
	}
	return out
}

type scan struct {
	ctx    *Ctx
	t      *table.Table
	cols   []string
	open   func() (*table.Iterator, error)
	it     *table.Iterator
	row    Row
	err    error
	done   bool
	peak   int
	opened bool
}

func (s *scan) Columns() []string { return s.cols }
func (s *scan) Row() Row          { return s.row }
func (s *scan) Err() error        { return s.err }

func (s *scan) Buffered() int {
	if s.it == nil {
		return 0
	}
	return s.it.Buffered()
}

func (s *scan) Peak() int { return s.peak }

func (s *scan) finish(err error) bool {
	s.err, s.done, s.row = err, true, Row{}
	if s.it != nil {
		if cerr := s.it.Close(); s.err == nil {
			s.err = cerr
		}
	}
	return false
}

func (s *scan) Next() bool {
	if s.done {
		return false
	}
	if !s.opened {
		s.opened = true
		it, err := s.open()
		if err != nil {
			return s.finish(err)
		}
		s.it = it
	}
	for s.it.Next() {
		if b := s.it.Buffered(); b > s.peak {
			s.peak = b
		}
		r := s.it.Row()
		if !s.ctx.visible(r) {
			continue
		}
		s.row = r
		return true
	}
	return s.finish(s.it.Err())
}

func (s *scan) Close() error {
	if s.done {
		return nil
	}
	s.done, s.row = true, Row{}
	if s.it != nil {
		return s.it.Close()
	}
	return nil
}

type SeqScan struct{ scan }

func NewSeqScan(ctx *Ctx, t *table.Table) *SeqScan {
	def := t.Def()
	s := &SeqScan{scan{ctx: ctx, t: t, cols: names(def.Current().Columns)}}
	s.open = func() (*table.Iterator, error) {
		if err := ctx.onRead(t.Name(), "", nil, nil); err != nil {
			return nil, err
		}
		return t.Scan(ctx.tableCtx())
	}
	return s
}

func (s *SeqScan) explain() (string, []Operator) { return "SeqScan " + s.t.Name(), nil }

type Bound struct {
	Value     record.Value
	Inclusive bool
}

type Range struct {
	Prefix []record.Value
	Lo, Hi *Bound
}

type IndexScan struct {
	scan
	index  string
	lo, hi []byte
	text   string
}

func NewIndexScan(ctx *Ctx, t *table.Table, index string, r Range) (*IndexScan, error) {
	def := t.Def()
	ixd, ok := def.Index(index)
	if !ok {
		return nil, fmt.Errorf("%w: %q on table %q", table.ErrNoIndex, index, def.Name)
	}
	cur := def.Current()
	cols := make([]record.Column, len(ixd.Columns))
	for i, id := range ixd.Columns {
		p := cur.Position(id)
		if p < 0 {
			return nil, fmt.Errorf("%w: index %q uses column id %d", ErrNoColumn, ixd.Name, id)
		}
		cols[i] = cur.Columns[p]
	}
	lo, hi, text, err := encodeRange(cols, r)
	if err != nil {
		return nil, fmt.Errorf("index %q of %q: %w", ixd.Name, def.Name, err)
	}
	s := &IndexScan{scan: scan{ctx: ctx, t: t, cols: names(cur.Columns)}, index: ixd.Name, lo: lo, hi: hi, text: text}
	s.open = func() (*table.Iterator, error) {
		if err := ctx.onRead(t.Name(), s.index, s.lo, s.hi); err != nil {
			return nil, err
		}
		return t.ScanRange(ctx.tableCtx(), s.index, s.lo, s.hi)
	}
	return s, nil
}

func (s *IndexScan) Index() string { return s.index }

func (s *IndexScan) Bounds() ([]byte, []byte) {
	return append([]byte(nil), s.lo...), append([]byte(nil), s.hi...)
}

func (s *IndexScan) explain() (string, []Operator) {
	out := "IndexScan " + s.t.Name() + " using " + s.index
	if s.text != "" {
		out += " (" + s.text + ")"
	}
	return out, nil
}

func successor(prefix []byte) []byte {
	s := append([]byte(nil), prefix...)
	for i := len(s) - 1; i >= 0; i-- {
		if s[i] != 0xFF {
			s[i]++
			return s[:i+1]
		}
	}
	return nil
}

func encodeOne(col record.Column, v record.Value) ([]byte, error) {
	if v.IsNull() {
		return nil, fmt.Errorf("%w: column %q is compared with NULL, which matches nothing", ErrBadRange, col.Name)
	}
	b, err := record.EncodeKey([]record.Type{col.Type}, []record.Value{v})
	if err != nil {
		return nil, fmt.Errorf("%w: column %q: %w", ErrBadRange, col.Name, err)
	}
	return b, nil
}

func encodeRange(cols []record.Column, r Range) ([]byte, []byte, string, error) {
	k := len(r.Prefix)
	ranged := r.Lo != nil || r.Hi != nil
	if k > len(cols) || (ranged && k >= len(cols)) {
		return nil, nil, "", fmt.Errorf("%w: %d equal values and a range do not fit %d index columns", ErrBadRange, k, len(cols))
	}
	var prefix []byte
	var parts []string
	for i, v := range r.Prefix {
		b, err := encodeOne(cols[i], v)
		if err != nil {
			return nil, nil, "", err
		}
		prefix = append(prefix, b...)
		parts = append(parts, Eq(cols[i].Name, v).String())
	}
	var lo, hi []byte
	if k > 0 {
		lo, hi = prefix, successor(prefix)
	}
	if !ranged {
		return lo, hi, strings.Join(parts, " AND "), nil
	}
	col := cols[k]
	lo = append(append([]byte(nil), prefix...), record.KeyPresent)
	if r.Lo != nil {
		b, err := encodeOne(col, r.Lo.Value)
		if err != nil {
			return nil, nil, "", err
		}
		lo = append(append([]byte(nil), prefix...), b...)
		op := GT
		if r.Lo.Inclusive {
			op = GTE
		} else {
			lo = successor(lo)
		}
		parts = append(parts, Pred{Column: col.Name, Op: op, Value: r.Lo.Value}.String())
	}
	if r.Hi != nil {
		b, err := encodeOne(col, r.Hi.Value)
		if err != nil {
			return nil, nil, "", err
		}
		hi = append(append([]byte(nil), prefix...), b...)
		op := LT
		if r.Hi.Inclusive {
			op = LTE
			hi = successor(hi)
		}
		parts = append(parts, Pred{Column: col.Name, Op: op, Value: r.Hi.Value}.String())
	}
	return lo, hi, strings.Join(parts, " AND "), nil
}

type IndexEq struct {
	Index string
	Value record.Value
}

type BitmapAnd struct {
	scan
	terms []IndexEq
	text  []string
}

func NewBitmapAnd(ctx *Ctx, t *table.Table, terms []IndexEq) (*BitmapAnd, error) {
	if len(terms) == 0 {
		return nil, fmt.Errorf("%w: a bitmap AND needs at least one term", ErrBadQuery)
	}
	def := t.Def()
	cur := def.Current()
	s := &BitmapAnd{scan: scan{ctx: ctx, t: t, cols: names(cur.Columns)}}
	exprs := make([]table.Expr, len(terms))
	keys := make([][]byte, len(terms))
	for i, term := range terms {
		ixd, ok := def.Index(term.Index)
		if !ok {
			return nil, fmt.Errorf("%w: %q on table %q", table.ErrNoIndex, term.Index, def.Name)
		}
		p := cur.Position(ixd.Columns[0])
		if p < 0 {
			return nil, fmt.Errorf("%w: index %q uses column id %d", ErrNoColumn, ixd.Name, ixd.Columns[0])
		}
		k, err := encodeOne(cur.Columns[p], term.Value)
		if err != nil {
			return nil, fmt.Errorf("index %q of %q: %w", ixd.Name, def.Name, err)
		}
		term.Index = ixd.Name
		s.terms = append(s.terms, term)
		s.text = append(s.text, ixd.Name+": "+Eq(cur.Columns[p].Name, term.Value).String())
		exprs[i], keys[i] = table.Eq(ixd.Name, term.Value), k
	}
	s.open = func() (*table.Iterator, error) {
		for i, term := range s.terms {
			if err := ctx.onRead(t.Name(), term.Index, keys[i], successor(keys[i])); err != nil {
				return nil, err
			}
		}
		return t.Select(ctx.tableCtx(), table.And(exprs...))
	}
	return s, nil
}

func (s *BitmapAnd) explain() (string, []Operator) {
	return "BitmapAnd " + s.t.Name() + " (" + strings.Join(s.text, " AND ") + ")", nil
}

type Filter struct {
	child Operator
	preds []Pred
	bound []bound
	row   Row
	err   error
	done  bool
}

func NewFilter(child Operator, t *table.Table, preds []Pred) (*Filter, error) {
	if len(preds) == 0 {
		return nil, fmt.Errorf("%w: a filter needs at least one predicate", ErrBadQuery)
	}
	sc := schema{table: t.Name(), cols: columnsOf(child, t)}
	bs, err := sc.bind(preds)
	if err != nil {
		return nil, err
	}
	f := &Filter{child: child, bound: bs}
	for _, b := range bs {
		f.preds = append(f.preds, b.pred)
	}
	return f, nil
}

func columnsOf(child Operator, t *table.Table) []record.Column {
	all := t.Def().Current().Columns
	want := child.Columns()
	out := make([]record.Column, len(want))
	for i, n := range want {
		if p := position(all, n); p >= 0 {
			out[i] = all[p]
			continue
		}
		out[i] = record.Column{Name: n}
	}
	return out
}

func (f *Filter) Columns() []string { return f.child.Columns() }
func (f *Filter) Row() Row          { return f.row }
func (f *Filter) Err() error        { return f.err }
func (f *Filter) Buffered() int     { return f.child.Buffered() }

func (f *Filter) Next() bool {
	if f.done {
		return false
	}
	for f.child.Next() {
		r := f.child.Row()
		if holdsAll(f.bound, r.Values) {
			f.row = r
			return true
		}
	}
	f.done, f.row, f.err = true, Row{}, f.child.Err()
	return false
}

func (f *Filter) Close() error {
	f.done, f.row = true, Row{}
	return f.child.Close()
}

func (f *Filter) explain() (string, []Operator) {
	return "Filter (" + describe(f.preds) + ")", []Operator{f.child}
}

type Project struct {
	child Operator
	cols  []string
	pos   []int
	row   Row
}

func NewProject(child Operator, columns []string) (*Project, error) {
	if len(columns) == 0 {
		return nil, fmt.Errorf("%w: a projection needs at least one column", ErrBadQuery)
	}
	have := child.Columns()
	p := &Project{child: child}
	for _, c := range columns {
		i := -1
		for j, h := range have {
			if foldEqual(h, c) {
				i = j
				break
			}
		}
		if i < 0 {
			return nil, fmt.Errorf("%w: %q is not among %s", ErrNoColumn, c, strings.Join(have, ", "))
		}
		p.cols, p.pos = append(p.cols, have[i]), append(p.pos, i)
	}
	return p, nil
}

func (p *Project) Columns() []string { return p.cols }
func (p *Project) Row() Row          { return p.row }
func (p *Project) Err() error        { return p.child.Err() }
func (p *Project) Buffered() int     { return p.child.Buffered() }

func (p *Project) Next() bool {
	if !p.child.Next() {
		p.row = Row{}
		return false
	}
	r := p.child.Row()
	vals := make([]record.Value, len(p.pos))
	for i, j := range p.pos {
		vals[i] = r.Values[j]
	}
	p.row = Row{ID: r.ID, Header: r.Header, Values: vals}
	return true
}

func (p *Project) Close() error {
	p.row = Row{}
	return p.child.Close()
}

func (p *Project) explain() (string, []Operator) {
	return "Project (" + strings.Join(p.cols, ", ") + ")", []Operator{p.child}
}

type Limit struct {
	child Operator
	n     int
	seen  int
	row   Row
	err   error
	done  bool
}

func NewLimit(child Operator, n int) (*Limit, error) {
	if n < 0 {
		return nil, fmt.Errorf("%w: limit %d is negative", ErrBadQuery, n)
	}
	return &Limit{child: child, n: n}, nil
}

func (l *Limit) Columns() []string { return l.child.Columns() }
func (l *Limit) Row() Row          { return l.row }
func (l *Limit) Err() error        { return l.err }
func (l *Limit) Buffered() int     { return l.child.Buffered() }

func (l *Limit) Next() bool {
	if l.done {
		return false
	}
	if l.seen >= l.n {
		l.done, l.row = true, Row{}
		l.err = l.child.Close()
		return false
	}
	if !l.child.Next() {
		l.done, l.row, l.err = true, Row{}, l.child.Err()
		return false
	}
	l.seen++
	l.row = l.child.Row()
	return true
}

func (l *Limit) Close() error {
	l.done, l.row = true, Row{}
	return l.child.Close()
}

func (l *Limit) explain() (string, []Operator) {
	return fmt.Sprintf("Limit %d", l.n), []Operator{l.child}
}

func Explain(op Operator) string {
	var b strings.Builder
	var walk func(op Operator, depth int)
	walk = func(op Operator, depth int) {
		line, kids := op.explain()
		if depth > 0 {
			b.WriteString(strings.Repeat("  ", depth) + "-> ")
		}
		b.WriteString(line)
		b.WriteString("\n")
		for _, k := range kids {
			walk(k, depth+1)
		}
	}
	walk(op, 0)
	return b.String()
}

func Drain(op Operator) ([]Row, error) {
	var out []Row
	for op.Next() {
		out = append(out, op.Row())
	}
	return out, errors.Join(op.Err(), op.Close())
}
