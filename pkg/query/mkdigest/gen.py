# Generates ../statement_digest_tokens.go: MySQL 8.4's token numbers and
# keyword spellings, which statement digests hash and print.
#
# Run it in a directory holding MySQL 8.4's sql/sql_yacc.yy,
# sql/sql_hints.yy and sql/lex.h (from the mysql-server source tree, tag
# mysql-8.4.x), then move statement_digest_tokens.go into pkg/query and
# run gofmt on it. Check the result with TestStatementDigestMatchesMySQL.
import re, sys
yy = open('sql_yacc.yy').read()
toks = {}
for m in re.finditer(r'^%token(?:<[^>]*>)?\s+(\w+)\s+(\d+)', yy, re.M):
    toks[m.group(1)] = int(m.group(2))
hy = open('sql_hints.yy').read()
for m in re.finditer(r'^%token(?:<[^>]*>)?\s+(\w+)\s+(\d+)', hy, re.M):
    toks[m.group(1)] = int(m.group(2))
# unnumbered tokens?
for m in re.finditer(r'^%token(?:<[^>]*>)?\s+(\w+)\s*(?:/\*.*)?$', yy, re.M):
    print('UNNUMBERED', m.group(1), file=sys.stderr)
lex = open('lex.h').read()
syms = []
for m in re.finditer(r'\{(SYM|SYM_FN|SYM_HK|SYM_H)\("([^"]+)",\s*(\w+)\)\}', lex):
    syms.append((m.group(1), m.group(2), m.group(3)))
print(len(toks), 'tokens', len(syms), 'symbols', file=sys.stderr)
missing = [s for s in syms if s[2] not in toks]
print('missing', missing[:10], file=sys.stderr)

text = {}
# hard-coded tokens (gen_lex_token.cc compute_tokens), set before symbols
hard = [('WITH_ROLLUP_SYM','WITH ROLLUP'),('NOT2_SYM','!'),('OR2_SYM','||'),('PARAM_MARKER','?'),
        ('SET_VAR',':='),('UNDERSCORE_CHARSET','(_charset)'),('END_OF_INPUT',''),
        ('JSON_SEPARATOR_SYM','->'),('JSON_UNQUOTED_SEPARATOR_SYM','->>')]
for n, t in hard: text[toks[n]] = t
kw, fn, hint, ops = {}, {}, {}, {}
for kind, name, tok in syms:
    num = toks[tok]
    if kind == 'SYM_H':
        hint[name.lower()] = num
        text[num] = name
        continue
    text[num] = name  # the last spelling of a token wins
    if not re.match(r'^[A-Za-z0-9_]+$', name):
        ops[name] = num
    elif kind == 'SYM_FN':
        fn[name.lower()] = num
    else:
        kw[name.lower()] = num
start_expr = ["'('", "','", 'EVERY_SYM','AT_SYM','STARTS_SYM','ENDS_SYM','DEFAULT_SYM','RETURN_SYM','IF','ELSEIF_SYM','CASE_SYM','WHEN_SYM','WHILE_SYM','UNTIL_SYM','SELECT_SYM','OR_SYM','OR2_SYM','XOR','AND_SYM','AND_AND_SYM','NOT_SYM','BETWEEN_SYM','LIKE','REGEXP',"'|'","'&'",'SHIFT_LEFT','SHIFT_RIGHT',"'+'","'-'",'INTERVAL_SYM',"'*'","'/'","'%'",'DIV_SYM','MOD_SYM',"'^'"]
def tnum(n): return ord(n[1]) if n.startswith("'") else toks[n]
named = ['NULL_SYM','IS','NOT_SYM','IN_SYM','WITH','ROLLUP_SYM','WITH_ROLLUP_SYM','NOT2_SYM','OR2_SYM','OR_OR_SYM','PARAM_MARKER','SET_VAR','UNDERSCORE_CHARSET','JSON_SEPARATOR_SYM','JSON_UNQUOTED_SEPARATOR_SYM','IDENT','LEX_HOSTNAME','TEXT_STRING','NCHAR_STRING','NUM','HEX_NUM','BIN_NUM','DEFAULT_SYM','SELECT_SYM','CREATE','ALTER','NOT_SYM']
out = []
w = out.append
w('// Code generated from MySQL 8.4 sql/lex.h, sql/sql_yacc.yy and sql/sql_hints.yy')
w('// (statement_digest_gen.py); DO NOT EDIT.')
w('')
w('package query')
w('')
w('// MySQL 8.4 token numbers the digest normalizer names.')
w('const (')
for n in dict.fromkeys(named):
    w('\tdtok%s uint16 = %d' % (''.join(p.capitalize() for p in n.lower().split('_')), toks[n]))
w(')')
w('')
def dmap(name, doc, m):
    w('// %s' % doc)
    w('var %s = map[string]uint16{' % name)
    for k in sorted(m): w('\t%s: %d,' % (goq(k), m[k]))
    w('}')
    w('')
def goq(s): return '"' + s.replace('\\','\\\\').replace('"','\\"') + '"'
dmap('digestKeywords', 'digestKeywords are the words the MySQL lexer returns as keyword tokens.', kw)
dmap('digestFunctions', 'digestFunctions are keywords only when "(" follows the word directly.', fn)
dmap('digestHintKeywords', 'digestHintKeywords are the optimizer hint lexer\'s keywords.', hint)
dmap('digestOperators', 'digestOperators are the operator symbols of the keyword table.', ops)
w('// digestTokenText is how a digest text prints each token: the last')
w('// spelling of the keyword table wins (INT prints INTEGER, DAY SQL_TSI_DAY).')
w('var digestTokenText = map[uint16]string{')
for k in sorted(text): w('\t%d: %s,' % (k, goq(text[k])))
w('}')
w('')
w('// digestStartsExpr are the tokens an expression follows: a sign after')
w('// one is unary and folds into the number after it.')
w('var digestStartsExpr = map[uint16]bool{')
for n in start_expr: w('\t%d: true, // %s' % (tnum(n), n.strip("'")))
w('}')
open('statement_digest_tokens.go','w').write('\n'.join(out)+'\n')
hk = sorted({toks[tok] for kind, name, tok in syms if kind == 'SYM_HK'})
names = {toks[tok]: name for kind, name, tok in syms if kind == 'SYM_HK'}
extra = []
extra.append('// digestHintable are the keywords an optimizer hint comment may follow.')
extra.append('var digestHintable = map[uint16]bool{')
for n in hk: extra.append('\t%d: true, // %s' % (n, names[n]))
extra.append('}')
extra.append('')
extra.append('// digestOperatorTokens are the operator symbols\' tokens.')
extra.append('var digestOperatorTokens = map[uint16]bool{')
for n in sorted(set(ops.values())): extra.append('\t%d: true, // %s' % (n, text[n]))
extra.append('}')
open('statement_digest_tokens.go','a').write('\n'.join(extra)+'\n')
