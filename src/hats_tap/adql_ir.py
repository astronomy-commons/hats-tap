"""
Convert an ADQL query into a small intermediate representation (IR), using the ANTLR ADQL
grammar shipped with ``queryparser`` (the same parser hats-tap already uses).

The IR is made of plain tuples so it is easy to inspect, compare and evaluate:

    ("col", qualifier_or_None, name)        column reference (names lower-cased)
    ("lit", value)                          number, string or boolean literal
    ("null",)                               NULL
    ("neg", expr)                           unary minus
    ("bin", op, left, right)                op in + - * / || & | ^
    ("cmp", op, left, right)                op in = != < <= > >=
    ("and", [exprs]) / ("or", [exprs]) / ("not", expr)
    ("between", expr, lo, hi, negated)
    ("in", expr, [values], negated)
    ("like", expr, pattern, negated, case_insensitive)
    ("isnull", expr, negated)
    ("func", NAME, [args])                  scalar function (upper-case name)
    ("agg", NAME, distinct, arg_or_None)    aggregate; arg None means COUNT(*)
    ("point", ra, dec) / ("circle", ra, dec, r) / ("polygon", [ra1, dec1, ...])
    ("box", ra, dec, width, height)
    ("contains", geom, geom) / ("intersects", geom, geom)
    ("distance", ra1, dec1, ra2, dec2)

A query is a dict, see ``parse_adql``.
"""

import re

import numpy as np
from antlr4.tree.Tree import TerminalNodeImpl
from queryparser.adql.adqltranslator import ADQLQueryTranslator
from queryparser.exceptions import QuerySyntaxError


class ADQLError(ValueError):
    """A query the service cannot parse or does not support (reported to the user)."""


# --------------------------------------------------------------------------------------
# Pre-pass: the queryparser lexer rejects exponent literals such as 2e-3 or 2E3 (ADQL
# allows them). Rewrite them as plain decimals, leaving string literals untouched.
# --------------------------------------------------------------------------------------
_EXP_LITERAL = re.compile(r"(?<![\w.])((?:\d+\.?\d*|\.\d+)[eE][+-]?\d+)(?![\w.])")


def _rewrite_exponents(query: str) -> str:
    parts = re.split(r"('(?:[^']|'')*')", query)  # keep quoted strings intact
    for i in range(0, len(parts), 2):
        parts[i] = _EXP_LITERAL.sub(
            lambda m: np.format_float_positional(float(m.group(1)), trim="-"), parts[i]
        )
    return "".join(parts)


def _ident(text: str) -> str:
    """Normalise an identifier: strip quotes; regular identifiers are case-insensitive."""
    text = text.strip()
    if text.startswith('"') and text.endswith('"'):
        return text[1:-1].replace('""', '"').lower()
    return text.lower()


class _Converter:
    def __init__(self, parser):
        self.rules = parser.ruleNames

    # ---- helpers ---------------------------------------------------------------
    def rule(self, node):
        return None if isinstance(node, TerminalNodeImpl) else self.rules[node.getRuleIndex()]

    def kids(self, node):
        return list(node.children or [])

    def nonterm(self, node):
        return [c for c in self.kids(node) if not isinstance(c, TerminalNodeImpl)]

    def terms(self, node):
        return [c.getText().upper() for c in self.kids(node) if isinstance(c, TerminalNodeImpl)]

    def find(self, node, name):
        for c in self.kids(node):
            if self.rule(c) == name:
                return c
        return None

    def unsupported(self, node, what=None):
        raise ADQLError(f"Unsupported ADQL: {what or self.rule(node)} ({node.getText()[:80]})")

    # ---- query structure ---------------------------------------------------------
    def query(self, root):
        node = root
        while True:
            r = self.rule(node)
            if r == "select_query":
                return self.select_query(node)
            if r in ("with_query",):
                self.unsupported(node, "WITH")
            nt = self.nonterm(node)
            if r in ("query_expression", "non_join_query_term", "non_join_query_expression", "query_term"):
                if len(self.kids(node)) != 1:
                    self.unsupported(node, "UNION/INTERSECT/EXCEPT")
            if not nt:
                self.unsupported(node)
            node = nt[0]

    def select_query(self, node):
        q = {"distinct": False, "top": None, "select": [], "from": None, "where": None,
             "group_by": [], "having": None, "order_by": [], "offset": 0}
        for c in self.kids(node):
            r = self.rule(c)
            if r == "set_quantifier":
                q["distinct"] = c.getText().upper() == "DISTINCT"
            elif r == "set_limit":
                q["top"] = int(self.find(c, "unsigned_decimal").getText())
            elif r == "select_list":
                q["select"] = self.select_list(c)
            elif r == "table_expression":
                self.table_expression(c, q)
        return q

    def select_list(self, node):
        if node.getText() == "*":
            return [("star", None)]
        items = []
        for sub in self.nonterm(node):  # select_sublist
            dc = self.find(sub, "derived_column")
            if dc is None:  # qualifier '.' '*'
                items.append(("star", _ident(self.find(sub, "qualifier").getText())))
                continue
            expr = self.expr(self.find(dc, "value_expression"))
            alias = None
            asc = self.find(dc, "as_clause")
            if asc is not None:
                alias = _ident(self.find(asc, "column_name").getText())
            items.append(("item", expr, alias))
        return items

    def table_expression(self, node, q):
        for c in self.kids(node):
            r = self.rule(c)
            if r == "from_clause":
                refs = [self.table_ref(t) for t in self.nonterm(c)]
                q["from"] = refs[0]
                for extra in refs[1:]:  # FROM a, b  == a INNER JOIN b (condition in WHERE)
                    q["from"] = ("join", "inner", q["from"], extra, None, None, False)
            elif r == "where_clause":
                q["where"] = self.expr(self.nonterm(c)[0])
            elif r == "group_by_clause":
                lst = self.find(c, "grouping_column_reference_list")
                q["group_by"] = [self.expr(self.nonterm(g)[0]) for g in self.nonterm(lst)]
            elif r == "having_clause":
                q["having"] = self.expr(self.nonterm(c)[0])
            elif r == "order_by_clause":
                lst = self.find(c, "sort_specification_list")
                for spec in self.nonterm(lst):
                    key = self.expr(self.nonterm(self.find(spec, "sort_key"))[0])
                    osp = self.find(spec, "ordering_specification")
                    q["order_by"].append((key, osp is not None and osp.getText().upper() == "DESC"))
            elif r == "offset_clause":
                q["offset"] = int(self.find(c, "unsigned_decimal").getText())

    def table_ref(self, node):
        """Return ("table", schema, name, alias) or ("join", type, left, right, on, using, natural)."""
        kids = self.kids(node)
        first = kids[0]
        r0 = self.rule(first)
        if r0 == "table_reference":  # joined table: left [type] JOIN right [spec]
            left = self.table_ref(first)
            right = self.table_ref([c for c in self.nonterm(node) if self.rule(c) == "table_reference"][1])
            words = self.terms(node)
            jt = self.find(node, "join_type")
            jtype = "inner"
            if jt is not None:
                t = jt.getText().upper()
                if t.startswith("LEFT"):
                    jtype = "left"
                elif t.startswith("RIGHT") or t.startswith("FULL"):
                    self.unsupported(jt, "RIGHT/FULL OUTER JOIN")
            natural = "NATURAL" in words
            on, using = None, None
            spec = self.find(node, "join_specification")
            if spec is not None:
                jc = self.find(spec, "join_condition")
                if jc is not None:
                    on = self.expr(self.nonterm(jc)[0])
                else:
                    ncj = self.find(spec, "named_columns_join")
                    lst = self.find(self.find(ncj, "join_column_list"), "column_name_list")
                    using = [_ident(c.getText()) for c in self.nonterm(lst)]
            return ("join", jtype, left, right, on, using, natural)
        if r0 == "table_name":
            schema = None
            sn = self.find(first, "schema_name")
            if sn is not None:
                schema = _ident(sn.getText().split(".")[-1])
            name = _ident(self.find(first, "identifier").getText())
            alias = None
            cs = self.find(node, "correlation_specification")
            if cs is not None:
                alias = _ident(self.find(cs, "correlation_name").getText())
            return ("table", schema, name, alias)
        if r0 in ("derived_table", "table_subquery", "subquery"):
            self.unsupported(node, "subquery in FROM")
        if r0 == "joined_table":
            return self.table_ref(first)
        self.unsupported(node)

    # ---- expressions -------------------------------------------------------------
    def expr(self, node):  # noqa: C901  (a dispatcher over grammar rules)
        r = self.rule(node)
        kids = self.kids(node)
        nt = self.nonterm(node)

        # Rules that just wrap one child
        if r in ("value_expression", "numeric_value_expression", "term", "factor",
                 "boolean_value_expression", "search_condition", "boolean_term", "boolean_factor",
                 "boolean_primary", "string_value_expression", "character_value_expression",
                 "numeric_primary", "value_expression_primary", "unsigned_value_specification",
                 "unsigned_literal", "unsigned_numeric_literal", "general_literal",
                 "numeric_value_function", "numeric_geometry_function", "non_predicate_geometry_function",
                 "predicate_geometry_function", "geometry_value_expression", "predicate", "coord_value",
                 "point_value", "string_value_function", "coordinate1", "coordinate2", "radius",
                 "match_value", "pattern", "sort_key", "user_defined_function_param", "grouping_column_reference",
                 "character_factor", "character_primary") and len(kids) == 1:
            return self.expr(kids[0])

        if r == "search_condition":  # search_condition OR boolean_term
            return self._flat("or", [self.expr(c) for c in nt])
        if r == "boolean_term":  # boolean_term AND boolean_factor
            return self._flat("and", [self.expr(c) for c in nt])
        if r == "boolean_factor":  # NOT boolean_primary
            return ("not", self.expr(nt[0]))
        if r in ("boolean_primary", "value_expression_primary") and kids[0].getText() == "(":
            return self.expr(nt[0])
        if r == "numeric_value_expression" or r == "term" or r == "character_value_expression" \
                or r == "value_expression" or r == "string_value_expression":
            opmap = {"bitwise_and": "&", "bitwise_or": "|", "bitwise_xor": "^", "concatenation_operator": "||"}
            if len(nt) == 3 and self.rule(nt[1]) in opmap:  # x OP y, OP being a grammar rule
                return ("bin", opmap[self.rule(nt[1])], self.expr(nt[0]), self.expr(nt[2]))
            if len(nt) == 2 and self.rule(nt[0]) == "bitwise_not":
                return ("func", "BITNOT", [self.expr(nt[1])])
            if len(nt) == 2:  # x OP y, OP being a token
                op = [k.getText() for k in kids if isinstance(k, TerminalNodeImpl)]
                if not op:
                    self.unsupported(node, f"expression {[self.rule(k) for k in nt]}")
                return ("bin", op[0], self.expr(nt[0]), self.expr(nt[1]))
        if r == "factor":  # sign numeric_primary
            sign = self.find(node, "sign").getText()
            inner = self.expr(self.find(node, "numeric_primary"))
            if inner[0] == "lit" and isinstance(inner[1], (int, float)):
                return ("lit", -inner[1] if sign == "-" else inner[1])
            return ("neg", inner) if sign == "-" else inner

        # Literals
        if r in ("exact_numeric_literal", "approximate_numeric_literal", "unsigned_decimal", "signed_integer"):
            t = node.getText()
            return ("lit", int(t) if re.fullmatch(r"[+-]?\d+", t) else float(t))
        if r == "unsigned_hexadecimal":
            return ("lit", int(node.getText(), 16))
        if r == "character_string_literal":
            parts = [k.getText() for k in kids if isinstance(k, TerminalNodeImpl)]
            return ("lit", "".join(p[1:-1].replace("''", "'") for p in parts))
        if r == "boolean_literal":
            return ("lit", node.getText().upper() == "TRUE")
        if r == "unsigned_value_specification" or r == "unsigned_literal":
            return self.expr(nt[0])

        # Columns
        if r == "column_reference":
            qual = self.find(node, "qualifier")
            name = _ident(self.find(node, "column_name").getText())
            return ("col", _ident(qual.getText()) if qual is not None else None, name)

        # Predicates
        if r == "comparison_predicate":
            op = self.find(node, "comp_op").getText()
            op = {"<>": "!=", "=": "="}.get(op, op)
            return ("cmp", op, self.expr(nt[0]), self.expr(nt[2]))
        if r == "between_predicate":
            vals = [c for c in nt if self.rule(c) == "value_expression"]
            return ("between", self.expr(vals[0]), self.expr(vals[1]), self.expr(vals[2]),
                    "NOT" in self.terms(node))
        if r == "in_predicate":
            ipv = self.find(node, "in_predicate_value")
            lst = self.find(ipv, "in_value_list")
            if lst is None:
                self.unsupported(node, "IN (subquery)")
            return ("in", self.expr(nt[0]), [self.expr(v) for v in self.nonterm(lst)],
                    "NOT" in self.terms(node))
        if r == "like_predicate":
            words = self.terms(node)
            return ("like", self.expr(nt[0]), self.expr(nt[1]), "NOT" in words, "ILIKE" in words)
        if r == "null_predicate":
            return ("isnull", self.expr(nt[0]), "NOT" in self.terms(node))
        if r in ("exists_predicate",):
            self.unsupported(node, "EXISTS")
        if r in ("contains_predicate", "intersects_predicate"):
            geom = self.expr(self.find(node, "contains" if r == "contains_predicate" else "intersects"))
            toks = [k for k in kids if self.rule(k) not in ("contains", "intersects")]
            if not toks:
                return ("cmp", "=", geom, ("lit", 1))
            # forms:  N op CONTAINS(...)   or   CONTAINS(...) op N
            texts = [t.getText() for t in toks]
            if self.rule(kids[0]) in ("contains", "intersects"):
                op, num = texts[0], texts[1]
                return ("cmp", {"<>": "!="}.get(op, op), geom, ("lit", int(num)))
            num, op = texts[0], texts[1]
            return ("cmp", {"<>": "!="}.get(op, op), ("lit", int(num)), geom)
        if r in ("contains", "intersects"):
            g = [self.expr(c) for c in nt]
            return (r, g[0], g[1])

        # Geometry
        if r == "point":
            coords = self.find(node, "coordinates")
            return ("point",) + self.coords(coords)
        if r == "circle":
            center = self.find(node, "circle_center")
            rad = self.expr(self.find(node, "radius"))
            cc = self.find(center, "coordinates")
            if cc is not None:
                ra, dec = self.coords(cc)
            else:
                p = self.expr(self.nonterm(center)[0])
                if p[0] != "point":
                    self.unsupported(center, "CIRCLE centre")
                ra, dec = p[1], p[2]
            return ("circle", ra, dec, rad)
        if r == "polygon":
            flat = []
            for c in nt:
                if self.rule(c) == "coordinates":
                    flat.extend(self.coords(c))
            if len(flat) < 6:
                raise ADQLError("POLYGON needs at least 3 vertices")
            return ("polygon", flat)
        if r == "box":
            ra, dec = self.coords(self.find(node, "coordinates"))
            sizes = [self.expr(c) for c in nt if self.rule(c) == "numeric_value_expression"]
            return ("box", ra, dec, sizes[0], sizes[1])
        if r == "distance":
            cv = [c for c in nt if self.rule(c) == "coord_value"]
            if cv:
                p1, p2 = self.expr(cv[0]), self.expr(cv[1])
                if p1[0] != "point" or p2[0] != "point":
                    self.unsupported(node, "DISTANCE arguments")
                return ("distance", p1[1], p1[2], p2[1], p2[2])
            a = [self.expr(c) for c in nt]
            return ("distance", a[0], a[1], a[2], a[3])
        if r == "area":
            self.unsupported(node, "AREA")

        # Functions
        if r in ("math_function", "trig_function"):
            name = kids[0].getText().upper()
            return ("func", name, [self.expr(c) for c in nt])
        if r == "user_defined_function":
            name = self.find(node, "user_defined_function_name").getText().upper()
            params = [self.expr(c) for c in nt if self.rule(c) == "user_defined_function_param"]
            return ("func", name, params)
        if r == "set_function_specification":
            if kids[0].getText().upper() == "COUNT" and "*" in [k.getText() for k in kids]:
                return ("agg", "COUNT", False, None)
            return self.expr(nt[0])
        if r == "general_set_function":
            fname = self.find(node, "set_function_type").getText().upper()
            q = self.find(node, "set_quantifier")
            distinct = q is not None and q.getText().upper() == "DISTINCT"
            arg = self.expr(self.find(node, "value_expression"))
            return ("agg", fname, distinct, arg)

        if len(kids) == 1 and not isinstance(kids[0], TerminalNodeImpl):
            return self.expr(kids[0])
        self.unsupported(node)

    def coords(self, node):
        c1 = self.expr(self.find(node, "coordinate1"))
        c2 = self.expr(self.find(node, "coordinate2"))
        return c1, c2

    @staticmethod
    def _flat(kind, items):
        out = []
        for it in items:
            out.extend(it[1] if it[0] == kind else [it])
        return (kind, out)


def parse_adql(query: str) -> dict:
    """Parse ADQL into the query IR. Raises ADQLError with a user-facing message."""
    text = _rewrite_exponents(query.strip().rstrip(";"))
    try:
        translator = ADQLQueryTranslator(text)
    except QuerySyntaxError as e:
        errs = e.args[0] if e.args else []
        where = ", ".join(f"line {ln} col {col} near '{tok}'" for ln, col, tok in errs[:3]) if errs else ""
        raise ADQLError(f"ADQL syntax error: {where}") from None
    except Exception as e:  # noqa: BLE001
        raise ADQLError(f"ADQL syntax error: {e}") from None
    return _Converter(translator.parser).query(translator.tree)
