"""Local names that one way through a function reads before anything sets them.

    python3 scripts/check_unset_names.py src/nullion

A name is reported at its first such reading. Conditions are not compared with each other, so a hit can be
harmless: look at it, and set the name where the function starts if it isn't obvious. The ones that were looked at
and can't happen are listed in known_unset_names.txt, so only new ones are reported.
"""
import ast
import builtins
import pathlib
import symtable
import sys

FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)
SCOPES = (*FUNCTIONS, ast.ClassDef)
EVER = None  # The state behind a return, a raise or an endless loop: nothing runs there.


def both(first, second):
    return second if first is EVER else first if second is EVER else first & second


def names_set(node):
    """Every name that a function sets itself."""
    found, todo = set(), list(node.body)
    while todo:
        item = todo.pop()
        if isinstance(item, SCOPES):
            if not isinstance(item, ast.Lambda):
                found.add(item.name)
            continue
        if isinstance(item, ast.Name) and isinstance(item.ctx, ast.Store):
            found.add(item.id)
        elif isinstance(item, (ast.Import, ast.ImportFrom)):
            found.update((name.asname or name.name).split(".")[0] for name in item.names)
        elif isinstance(item, ast.ExceptHandler) and item.name:
            found.add(item.name)
        elif isinstance(item, (ast.MatchAs, ast.MatchStar)) and item.name:
            found.add(item.name)
        if isinstance(item, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
            # Its own loop names stay inside. Only a := reaches the function.
            found.update(part.target.id for part in ast.walk(item) if isinstance(part, ast.NamedExpr))
            continue
        todo.extend(ast.iter_child_nodes(item))
    return found


class Function:
    def __init__(self, node):
        self.hits, self.loops = {}, []
        given = node.args
        known = {arg.arg for arg in (*given.posonlyargs, *given.args, *given.kwonlyargs, given.vararg, given.kwarg) if arg}
        shared = {name for item in ast.walk(node) if isinstance(item, (ast.Global, ast.Nonlocal)) for name in item.names}
        self.own = names_set(node) - known - shared
        self.block(node.body, frozenset())

    def read(self, node, state, hidden=frozenset()):
        """The names that are set after an expression has run."""
        if node is None or state is EVER:
            return state
        if isinstance(node, ast.Name):
            if isinstance(node.ctx, ast.Load):
                if node.id in self.own and node.id not in state and node.id not in hidden:
                    self.hits.setdefault(node.id, node.lineno)
                return state
            return state | {node.id} if isinstance(node.ctx, ast.Store) else state - {node.id}
        if isinstance(node, SCOPES):
            return state
        if isinstance(node, ast.NamedExpr):
            return self.read(node.value, state, hidden) | {node.target.id}
        if isinstance(node, (ast.BoolOp, ast.IfExp)) or isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
            return both(*self.test(node, state, hidden))
        if isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
            inner = state
            for index, part in enumerate(node.generators):
                inner = self.read(part.iter, inner, hidden)
                state = inner if index == 0 else state
                hidden = hidden | {item.id for item in ast.walk(part.target) if isinstance(item, ast.Name)}
                for condition in part.ifs:
                    inner = self.test(condition, inner, hidden)[0]
            for value in (node.key, node.value) if isinstance(node, ast.DictComp) else (node.elt,):
                inner = self.read(value, inner, hidden)
            return state
        for child in ast.iter_child_nodes(node):
            state = self.read(child, state, hidden)
        return state

    def test(self, node, state, hidden=frozenset()):
        """The names that are set if a condition holds, and if it doesn't."""
        if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
            return self.test(node.operand, state, hidden)[::-1]
        if isinstance(node, ast.IfExp):
            yes, no = self.test(node.test, state, hidden)
            left, right = self.test(node.body, yes, hidden), self.test(node.orelse, no, hidden)
            return both(left[0], right[0]), both(left[1], right[1])
        if isinstance(node, ast.BoolOp):
            ended, going, stops = EVER, state, isinstance(node.op, ast.Or)
            for value in node.values:
                yes, no = self.test(value, going, hidden)
                ended, going = both(ended, yes if stops else no), no if stops else yes
            # An "or" holds as soon as one value does, an "and" fails as soon as one value does.
            return (ended, going) if stops else (going, ended)
        if isinstance(node, ast.Constant):
            return (state, EVER) if node.value else (EVER, state)
        after = self.read(node, state, hidden)
        return after, after

    def block(self, body, state):
        for item in body:
            if state is EVER:
                return EVER
            state = self.step(item, state)
        return state

    def loop(self, body, state):
        self.loops.append(EVER)
        self.block(body, state)
        return self.loops.pop()

    def step(self, item, state):
        if isinstance(item, SCOPES):
            for value in (*item.decorator_list, *(getattr(item, "bases", ()))):
                state = self.read(value, state)
            return state | {item.name}
        if isinstance(item, (ast.Return, ast.Raise)):
            self.read(getattr(item, "value", None), state)
            self.read(getattr(item, "exc", None), state)
            return EVER
        if isinstance(item, ast.Break):
            self.loops[-1] = both(self.loops[-1], state)
            return EVER
        if isinstance(item, ast.Continue):
            return EVER
        if isinstance(item, ast.If):
            yes, no = self.test(item.test, state)
            return both(self.block(item.body, yes), self.block(item.orelse, no))
        if isinstance(item, ast.While):
            yes, no = self.test(item.test, state)
            return both(self.loop(item.body, yes), self.block(item.orelse, no))
        if isinstance(item, (ast.For, ast.AsyncFor)):
            state = self.read(item.iter, state)
            return both(self.loop(item.body, self.read(item.target, state)), self.block(item.orelse, state))
        if isinstance(item, (ast.With, ast.AsyncWith)):
            before = state
            for part in item.items:
                state = self.read(part.optional_vars, self.read(part.context_expr, state))
            after = self.block(item.body, state)
            return both(before, after) if "suppress" in ast.dump(item.items[0].context_expr) else after
        if isinstance(item, (ast.Try, ast.TryStar)):
            after = self.block(item.orelse, self.block(item.body, state))
            for handler in item.handlers:
                caught = self.block(handler.body, state | {handler.name} if handler.name else state)
                after = both(after, caught if caught is EVER else caught - {handler.name})
            last = self.block(item.finalbody, state)
            return after if after is EVER or last is EVER and not item.finalbody else EVER if last is EVER else after | last
        if isinstance(item, ast.Match):
            state, after, whole = self.read(item.subject, state), EVER, False
            for case in item.cases:
                bound = {part.name for part in ast.walk(case.pattern) if isinstance(part, (ast.MatchAs, ast.MatchStar)) and part.name}
                yes = self.test(case.guard, state | bound)[0] if case.guard else state | bound
                after = both(after, self.block(case.body, yes))
                whole |= case.guard is None and isinstance(case.pattern, ast.MatchAs) and case.pattern.pattern is None
            return after if whole else both(after, state)
        if isinstance(item, ast.Assert):
            return self.test(item.test, state)[0]
        if isinstance(item, (ast.Import, ast.ImportFrom)):
            return state | {(name.asname or name.name).split(".")[0] for name in item.names}
        if isinstance(item, ast.Assign):
            state = self.read(item.value, state)
            for target in item.targets:
                state = self.read(target, state)
            return state
        if isinstance(item, ast.AugAssign):
            if isinstance(item.target, ast.Name):
                self.read(ast.copy_location(ast.Name(item.target.id, ast.Load()), item.target), state)
            return self.read(item.target, self.read(item.value, state))
        if isinstance(item, ast.AnnAssign):
            return self.read(item.target, self.read(item.value, state)) if item.value else state
        after = self.read(item, state)
        call = item.value if isinstance(item, ast.Expr) else None
        ends = isinstance(call, ast.Call) and ast.unparse(call.func) in {"sys.exit", "os._exit", "exit"}
        return EVER if ends else after


def check(root):
    for path in sorted(pathlib.Path(root).rglob("*.py")):
        source = path.read_text(encoding="utf-8")
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, FUNCTIONS[:2]):
                for name, line in Function(node).hits.items():
                    yield path.relative_to(root), line, node.name, name


KNOWN = pathlib.Path(__file__).with_name("known_unset_names.txt")


def new_hits(root, known=KNOWN):
    """The hits that nobody has looked at yet."""
    seen = set(known.read_text(encoding="utf-8").splitlines())
    return [f"{path}:{line} {function}: {name}" for path, line, function, name in check(root)
            if f"{path.as_posix()} {function}: {name}" not in seen]


def unknown_names(source, name="<text>"):
    """Names that a file uses but neither imports nor sets anywhere, for example after code moved to another file."""
    top = symtable.symtable(source, name, "exec")
    scopes = [top]
    for scope in scopes:
        scopes.extend(scope.get_children())
    known = {*dir(builtins), "__file__", "__path__"} | {
        symbol.get_name() for scope in scopes for symbol in scope.get_symbols()
        if (symbol.is_assigned() or symbol.is_imported() or symbol.is_namespace())
        and (scope is top or symbol.is_declared_global())}
    return sorted({f"{name}:{scope.get_name()} {symbol.get_name()}" for scope in scopes for symbol in scope.get_symbols()
                   if symbol.is_global() and symbol.is_referenced() and symbol.get_name() not in known})


def all_unknown_names(folder):
    return [hit for path in sorted(pathlib.Path(folder).rglob("*.py"))
            for hit in unknown_names(path.read_text(encoding="utf-8"), path.relative_to(folder).as_posix())]


if __name__ == "__main__":
    hits = new_hits(sys.argv[1]) + all_unknown_names(sys.argv[1])
    print("\n".join(hits) or "No new hits.")
    raise SystemExit(bool(hits))
