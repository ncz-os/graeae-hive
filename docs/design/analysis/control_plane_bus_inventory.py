"""Run with python3 from the checkout root. Reads tracked sources and local history."""
import ast
from collections import Counter, defaultdict
from pathlib import Path
import subprocess


def git(*args):
    return subprocess.check_output(["git", *args], text=True).splitlines()


paths = [Path(p) for p in git("ls-files", "*.py") if Path(p).is_file()]
modules = {".".join(p.with_suffix("").parts).removesuffix(".__init__"): p for p in paths}
scope = {m for m in modules if m.split(".")[:2] in
         (["hive", "cp"], ["hive", "bus"], ["hive", "persistence"])}
edges = defaultdict(set)
bodies = defaultdict(list)
scores = []
sizes = {}


def complexity(node):
    pending = list(node.body)
    score = 1
    while pending:
        part = pending.pop()
        if isinstance(part, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)):
            continue
        if isinstance(part, (ast.If, ast.IfExp, ast.For, ast.AsyncFor, ast.While, ast.ExceptHandler)):
            score += 1
        if isinstance(part, ast.BoolOp):
            score += len(part.values) - 1
        if isinstance(part, ast.comprehension):
            score += 1 + len(part.ifs)
        pending.extend(ast.iter_child_nodes(part))
    return score


for module, path in modules.items():
    source = path.read_bytes()
    tree = ast.parse(source)
    package = module if path.stem == "__init__" else module.rpartition(".")[0]
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            targets = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            parts = package.split(".")
            base = node.module or ""
            if node.level:
                base = ".".join(parts[:len(parts) + 1 - node.level] + ([base] if base else []))
            targets = [base + "." + alias.name if base + "." + alias.name in modules else base
                       for alias in node.names]
        else:
            continue
        edges[module].update(target for target in targets if target in modules and target != module)
    if module in scope:
        sizes[str(path)] = len(source.splitlines())
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                scores.append((complexity(node), module, node.name))
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                bodies[node.name, tuple(map(ast.dump, node.body))].append(module)


def reachable(module):
    seen = set()
    pending = [module]
    while pending:
        current = pending.pop()
        if current not in seen:
            seen.add(current)
            pending.extend(edges[current] & scope)
    return seen


reach = {m: reachable(m) for m in scope}
groups = {tuple(sorted(k for k in reach[m] if m in reach[k])) for m in scope}
print("modules, edges", len(scope), sum(len(edges[m] & scope) for m in scope))
print("cycles", sorted(g for g in groups if len(g) > 1))
print("zero incoming", sorted(scope - set().union(*edges.values())))
print("scores", sorted(scores, reverse=True)[:20])
print("identical", sorted((len(v), key[0], sorted(v)) for key, v in bodies.items() if len(v) > 1)[-10:])
counts = Counter()
for line in git("log", "--since=2026-09-24T00:00:00Z", "--until=2026-11-22T23:59:59Z",
                "--format=@%s", "--name-only", "HEAD"):
    if line.startswith("@"):
        selected = line[1:].lower().startswith(("fix", "revert"))
    elif line in sizes and selected:
        counts[line] += 1
print("fix/revert touches, lines, path", [(n, sizes[p], p) for p, n in counts.most_common(15)])
