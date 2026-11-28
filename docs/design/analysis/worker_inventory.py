"""Read baseline-tracked Python from the checkout and count static edges, branch points and fixes."""
import ast
from collections import Counter, defaultdict
from pathlib import Path
import re
import subprocess


def git(*args):
    return subprocess.check_output(["git", *args], text=True)


paths = git("ls-tree", "-r", "--name-only", "009e0265b").splitlines()
py = [p for p in paths if p.endswith(".py")]
names = {p: p[:-3].replace("/", ".").removesuffix(".__init__") for p in py}
modules = set(names.values())
edges = defaultdict(set)
reverse = defaultdict(set)
helpers = defaultdict(list)
scores = []
sizes = {}


def branches(node):
    total = 0
    for child in ast.iter_child_nodes(node):
        if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)):
            continue
        total += isinstance(child, (ast.If, ast.IfExp, ast.For, ast.AsyncFor, ast.While,
                                   ast.ExceptHandler, ast.comprehension, ast.match_case))
        if isinstance(child, ast.BoolOp):
            total += len(child.values) - 1
        if isinstance(child, ast.comprehension):
            total += len(child.ifs)
        total += branches(child)
    return total


def scoped(p):
    return p.startswith(("deploy/", "hive/workers/")) or p == "hive/core/doctor_core.py"


def test(p):
    return Path(p).name.startswith("test_") or p.startswith("tests/") or Path(p).name == "conftest.py"


for p, mod in names.items():
    src = Path(p).read_text()
    sizes[p] = len(src.splitlines())
    tree = ast.parse(src)
    for n in ast.walk(tree):
        refs = []
        if isinstance(n, ast.Import):
            refs = [a.name for a in n.names]
        if isinstance(n, ast.ImportFrom):
            package = p.split("/")[:-1]
            prefix = package[:len(package) - n.level + 1] if n.level else []
            base = ".".join(prefix + ([n.module] if n.module else []))
            refs = [base] + [(base + "." + a.name).strip(".") for a in n.names]
        for target in modules.intersection(refs):
            if target != mod:
                edges[mod].add(target)
                reverse[target].add(mod)
        if scoped(p) and isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
            scores.append((1 + branches(n), p, n.name))
            if n in tree.body:
                helpers[n.name].append(p)


def reachable(start, graph, allowed):
    seen = {start}
    stack = [start]
    while stack:
        more = (graph[stack.pop()] & allowed) - seen
        seen.update(more)
        stack.extend(more)
    return seen


prod = {m for p, m in names.items() if not test(p)}
remaining = prod.copy()
for p, m in names.items():
    if scoped(p) and m in remaining:
        group = reachable(m, edges, prod) & reachable(m, reverse, prod)
        remaining -= group
        if len(group) > 1:
            print("cycle", len(group), sorted(group))
        if not reverse[m]:
            print("unreferenced", p)
doctor = {m for p, m in names.items() if scoped(p) and Path(p).stem.startswith("doctor")}
print("doctor", len(doctor), sum(sizes[p] for p,m in names.items() if m in doctor))
print("direct doctor consumers", sorted(set.union(*(reverse[m] for m in doctor)) & prod - doctor))
print("edges", sum(len(edges[m] & prod) for m in prod), "modules", len(prod))
print("complexity", sorted(scores, reverse=True)[:15])
print("duplicate names", sorted(((len(v), k) for k,v in helpers.items() if len(v)>1), reverse=True)[:12])
fixes = Counter()
history = git("log", "--since=2026-09-24T00:00:00Z", "--until=2026-11-23T00:00:00Z",
              "--format=@@%s", "--name-only", "009e0265b")
for line in history.splitlines():
    if line.startswith("@@"):
        match = re.match("fix|revert", line[2:], re.I)
    elif match and line in sizes and scoped(line):
        fixes[line] += 1
print("churn", [(p,n,sizes[p]) for p,n in fixes.most_common(12)])
tests = [p for p in py if Path(p).name.startswith("test_")]
print("tests", len(tests), sum("/" not in p for p in tests), sum(bool(re.search(r'\d{8}\.py$', p)) for p in tests))
