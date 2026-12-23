"""ORM-008 (4) for Python: walk every public signature as mypy understands it, and find Any.

    venv/bin/python public.py WORK_DIR

Public: what a module without a leading underscore defines or lists in __all__, and of each public class
every member without a leading underscore, plus its dunder methods. The negative control runs the same walk
on a copy of the package with the types of dense_rank() removed.
"""
from __future__ import annotations

import ast
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

from mypy import build
from mypy.modulefinder import BuildSource
from mypy.nodes import Decorator, FuncDef, OverloadedFuncDef, TypeAlias, TypeInfo, Var
from mypy.options import Options
from mypy.types import (
    AnyType, CallableType, Instance, Overloaded, TupleType, TypeAliasType, TypedDictType, TypeOfAny, TypeType,
    TypeVarType, UnionType, UnpackType, get_proper_type,
)

KINDS = {TypeOfAny.unannotated: "not annotated", TypeOfAny.explicit: "written Any",
         TypeOfAny.from_omitted_generics: "generic without its arguments",
         TypeOfAny.from_unimported_type: "from a library without types",
         TypeOfAny.from_another_any: "from another Any", TypeOfAny.from_error: "from a type error"}


def anys(kind, seen: frozenset = frozenset()):
    if kind is None:
        return
    if isinstance(kind, TypeAliasType):
        if kind.alias is None or kind.alias.fullname in seen:
            for each in kind.args:
                yield from anys(each, seen)
            return
        seen = seen | {kind.alias.fullname}
    kind = get_proper_type(kind)
    inner: list = []
    if isinstance(kind, AnyType):
        if kind.type_of_any not in (TypeOfAny.special_form, TypeOfAny.implementation_artifact):
            yield KINDS.get(kind.type_of_any, str(kind.type_of_any))
    elif isinstance(kind, Instance):
        inner = list(kind.args)
    elif isinstance(kind, CallableType):
        inner = [*kind.arg_types, kind.ret_type]
    elif isinstance(kind, Overloaded):
        inner = list(kind.items)
    elif isinstance(kind, (TupleType, UnionType)):
        inner = list(kind.items)
    elif isinstance(kind, TypedDictType):
        inner = list(kind.items.values())
    elif isinstance(kind, TypeType):
        inner = [kind.item]
    elif isinstance(kind, TypeVarType):
        inner = [kind.upper_bound, *kind.values]
    elif isinstance(kind, UnpackType):
        inner = [kind.type]
    for each in inner:
        yield from anys(each, seen)


def signature(node, name: str, method: bool, found: list) -> None:
    """The parameters and the result of a function as a caller sees them."""
    if isinstance(node, OverloadedFuncDef):
        if node.is_property:
            signature(node.items[0], name, method, found)
            return
        for item in node.items:
            signature(item, name, method, found)
        return
    if isinstance(node, Decorator):
        if not node.func.is_property and not node.func.is_static and not node.func.is_class and not node.func.is_overload:
            for why in anys(node.var.type):
                found.append((name, "decorated signature", why))
            return
        node = node.func
    kind = node.type
    skip = 1 if method and not node.is_static else 0
    if kind is None:
        found.append((name, "whole signature", "not annotated"))
        return
    for argument, each in list(zip(kind.arg_names, kind.arg_types))[skip:]:
        for why in anys(each):
            found.append((name, f"parameter {argument}", why))
    for why in anys(kind.ret_type):
        found.append((name, "result", why))
    for variable in kind.variables:
        for why in anys(getattr(variable, "upper_bound", None)):
            found.append((name, f"bound of {variable.name}", why))


def member(node, name: str, method: bool, found: list, seen: set) -> None:
    if isinstance(node, (FuncDef, OverloadedFuncDef, Decorator)):
        signature(node, name, method, found)
    elif isinstance(node, Var):
        for why in anys(node.type):
            found.append((name, "attribute", why))
    elif isinstance(node, TypeAlias):
        for why in anys(node.target):
            found.append((name, "type alias", why))
    elif isinstance(node, TypeInfo):
        cls(node, found, seen)


def cls(info: TypeInfo, found: list, seen: set) -> None:
    if info.fullname in seen:
        return
    seen.add(info.fullname)
    done: set[str] = set()
    for base in info.bases:
        for why in anys(base):
            found.append((info.fullname, f"base {base.type.name}", why))
    for owner in info.mro:
        if not owner.fullname.startswith("nabedra."):
            continue
        for name, symbol in owner.names.items():
            dunder = name.startswith("__") and name.endswith("__")
            if name in done or name.startswith("_") and not dunder or symbol.plugin_generated or symbol.node is None:
                continue
            if dunder and not isinstance(symbol.node, (FuncDef, OverloadedFuncDef, Decorator)):
                continue
            done.add(name)
            member(symbol.node, f"{info.fullname}.{name}", True, found, seen)


def listed(path: Path) -> set[str]:
    """The names in __all__, the later additions included."""
    names: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, (ast.Assign, ast.AugAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(isinstance(each, ast.Name) and each.id == "__all__" for each in targets):
                names |= {each.value for each in ast.walk(node.value) if isinstance(each, ast.Constant)}
    return names


def walk(root: Path) -> tuple[list, int]:
    """Every Any in a public signature of the package in root/nabedra."""
    modules = {}
    for path in sorted((root / "nabedra").rglob("*.py")):
        parts = path.relative_to(root).with_suffix("").parts
        modules[".".join(parts[:-1] if parts[-1] == "__init__" else parts)] = path
    options = Options()
    options.incremental = False
    options.cache_dir = os.devnull
    options.preserve_asts = True
    os.chdir(root)
    result = build.build([BuildSource(str(path), module) for module, path in modules.items()], options)
    found: list = []
    seen: set = set()
    objects = 0
    for module, path in modules.items():
        if any(part.startswith("_") for part in module.split(".")):
            continue
        exported = listed(path)
        for name, symbol in result.graph[module].tree.names.items():
            node = symbol.node
            if name.startswith("_") or node is None or not (node.fullname or "").startswith("nabedra."):
                continue
            if name not in exported and node.fullname != f"{module}.{name}":
                continue
            if type(node).__name__ == "MypyFile" or node.fullname in seen:
                continue
            objects += 1
            if isinstance(node, TypeInfo):
                cls(node, found, seen)
            else:
                seen.add(node.fullname)
                member(node, node.fullname, False, found, seen)
    return sorted(set(found)), objects


def stripped(source: Path, function: str) -> str:
    tree = ast.parse(source.read_text())
    hit = 0
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == function:
            node.returns = None
            for each in [*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs]:
                each.annotation = None
            hit += 1
    assert hit == 1, hit
    return ast.unparse(tree)


def main() -> None:
    work = Path(sys.argv[1]).resolve()
    if len(sys.argv) > 2:  # one walk in its own process: mypy keeps state
        found, objects = walk(Path(sys.argv[2]))
        print(json.dumps({"found": found, "objects": objects}))
        return
    package = next((work / "venv" / "lib").glob("python*/site-packages/nabedra"))
    results = {}
    for label in ("real", "control"):
        root = work / "public" / label
        shutil.rmtree(root, ignore_errors=True)
        shutil.copytree(package, root / "nabedra", ignore=shutil.ignore_patterns("__pycache__"))
        if label == "control":
            (root / "nabedra" / "columns.py").write_text(stripped(root / "nabedra" / "columns.py", "dense_rank"))
        done = subprocess.run([sys.executable, __file__, str(work), str(root)], capture_output=True, text=True)
        assert done.returncode == 0, done.stderr
        results[label] = json.loads(done.stdout.splitlines()[-1])
    real = {tuple(each) for each in results["real"]["found"]}
    control = {tuple(each) for each in results["control"]["found"]}
    verify = subprocess.run([work / "node" / "node_modules" / ".bin" / "pyright", "--verifytypes", "nabedra",
                             "--ignoreexternal", "--outputjson", "--pythonpath", work / "venv" / "bin" / "python"],
                            capture_output=True, text=True, cwd=work / "public")
    completeness = json.loads(verify.stdout)["typeCompleteness"]
    results["pyright_verifytypes"] = {"score": completeness["completenessScore"],
                                      "exported": completeness["exportedSymbolCounts"]}
    (work / "public-python.json").write_text(json.dumps(results, indent=1) + "\n")

    written = [each for each in real if each[2] != "from a library without types"]
    by_module: dict[str, int] = {}
    for name, _, _ in written:
        module = ".".join(part for part in name.split(".")[:-1] if not part[:1].isupper())
        by_module[module] = by_module.get(module, 0) + 1
    print(f"public objects: {results['real']['objects']}")
    print(f"places with Any: {len(written)} written or implied, {len(real) - len(written)} from libraries without types")
    print("by module:", dict(sorted(by_module.items(), key=lambda item: -item[1])))
    for each in sorted(real):
        print("   ", " | ".join(each))
    print("pyright --verifytypes:", results["pyright_verifytypes"])
    print("control, new with the types of dense_rank removed:", sorted(control - real))


if __name__ == "__main__":
    main()
