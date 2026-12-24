#!/usr/bin/env python3
"""Snapshot the OLTP, OLAP, Cache, Events and streaming ORM APIs."""

import argparse
import ast
import difflib
import importlib
import inspect
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import textwrap
import tomllib
import typing

ROOT = Path(__file__).resolve().parents[2]
# Models, columns, queries and tables have no module of their own in TypeScript. Both languages give them at the root.
MODULES = ("", "cache", "client", "errors", "events", "events.sink", "stream")
# The root also re-exports management and gateway APIs, outside this snapshot.
ROOT_EXCLUSIONS = {
    "AwsCredentials", "AwsCredentialsOptions", "AwsCredentialsProvider", "Cluster",
    "ClusterOptions", "ClusterPolicy", "ClusterStatus", "ClusterNode", "ClusterIntent",
    "WorkerResources", "ScaleOptions", "AutoscaleOptions", "serve", "ServeOptions",
    "StartNodeRequest", "KubernetesProvider", "KubernetesProviderOptions", "ProviderError",
    "ProviderLaunch", "ProviderNode", "Gateway", "GatewayContext", "HTTPResponse",
    "S3", "GatewayOptions", "GatewayRequest", "GatewayMiddleware", "GatewayContextValues",
    "S3Options", "HeaderPair",
}
PYTHON_NAMES = {
    "__eq__": "eq", "__ne__": "ne", "__lt__": "lt", "__le__": "le",
    "__gt__": "gt", "__ge__": "ge", "__and__": "and", "__or__": "or",
    "__invert__": "not", "__add__": "add", "__sub__": "sub", "__mul__": "mul", "__truediv__": "div",
    "__floordiv__": "floordiv", "__mod__": "mod", "__neg__": "neg", "__iter__": "iterator", "__next__": "next",
    "__enter__": "enter", "__exit__": "dispose", "__bool__": "bool",
    "__aiter__": "iterator", "__anext__": "next", "__aenter__": "enter", "__aexit__": "dispose",
}


def camel_case(name):
    if "_" not in name or name.startswith("_"):
        return name
    words = (name.lower() if name.isupper() else name).split("_")
    return words[0] + "".join(word[:1].upper() + word[1:] for word in words[1:])


def annotation(value):
    if value is inspect.Signature.empty:
        return None
    if isinstance(value, str):
        return value
    # Python before 3.14 writes `X | None` of a type variable as `typing.Optional[X]`.
    return re.sub(r"typing\.Optional\[([^\[\]]+)\]", r"\1 | None", without_address(inspect.formatannotation(value)))


def without_address(text):
    """The text of an object has its address, which changes with each run."""
    return re.sub(r" at 0x[0-9a-f]+", "", text)


def shown(value):
    return without_address(repr(value))


def entry(module, symbol, kind, params=None, returns=None, **metadata):
    return {"module": module, "symbol": symbol, "kind": kind,
            "params": [] if params is None else params, "returns": returns, **metadata}


def native_name(symbol, canonical):
    return {"nativeSymbol": symbol} if symbol != canonical else {}


def python_signatures(module, symbol, kind, function, *, receiver=False, **metadata):
    # Keep runtime defaults as well as overloads, which can specify narrower types.
    overloads = typing.get_overloads(function)
    for overload in [function, *overloads]:
        sig = inspect.signature(overload)
        params = []
        for param in list(sig.parameters.values())[int(receiver):]:
            params.append({
                "name": param.name,
                "kind": param.kind.name.lower(),
                "type": annotation(param.annotation),
                **({"default": shown(param.default)} if param.default is not param.empty else {}),
            })
        yield entry(module, symbol, kind, params, annotation(sig.return_annotation),
                    **({"overload": True} if overload is not function else {}),
                    **({"async": True} if inspect.iscoroutinefunction(overload) else {}),
                    **metadata)


def instance_fields(constructor):
    # Unannotated fields such as error diagnostics are assigned on the instance.
    if not inspect.isfunction(constructor) or constructor.__code__.co_filename == "<string>":
        return {}
    tree = ast.parse(textwrap.dedent(inspect.getsource(constructor)))
    fields = {}
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Assign, ast.AnnAssign)):
            continue
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        for target in targets:
            if (isinstance(target, ast.Attribute) and isinstance(target.value, ast.Name)
                    and target.value.id == "self" and not target.attr.startswith("_")):
                fields[target.attr] = ast.unparse(node.annotation) if isinstance(node, ast.AnnAssign) else None
    return fields


def private(base):
    return getattr(base, "__origin__", base).__name__.startswith("_")


def python_class(module, native, cls):
    name = camel_case(native)
    # What a class takes from a private one is its own for a user.
    public = {each for base in cls.__mro__[1:] if not private(base) for each in base.__mro__}
    hidden = [base for base in cls.__mro__[1:] if private(base) and base not in public and base.__module__.startswith("nabedra")]
    members = {}
    for base in [*reversed(hidden), cls]:
        members.update(vars(base))
    if "__aiter__" in members:
        members.pop("__iter__", None)  # It only says to write async for.
    yield entry(module, name, "class", bases=[re.sub(r"typing\.Optional\[([^\[\]]+)\]", r"\1 | None", annotation(base)) for base in  # Python 3.11
                vars(cls).get("__orig_bases__", cls.__bases__) if base is not object and not private(base)],
                **native_name(native, name))
    constructor = members.get("__init__")
    if constructor is not None:
        symbol = name + ".constructor"
        yield from python_signatures(module, symbol, "constructor", constructor,
                                     receiver=True, **native_name(native + ".__init__", symbol))
    assigned = instance_fields(constructor)
    fields = dict(assigned)
    for base in [*reversed(hidden), cls]:
        fields.update({key: annotation(value) for key, value in inspect.get_annotations(base).items()
                       if not key.startswith("_")})
    for member, value in members.items():
        if member.startswith("_") and member not in PYTHON_NAMES:
            continue
        canonical = PYTHON_NAMES.get(member, camel_case(member))
        if member in {"__enter__", "__aenter__"} and name.removeprefix("Async") in {"BatchStream", "StreamSnapshot"}:
            canonical = "open"
        symbol = name + "." + canonical
        spelling = native_name(native + "." + member, symbol)
        if isinstance(value, (classmethod, staticmethod)):
            yield from python_signatures(module, symbol, "staticMethod", value.__func__,
                                         receiver=isinstance(value, classmethod), **spelling)
        elif isinstance(value, property):
            yield entry(module, symbol, "property", returns=annotation(inspect.signature(value.fget).return_annotation),
                        readonly=value.fset is None, **spelling)
            if value.fset is not None:
                yield from python_signatures(module, symbol, "setter", value.fset, receiver=True, **spelling)
        elif inspect.isfunction(value):
            yield from python_signatures(module, symbol, "method", value, receiver=True, **spelling)
        elif member not in fields or member in assigned:
            yield entry(module, symbol, "staticProperty", returns=annotation(type(value)), value=shown(value),
                        **spelling)
    for member, field_type in fields.items():
        symbol = name + "." + camel_case(member)
        value = members.get(member, inspect.Signature.empty)
        default = {"value": shown(value)} if value is not inspect.Signature.empty and not inspect.isdatadescriptor(value) else {}
        yield entry(module, symbol, "property", returns=field_type,
                    **default, **native_name(native + "." + member, symbol))


def python_symbols(source):
    sys.path.insert(0, str(source))
    try:
        for suffix in MODULES:
            module = importlib.import_module("nabedra" + ("." + suffix if suffix else ""))
            annotations = inspect.get_annotations(module)
            names = getattr(module, "__all__", None)
            if names is None:
                # Include local definitions, annotated type aliases and local constants.
                names = [name for name, value in vars(module).items() if not name.startswith("_") and (
                    getattr(value, "__module__", None) == module.__name__ or name in annotations
                )]
                tree = ast.parse(inspect.getsource(module))
                names.extend(target.id for node in tree.body if isinstance(node, ast.Assign)
                             for target in node.targets if isinstance(target, ast.Name) and not target.id.startswith("_"))
            for symbol in sorted(set(names) - (ROOT_EXCLUSIONS if not suffix else set())):
                name, value = camel_case(symbol), getattr(module, symbol)
                native = native_name(symbol, name)
                if inspect.ismodule(value):
                    # A submodule exported as a namespace, such as nabedra.agg.
                    yield entry(module.__name__, name, "namespace", returns=value.__name__, **native)
                elif inspect.isclass(value) and value.__name__ == symbol:
                    yield from python_class(module.__name__, symbol, value)
                elif inspect.isfunction(value):
                    yield from python_signatures(module.__name__, name, "function", value, **native)
                elif inspect.isclass(value):
                    yield entry(module.__name__, name, "alias", returns=value.__name__, **native)
                elif isinstance(value, (str, int, float, bool)):
                    yield entry(module.__name__, name, "constant", returns=annotation(type(value)),
                                value=shown(value), **native)
                else:
                    yield entry(module.__name__, name, "type", returns=annotation(value), **native)
    finally:
        sys.path.pop(0)


def typescript_symbols(package):
    tsc = package / "node_modules/typescript/bin/tsc"
    if not tsc.is_file():
        raise ValueError(f"TypeScript compiler missing. Run npm ci in {package}")
    with tempfile.TemporaryDirectory(prefix="nabedra-declarations-") as output:
        subprocess.run(["node", str(tsc), "-p", "tsconfig.json", "--declaration",
                        "--emitDeclarationOnly", "--outDir", output], cwd=package, check=True)
        result = subprocess.check_output(
            ["node", str(package / "tests/fixtures/api-manifest.mjs"), output,
             json.dumps(MODULES), json.dumps(sorted(ROOT_EXCLUSIONS))],
            cwd=package, text=True,
        )
    return json.loads(result)


def collect(root, allowlist):
    orm = root / "orm"
    with (orm / "python/pyproject.toml").open("rb") as file:
        python_version = tomllib.load(file)["project"]["version"]
    typescript_version = json.loads((orm / "typescript/package.json").read_text())["version"]
    if python_version != typescript_version:
        raise ValueError(f"ORM versions differ: Python {python_version}, TypeScript {typescript_version}")
    return {
        "schema": 1,
        "version": python_version,
        "allowlist": allowlist,
        "python": sorted(python_symbols(orm / "python/src"), key=symbol_key),
        "typescript": sorted(typescript_symbols(orm / "typescript"), key=symbol_key),
    }


def symbol_key(item):
    return f"{item['module']}:{item['symbol']}"


def shape(items):
    """The parameters of one name. Its overloads can differ, because one that waits gives something else."""
    return [[{key: value.replace("Async", "") if isinstance(value, str) else value for key, value in param.items()}
             for param in item["params"]] for item in items if "overload" not in item]


def twins(manifest):
    """Python has two classes for what TypeScript has one for. Both need the same names and parameters."""
    found = {}
    for item in manifest["python"]:
        found.setdefault(symbol_key(item), []).append(item)
    paired = {key: key.replace(":Async", ":", 1) for key in found if ":Async" in key}
    classes = {twin for twin in paired.values() if "." not in twin.split(":")[1]}
    valid = True
    for key, twin in sorted(paired.items()):
        if twin not in found:
            print(f"python only in the async class: {key}", file=sys.stderr)
            valid = False
        elif shape(found[key]) != shape(found[twin]):
            print(f"python has other parameters in the async class: {key}", file=sys.stderr)
            valid = False
    for key in sorted(found.keys() - paired.keys() - set(paired.values())):
        module, symbol = key.split(":")
        if f"{module}:{symbol.split('.')[0]}" in classes:
            print(f"python lacks in the async class: {key}", file=sys.stderr)
            valid = False
    return valid, set(paired)


def parity(manifest, *, report=False):
    valid, paired = twins(manifest)
    symbols = {language: {symbol_key(item) for item in manifest[language]}
               for language in ("python", "typescript")}
    symbols["python"] -= paired
    for language, other in (("python", "typescript"), ("typescript", "python")):
        gaps = symbols[language] - symbols[other]
        allowed = manifest["allowlist"].get(language, {})
        for key in sorted(gaps):
            reason = allowed.get(key)
            if not isinstance(reason, str) or not reason.strip():
                print(f"{language} only: {key} (unallowed)", file=sys.stderr)
                valid = False
            elif report:
                print(f"{language} only: {key} ({reason})")
        for key in sorted(allowed.keys() - gaps):
            print(f"Stale {language} allowlist entry: {key}", file=sys.stderr)
            valid = False
    return valid


def render(manifest):
    # One signature per line gives diffs a stable, readable unit.
    header = {key: value for key, value in manifest.items() if key not in {"python", "typescript"}}
    sections = [json.dumps(header, indent=2, sort_keys=True).removesuffix("\n}")]
    for language in ("python", "typescript"):
        rows = ",\n".join("    " + json.dumps(item, ensure_ascii=False) for item in manifest[language])
        sections.append(f'  "{language}": [\n{rows}\n  ]')
    return ",\n".join(sections) + "\n}\n"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("generate", "check", "parity"))
    args = parser.parse_args(argv)
    path = ROOT / "orm/api-manifest.json"
    try:
        existing = path.read_text(encoding="utf-8")
        baseline = json.loads(existing)
        manifest = collect(ROOT, baseline["allowlist"])
        matched = parity(manifest, report=args.command == "parity")
        if args.command == "parity":
            return 0 if matched else 1

        generated = render(manifest)
        if args.command == "generate":
            if matched:
                path.write_text(generated, encoding="utf-8")
            return 0 if matched else 1

        if existing != generated:
            sys.stderr.writelines(difflib.unified_diff(
                existing.splitlines(keepends=True), generated.splitlines(keepends=True),
                fromfile="orm/api-manifest.json", tofile="regenerated",
            ))
            return 1
        if matched:
            print(f"API manifest matches. ORM versions: {manifest['version']}.")
        return 0 if matched else 1
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
