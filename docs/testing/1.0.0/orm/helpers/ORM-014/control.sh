#!/usr/bin/env bash
# The negative control: both ORMs built from a copy in which no check refuses anything, asked the same
# wrong questions. Sentence (1) has to fail.
#   bash control.sh WORK
# In Python every `raise` of a QueryError becomes a call that does nothing. In TypeScript refuse(), which
# throws them all, returns instead. The checkout isn't touched.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../../../../.." && pwd)
work=$(mkdir -p "$1" && cd "$1" && pwd)/control
rm -rf "$work"
mkdir -p "$work/copy/orm" "$work/copy/docs/testing/1.0.0/orm/helpers"
cp -r "$repo/orm/python" "$repo/orm/typescript" "$work/copy/orm/"
rm -rf "$work/copy/orm/typescript/node_modules" "$work/copy/orm/typescript/dist"
cp -r "$here" "$work/copy/docs/testing/1.0.0/orm/helpers/ORM-014"

python3 - "$work/copy/orm/python/src" <<'PY'
import ast, pathlib, sys


class Unchecked(ast.NodeTransformer):
    removed = 0

    def visit_Raise(self, node):
        if isinstance(node.exc, ast.Call) and getattr(node.exc.func, "id", None) in ("QueryError", "unknown_name"):
            Unchecked.removed += 1
            return ast.copy_location(ast.Expr(node.exc), node)
        return node


for path in pathlib.Path(sys.argv[1]).rglob("*.py"):
    path.write_text(ast.unparse(Unchecked().visit(ast.parse(path.read_text()))))
print(f"control: {Unchecked.removed} checks removed from the Python ORM")
PY
mistakes="$work/copy/orm/typescript/src/mistakes.ts"
grep -q '  throw error // node-do-not-add-exception-line' "$mistakes"
sed -i 's|  throw error // node-do-not-add-exception-line|  return undefined as never|' "$mistakes"

bash "$work/copy/docs/testing/1.0.0/orm/helpers/ORM-014/run.sh" "$work/build" wrong >"$work/run.log" 2>&1 || { tail -20 "$work/run.log"; exit 1; }

python3 - "$work/build/tsapp/wrong" <<'PY'
import json, sys
folder = sys.argv[1]
questions = json.load(open(f"{folder}/manifest.json"))["questions"]
counted = [id for id in questions if questions[id]["counted"]]
for language in ("python", "typescript"):
    results = json.load(open(f"{folder}/{language}.json"))["results"]
    sent = [id for id in counted if any(r["operation"] != "files.describe" for r in results[id]["requests"])]
    refused = [id for id in counted if results[id]["error"] and id not in sent]
    print(f"control, {language}: {len(sent)} of {len(counted)} wrong questions sent a request, {len(refused)} were"
          f" still refused: (1) {'FAILS, as it must' if sent else 'passes, so the check proves nothing'}")
PY
