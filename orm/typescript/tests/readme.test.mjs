// The TypeScript of README.md and docs/reference.md is one program, and tsc in strict mode has nothing to say about it.
import assert from "node:assert/strict"
import { mkdir, readFile, writeFile } from "node:fs/promises"
import { test } from "node:test"
import { fileURLToPath } from "node:url"
import ts from "typescript"

test("the examples of the README and the reference compile", async () => {
  const pages = await Promise.all(["../README.md", "../docs/reference.md"].map(page => readFile(new URL(page, import.meta.url), "utf8")))
  const examples = [...pages.join("\n").matchAll(/^```typescript\n(.*?)^```/gms)].map(([, code]) => code)
    .filter(code => !code.includes("@aws-sdk"))  // Needs a package that this one doesn't.
  assert.ok(examples.length > 12)
  const file = fileURLToPath(new URL("../build/readme.ts", import.meta.url))
  await mkdir(new URL("../build", import.meta.url), { recursive: true })
  await writeFile(file, `declare const username: string, password: string\n${examples.map(code => code.includes("nabedra/cache") ? `{\n${code.replace(/^import .*\n/m, "")}}\n` : code).join("\n")}
import { Cache } from "nabedra/cache"\n`)
  const program = ts.createProgram([file], {
    strict: true, noEmit: true, target: ts.ScriptTarget.ES2023, lib: ["lib.es2024.d.ts", "lib.esnext.disposable.d.ts"],
    module: ts.ModuleKind.NodeNext, types: ["node"],
  })
  const found = ts.getPreEmitDiagnostics(program).map(({ file: where, start, messageText }) =>
    `${where?.text.slice(start, start + 60)}: ${ts.flattenDiagnosticMessageText(messageText, "\n")}`)
  assert.deepEqual(found, [])
})
