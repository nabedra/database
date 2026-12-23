// ORM-008 (4) for TypeScript: walk the declarations of everything the package exports and find `any`.
//
//   node public.mjs WORK_DIR
//
// It follows every exported name of every entry point into the types it mentions, and skips private members and
// those with a leading underscore. The negative control builds a copy with the types of alias() removed.
import { execFileSync, spawnSync } from "node:child_process"
import { cpSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs"
import { join, relative, resolve } from "node:path"

const work = resolve(process.argv[2])
const ts = (await import(join(work, "node/node_modules/typescript6/lib/typescript.js"))).default

function walk(root) {
  const manifest = JSON.parse(readFileSync(join(root, "package.json"), "utf8"))
  const entries = Object.entries(manifest.exports).map(([name, target]) => [name, join(root, target.types)])
  const program = ts.createProgram(entries.map(([, file]) => file), {
    strict: true, noEmit: true, module: ts.ModuleKind.NodeNext, moduleResolution: ts.ModuleResolutionKind.NodeNext,
    target: ts.ScriptTarget.ES2023, types: ["node"], typeRoots: [join(work, "ts/node_modules/@types")],
  })
  const checker = program.getTypeChecker()
  const inside = node => node.getSourceFile().fileName.startsWith(join(root, "dist"))
  const found = new Map()
  const visited = new Set()
  let exported = 0

  const real = symbol => symbol && symbol.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(symbol) : symbol
  const hidden = node => {
    if (!node.name) return false
    if (ts.isPrivateIdentifier(node.name)) return true
    if (!(ts.isClassElement(node) || ts.isTypeElement(node))) return false
    return Boolean(ts.getCombinedModifierFlags(node) & ts.ModifierFlags.Private) || node.name.getText().startsWith("_")
  }
  // What the `any` belongs to: a signature somebody calls or reads, or a type used to work out other types.
  const role = node => {
    if (ts.isConditionalTypeNode(node.parent) && node.parent.extendsType === node) return "condition of a type"
    for (let at = node; at; at = at.parent) {
      if (ts.isFunctionLike(at) && !ts.isFunctionTypeNode(at) || ts.isPropertyDeclaration(at)) return "signature"
      if (ts.isPropertySignature(at)) return "signature"
      if (ts.isTypeAliasDeclaration(at)) return "type definition"
    }
    return "signature"
  }
  const record = (node, label, what) => {
    const file = node.getSourceFile()
    const { line, character } = file.getLineAndCharacterOfPosition(node.getStart())
    const place = `${relative(join(root, "dist"), file.fileName)}:${line + 1}:${character + 1}`
    if (!found.has(place)) {
      const text = file.text.split("\n")[line].trim()
      found.set(place, { place, reached_from: label, role: what, text: text.slice(0, 200) })
    }
  }
  const visit = (node, label) => {
    if (hidden(node)) return
    if (node.kind === ts.SyntaxKind.AnyKeyword) record(node, label, role(node))
    if (ts.isParameter(node) && !node.type && !ts.isSetAccessor(node.parent)) record(node, label, "signature")
    const reference = ts.isTypeReferenceNode(node) ? node.typeName
      : ts.isExpressionWithTypeArguments(node) ? node.expression
      : ts.isTypeQueryNode(node) ? node.exprName
      : ts.isImportTypeNode(node) ? node.qualifier : undefined
    if (reference) follow(real(checker.getSymbolAtLocation(reference)), label)
    ts.forEachChild(node, child => visit(child, label))
  }
  const follow = (symbol, label) => {
    if (!symbol || visited.has(symbol)) return
    visited.add(symbol)
    for (const declaration of symbol.declarations ?? []) {
      if (inside(declaration) && !ts.isSourceFile(declaration)) visit(declaration, label)
    }
  }
  for (const [entry, file] of entries) {
    const module = checker.getSymbolAtLocation(program.getSourceFile(file))
    if (!module) continue  // an entry without exports, such as the command
    for (const symbol of checker.getExportsOfModule(module)) {
      exported++
      follow(real(symbol), `${entry === "." ? "nabedra" : "nabedra" + entry.slice(1)} ${symbol.name}`)
    }
  }
  const problems = ts.getPreEmitDiagnostics(program).map(each => ts.flattenDiagnosticMessageText(each.messageText, " "))
  return { entry_points: entries.length, exports: exported, declarations: visited.size, found: [...found.values()], problems }
}

const installed = join(work, "ts/node_modules/nabedra")
const results = { real: walk(installed) }

// The negative control: the same package built from a copy whose alias() has no types.
const copy = join(work, "public/control-ts")
rmSync(copy, { recursive: true, force: true })
cpSync(join(work, "src/orm/typescript"), copy, {
  recursive: true, filter: source => !source.includes("node_modules") && !source.endsWith(".tgz") && !source.includes("/dist"),
})
symlinkSync(join(work, "src/orm/typescript/node_modules"), join(copy, "node_modules"))
const model = join(copy, "src/model.ts")
const before = readFileSync(model, "utf8")
const after = before
  .replace("export function alias<S extends Shape>(original: S): S {", "export function alias(original) {")
  .replace("return modelObject({ ...owner }) as unknown as S", "return original")
if (after === before || after.includes("as unknown as S\n}")) throw new Error("alias() is not where the control expects it")
writeFileSync(model, after)
const built = spawnSync(join(copy, "node_modules/.bin/tsc"),
  ["-p", "tsconfig.json", "--noImplicitAny", "false", "--noEmitOnError", "false"], { cwd: copy, encoding: "utf8" })
if (built.status !== 0) console.log("control build:", built.stdout)
results.control = walk(copy)
writeFileSync(join(work, "public-typescript.json"), JSON.stringify(results, null, 1) + "\n")

const key = each => `${each.place.split(":")[0]} | ${each.role} | ${each.text}`
const roles = {}
for (const each of results.real.found) roles[each.role] = (roles[each.role] ?? 0) + 1
console.log(`entry points ${results.real.entry_points}, exports ${results.real.exports}, declarations walked ${results.real.declarations}`)
console.log("any:", results.real.found.length, roles, "compiler problems:", results.real.problems.length)
for (const each of results.real.problems.slice(0, 5)) console.log("    problem:", each.slice(0, 200))
for (const each of results.real.found) console.log(`    ${each.role} | ${each.place} | ${each.reached_from} | ${each.text}`)
const known = new Set(results.real.found.map(key))
console.log("control, new with the types of alias() removed:", results.control.found.filter(each => !known.has(key(each))).map(key))
