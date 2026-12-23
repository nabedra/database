import { readFileSync } from "node:fs"
import { resolve } from "node:path"
import ts from "typescript"

const [, , directory, modules, exclusions] = process.argv
const { exports } = JSON.parse(readFileSync("package.json", "utf8"))
const exclude = new Set(JSON.parse(exclusions))
const entryPoints = JSON.parse(modules).map(suffix => {
  const path = suffix ? "./" + suffix.replaceAll(".", "/") : "."
  return ["nabedra" + (suffix ? "." + suffix : ""), resolve(directory, exports[path].types.replace(/^\.\/dist\//, ""))]
})

const program = ts.createProgram(entryPoints.map(([, path]) => path), {
  module: ts.ModuleKind.NodeNext,
  types: [],
})
const checker = program.getTypeChecker()
const entries = []
const text = node => node?.getText() ?? null
const has = (node, flag) => (ts.getCombinedModifierFlags(node) & flag) !== 0
const names = new Map([
  ["[Symbol.asyncIterator]", "iterator"],
  ["[Symbol.dispose]", "dispose"],
  ["[Symbol.asyncDispose]", "dispose"],
])

function add(module, symbol, kind, node, returns = text(node.type), metadata = {}) {
  const params = (node.parameters ?? []).map(param => ({
    name: text(param.name),
    kind: param.dotDotDotToken ? "rest" : ts.isIdentifier(param.name) ? "positional" : "destructured",
    type: text(param.type),
    ...(param.questionToken ? { optional: true } : {}),
  }))
  const typeParams = node.typeParameters?.map(text)
  entries.push({ module, symbol, kind, params, returns, ...(typeParams ? { typeParams } : {}), ...metadata })
}

function addMember(module, owner, node) {
  if (has(node, ts.ModifierFlags.Private | ts.ModifierFlags.Protected) ||
      node.name?.kind === ts.SyntaxKind.PrivateIdentifier) return
  if (ts.isConstructorDeclaration(node)) {
    add(module, owner + ".constructor", "constructor", node)
    return
  }
  const name = text(node.name)
  const symbol = owner + "." + (names.get(name) ?? name ??
    (ts.isIndexSignatureDeclaration(node) ? "[index]" : "[call]"))
  const native = names.has(name) ? { nativeSymbol: owner + "." + name } : {}
  const isStatic = has(node, ts.ModifierFlags.Static)
  if (ts.isGetAccessorDeclaration(node) || ts.isSetAccessorDeclaration(node)) {
    add(module, symbol, ts.isGetAccessorDeclaration(node) ? "property" : "setter", node, text(node.type), native)
  } else if (ts.isMethodDeclaration(node) || ts.isMethodSignature(node) || !name) {
    add(module, symbol, isStatic ? "staticMethod" : "method", node, text(node.type),
      { ...native, ...(node.questionToken ? { optional: true } : {}) })
  } else {
    add(module, symbol, isStatic ? "staticProperty" : "property", node, text(node.type),
      { readonly: has(node, ts.ModifierFlags.Readonly),
        ...(node.questionToken ? { optional: true } : {}),
        ...(node.initializer ? { value: text(node.initializer) } : {}) })
  }
}

const unwrap = node => ts.isParenthesizedTypeNode(node) ? unwrap(node.type) : node

// A type such as Column is made of parts, one for each kind of value. Its members are those of all the parts. A part that is
// exported has rows of its own.
function* partsOf(node, exported, seen = new Set()) {
  node = unwrap(node)
  if (ts.isIntersectionTypeNode(node)) for (const type of node.types) yield* partsOf(type, exported, seen)
  else if (ts.isConditionalTypeNode(node)) for (const type of [node.trueType, node.falseType]) yield* partsOf(type, exported, seen)
  else if (ts.isTypeLiteralNode(node)) yield* node.members
  else if (ts.isTypeReferenceNode(node) || ts.isExpressionWithTypeArguments(node)) {
    let symbol = checker.getSymbolAtLocation(node.typeName ?? node.expression)
    if (symbol && symbol.flags & ts.SymbolFlags.Alias) symbol = checker.getAliasedSymbol(symbol)
    if (!symbol || exported.has(symbol) || seen.has(symbol)) return
    seen.add(symbol)
    for (const declaration of symbol.declarations ?? []) {
      if (ts.isInterfaceDeclaration(declaration)) {
        yield* declaration.members
        for (const clause of declaration.heritageClauses ?? []) for (const type of clause.types) yield* partsOf(type, exported, seen)
      } else if (ts.isTypeAliasDeclaration(declaration)) yield* partsOf(declaration.type, exported, seen)
    }
  }
}
// [kind] and the like only tell types apart. Nobody can write them.
const isMark = node => node.name !== undefined && ts.isComputedPropertyName(node.name) && ts.isIdentifier(node.name.expression)

for (const [module, path] of entryPoints) {
  const source = program.getSourceFile(path)
  if (!source) throw new Error(`Missing declaration for ${module}: ${path}`)
  const all = checker.getExportsOfModule(checker.getSymbolAtLocation(source))
  const known = new Set(all.map(each => each.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(each) : each))
  for (const exported of all) {
    const name = exported.name
    if (module === "nabedra" && exclude.has(name)) continue
    const symbol = exported.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(exported) : exported
    if (!symbol.declarations?.length) throw new Error(`Unresolved export ${module}:${name}`)
    for (const node of symbol.declarations) {
      if (ts.isClassDeclaration(node) || ts.isInterfaceDeclaration(node)) {
        const kind = ts.isClassDeclaration(node) ? "class" : "interface"
        add(module, name, kind, node, null, { bases: (node.heritageClauses ?? []).map(text) })
        for (const member of node.members) addMember(module, name, member)
      } else if (ts.isFunctionDeclaration(node) || ts.isTypeAliasDeclaration(node)) {
        add(module, name, ts.isFunctionDeclaration(node) ? "function" : "type", node)
        if (ts.isTypeAliasDeclaration(node) && (ts.isIntersectionTypeNode(unwrap(node.type)) || ts.isConditionalTypeNode(unwrap(node.type)))) {
          for (const member of partsOf(node.type, known)) if (!isMark(member)) addMember(module, name, member)
        }
      } else if (ts.isSourceFile(node)) {
        // export * as name from "...": a namespace of another manifest module.
        const target = entryPoints.find(([, path]) => resolve(path) === resolve(node.fileName))
        if (!target) throw new Error(`Namespace export ${module}:${name} is not a manifest module`)
        add(module, name, "namespace", { parameters: [] }, target[0])
      } else if (ts.isVariableDeclaration(node)) {
        add(module, name, "constant", node, text(node.type), node.initializer ? { value: text(node.initializer) } : {})
      } else {
        throw new Error(`Unsupported export ${module}:${name} (${ts.SyntaxKind[node.kind]})`)
      }
    }
  }
}
process.stdout.write(JSON.stringify(entries))
