// Ask every question of the generated questions.mjs and write down what happened.
//   CHECK_URL=... node run_typescript.mjs DIR      (run_typescript.mjs has to sit where "nabedra" resolves)
import { readFileSync, writeFileSync } from "node:fs"
import path from "node:path"
import { pathToFileURL } from "node:url"
import { inspect } from "node:util"

const dir = path.resolve(process.argv[2])
const url = process.env.CHECK_URL
const manifest = JSON.parse(readFileSync(`${dir}/manifest.json`, "utf8"))
const questions = await import(pathToFileURL(`${dir}/questions.mjs`).href)
const server = async (at, method = "GET") => (await fetch(url + at, { method })).json()

await questions.create()
const found = {}
for (const id of Object.keys(manifest.typescript)) {
  await server("/reset", "POST")
  let result = { error: null }
  try {
    await questions[id]()
  } catch (error) {
    // The first frame of the stack is the line a reader is sent to.
    const frames = String(error.stack).split("\n").filter(line => /^\s+at /.test(line))
    const at = frames.map(line => /(?:\(|at )(?:file:\/\/)?(?:async )?([^()]+?):(\d+):(\d+)\)?$/.exec(line))
    const own = at.find(match => match?.[1].endsWith("questions.mjs"))
    result = {
      error: error.constructor.name,
      message: String(error.message),
      file: at[0] ? path.basename(at[0][1]) : null,
      line: at[0] ? Number(at[0][2]) : null,
      my_line: own ? Number(own[2]) : null,
      last_frame: at[0]?.[1].endsWith("questions.mjs") ? "mine" : at[0]?.[1].includes("node_modules/nabedra") ? "the ORM" : at[0]?.[1] ?? null,
      printed: inspect(error),
    }
  }
  await new Promise(done => setTimeout(done, 100))
  result.requests = (await server("/log")).map(({ operation, payload }) => ({ operation, payload }))
  found[id] = result
}
writeFileSync(`${dir}/typescript.json`, JSON.stringify({ results: found }, null, 1))
