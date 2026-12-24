import assert from "node:assert/strict"
import { execFileSync } from "node:child_process"
import { fileURLToPath } from "node:url"
import { test } from "node:test"
import * as orm from "nabedra"
import { Cache } from "nabedra/cache"
import * as events from "nabedra/events"
import * as deployment from "nabedra/deployment"
import * as aws from "nabedra/aws"
import * as gateway from "nabedra/gateway"
import * as cli from "nabedra/cli"
import * as sink from "nabedra/events/sink"

const root = ["AuthenticationError", "AwsCredentials", "BatchStream", "Cache", "Cluster", "ConflictError", "DB", "Database",
  "Gateway", "GatewayContext", "HTTPResponse", "KubernetesProvider", "LimitExceededError",
  "NabedraError", "NotFoundError", "OverloadedError", "ProtocolError", "ProviderError", "Query", "QueryError",
  "RequestReceipt", "S3", "StorageError", "StreamAbandonedError", "StreamExpiredError", "StreamSnapshot",
  "StreamUnsupportedError", "Table", "TableMembership", "TransportError", "UnknownOutcomeError", "ValidationError",
  "alias", "bool", "buckets", "bytes", "concat", "count", "date", "decimal", "denseRank", "float", "greatest", "int", "least", "list", "model",
  "rank", "record", "rowNumber", "serve", "shape", "text", "timestamp", "value", "when"]
/** What each language needs of its own to make models, columns and values. */
const onlyTypeScript = ["alias", "bool", "bytes", "date", "decimal", "float", "int", "list", "model", "record", "shape", "text", "timestamp", "value"]
const onlyPython = ["Expression", "Model", "Row", "Untyped", "col", "column",
  "AsyncBatchStream", "AsyncDatabase", "AsyncQuery", "AsyncRequestReceipt", "AsyncStreamSnapshot", "AsyncTable"]
/** Types in both. They exist in a program of Python, and only in the declarations of TypeScript. */
const types = ["BadRows", "Column", "Condition", "FileFormat", "JoinKind", "Loaded", "Ordering", "SaveMode", "TableInfo", "Value", "When"]
const camelCase = name => name.replace(/_([a-z])/g, (_, letter) => letter.toUpperCase())

const eventValues = ["Batch", "Decimal", "Event", "Events", "EventsError", "EventsProtocolError", "EventsTransportError",
  "EventsUnknownOutcomeError", "Lease", "PublishRecord", "Subscription"]

function classMembers(prototype) {
  return Object.getOwnPropertyNames(prototype).filter(name => name !== "constructor").sort()
}

test("package has the Python ORM and Events exports with camelCase public members", () => {
  assert.deepEqual(Object.keys(orm).sort(), root)
  assert.deepEqual(Object.keys(events).sort(), eventValues)
  assert.deepEqual(Object.keys(deployment).sort(), [
    "AutomaticGrowth", "CloudLifecycleControl", "DockerGrowthAdapter", "DockerProvider", "DockerWorker",
    "EbsLinuxHost", "Ec2GrowthAdapter", "Ec2PoolSlot", "Ec2Provider", "EksGrowthAdapter", "EksProvider", "EksReplacementVerifier",
    "GrowthController", "GrowthTarget", "HostObservation", "ProviderObservation",
  ])
  assert.deepEqual(Object.keys(aws).sort(), ["AwsCredentials", "defaultCredentials"])
  assert.deepEqual(Object.keys(gateway).sort(), ["AwsCredentials", "Gateway", "GatewayContext", "HTTPResponse", "Headers", "Operation", "Receipt", "S3"])
  assert.deepEqual(Object.keys(cli).sort(), ["main"])
  assert.deepEqual(Object.keys(sink).sort(), ["main"])
  assert.equal(orm.DB, orm.Database)
  assert.equal(orm.Cache, Cache)
  assert.deepEqual(classMembers(Cache.prototype), ["close", "delete", "expire", "get", "increment", "persist", "set", "ttlMs"])
  assert.equal(new orm.Database("http://localhost", "test", { mode: "olap" }).mode, "olap")
  assert.deepEqual(classMembers(orm.Database.prototype),
    ["close", "createTable", "mode", "read", "receipt", "submit", "table", "tableById", "tableMemberships", "tables", "withSignal"])
  assert.deepEqual(classMembers(orm.Table.prototype),
    ["addColumn", "delete", "describe", "drop", "dropColumn", "export", "get", "insert", "insertMany", "load", "name", "update", "upsert"])
  assert.deepEqual(classMembers(orm.Query.prototype),
    ["collect", "count", "distinct", "explain", "explode", "first", "join", "limit", "orderBy", "save", "select", "show", "stream",
      "streamArrow", "streamSnapshot", "toArrow", "union", "where", "withColumns"])
  assert.deepEqual(classMembers(orm.Cluster.prototype), ["autoscale", "scale", "status"])
  assert.deepEqual(classMembers(orm.RequestReceipt.prototype), ["poll", "terminal", "wait"])
  assert.deepEqual(classMembers(orm.Gateway.prototype), ["aclose", "close", "handle", "handleAsync", "middleware"])
})

test("compares exports with the Python package", { skip: !process.env.NABEDRA_TEST_PYTHON }, () => {
  const source = fileURLToPath(new URL("../../python/src", import.meta.url))
  const script = [
    "import json, sys",
    "sys.path.insert(0, sys.argv[1])",
    "import nabedra, nabedra.deployment, nabedra.events",
    "print(json.dumps([nabedra.__all__, nabedra.events.__all__, nabedra.deployment.__all__]))",
  ].join("\n")
  const [rootNames, eventNames, deploymentNames] = JSON.parse(execFileSync(process.env.NABEDRA_TEST_PYTHON,
    ["-c", script, source], { encoding: "utf8", timeout: 10_000 }))
  assert.deepEqual(rootNames.filter(name => !onlyPython.includes(name) && !types.includes(name)).map(camelCase).sort(),
    Object.keys(orm).filter(name => !onlyTypeScript.includes(name)).sort())
  assert.deepEqual(eventNames.sort(), Object.keys(events).filter(name => name !== "Decimal").sort())
  assert.deepEqual(deploymentNames.filter(name => name !== "StatefulGrowthAdapter").sort(), Object.keys(deployment).sort())
})
