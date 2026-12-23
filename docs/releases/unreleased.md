# Unreleased

Changes on `main` that the next release names.

## More machines with one command (OLAP)

`nabedra database invite` prints two lines. Run them on a new machine and it works for the
database. `machines` shows the machines, and `leave` takes one out after its work is finished. See
[more machines](../../server/docs/cli-and-serverless.md#more-machines).

Many machines can join at the same time, with one token and while queries run: they are let in
together, and a query that runs goes on. When machines crash, reads wait for the others to take over
instead of failing. That takes up to 20 seconds when the crashed machine led the others.

Changes that break what worked before:

- `nabedra database serve` runs one machine in one process. `--local-workers`, `--mode`,
  `--storage` and `--region` are gone from it. The most threads of a machine are set by
  `init --threads-per-worker`, for OLAP no longer by `serve`.
- `init` makes a fixed database without `--mode`, and `--region` is only needed when the AWS
  settings of the machine have none.
- A server that listens on more than the machine itself, but has no certificate, answers requests of
  clients only from the machine itself.
- An OLAP database that an earlier `nabedra database init` made is refused, because each machine now
  measures its processors and memory instead of reading them from the configuration. Make a new
  database and load the rows again.
- Machines of one database need the same version.

## A cluster without work leaves the bucket alone (OLAP)

Machines no longer write a file every few seconds to say that they are alive, and no machine stays
in charge when there is nothing to do. The machines ask each other who is alive, and the bucket
decides only when something changes. A machine that was wrongly thought dead costs time, never an
answer or a file.

A query holds on to the files it reads for one minute and extends that while it runs, however long
it takes. When it cannot extend, for example because its machine stood still, it fails with a clear
error and can be sent again.

Changes that break what worked before:

- A cluster that an earlier version made is refused, because the bucket now keeps other facts about
  its machines. Make a new database and load the rows again.
- `heartbeat_ms` and `expiry_ms` are gone from `lifecycle` in the configuration, and a configuration
  that has them is refused.
- The status of a cluster says for each machine `answers`, true or false, in place of
  `heartbeat_age_seconds`. `controller.active` is false while the cluster has nothing to do.
