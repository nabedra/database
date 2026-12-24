# More machines

A database can work on several machines. They share the queries, and when one stops the others go on. Your programs
don't change.

You need machines with Linux, the same version of Nabedra and a bucket that all of them can reach, such as one in
S3. The practice bucket of [Your first query](first-query.md) is only for one computer. The machines have to reach
each other on port 8000, TCP and UDP.

## The first machine

It is started like any database:

<!-- on: first -->
```sh
cargo install nabedra-database --locked
python3 -m venv .venv
. .venv/bin/activate
pip install nabedra
nabedra database init --storage s3://my-company/nabedra
nabedra database serve
```

## Add one

In a second terminal on the first machine:

<!-- on: first -->
```sh
. .venv/bin/activate
nabedra database invite
```

```text
printf %s 'nabedra-join-...' | nabedra database join 10.0.0.1:8000 --token-stdin
nabedra database serve

Run these two lines on the new machine. The token works once, until 2026-12-24T07:42Z. To end it before: nabedra database invite --revoke 3e08dd8f
```

The long word is a token. It lets one machine in and ends after 15 minutes. Install the program on the new machine,
which needs its own permission to use the bucket:

<!-- on: second -->
```sh
cargo install nabedra-database --locked
python3 -m venv .venv
. .venv/bin/activate
pip install nabedra
```

Then run there the two lines that `invite` printed. `join` checks the version, the bucket and the ports, and says
what is missing. `serve` starts the work.

<!-- on: second, the lines of invite -->

## See them

On either machine:

<!-- on: first -->
```sh
nabedra database machines
```

```text
ID        ADDRESS        STATE  THREADS   MEMORY  JOINED
b0599226  10.0.0.1:8000  works       16   64 GiB  2026-12-24T07:28Z  this machine
0b3d935c  10.0.0.2:8000  works       16   64 GiB  2026-12-24T07:31Z
```

A program connects to the machine that it runs on, at `http://127.0.0.1:8000`. To let programs on other computers
in, the server needs [a certificate](../../server/docs/cli-and-serverless.md#configure-and-run).

## Take one out

Run this on the machine that leaves. It finishes its work first:

<!-- on: second -->
```sh
. .venv/bin/activate
nabedra database leave
```

```text
Waiting until the machine has finished its work.
This machine is no longer part of the database. ...
```

If a machine broke and won't come back, run `nabedra database leave --machine ID` on another one. `machines` shows
the ID.

To let in several machines with one token, for example from a script that starts them, use
`nabedra database invite --reusable --until 2027-01-31T18:00Z`.
[More about machines](../../server/docs/cli-and-serverless.md#more-machines) has the rest.
