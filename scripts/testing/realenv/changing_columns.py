#!/usr/bin/env python3.11
"""Programs that keep their models open while another one changes the columns of the tables.

`journey` starts a real server. One program in Python and one in TypeScript open their models and ask their
questions. Then this one adds, drops, renames, moves and replaces columns, or makes a table again, on the left or on
the right side of a join, while the others keep asking. Every answer must be the one that the rows of that moment
give, or a refusal. At the end of each change a question that can still be answered must be, and a refusal must name
the column and the model:

    changing_columns.py journey --engine olap --binary nabedra-db --directory new-directory

The TypeScript ORM has to be built. With `--orm` the programs use the ORMs of another checkout, and with
`--without-names` the plans that they write by hand have no names of columns, as before 0.6.0. An OLTP table has no
joins, unions, totals or drop_column, so there a table is made again with other columns.
"""
import argparse
from contextlib import closing
from functools import partial
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import uuid

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
ORDERS = {"id": "int", "spare": "int?", "shop": "int?", "price": "int?", "cost": "int?"}
SHOPS = {"id": "int", "old": "int?", "rent": "int?", "size": "int?"}
# What each model of the programs knows. Full is the whole table and Part has less, in another order.
MODELS = {"Full": (ORDERS, SHOPS),
          "Part": ({name: ORDERS[name] for name in ("cost", "id", "price", "shop")},
                   {name: SHOPS[name] for name in ("rent", "id")})}


# The program that keeps its models


def questions(db, suffix, engine, names):
    """What the program asks, by name. Each is made once, before the tables change, and asked many times."""
    from nabedra import Column, Model, col, count

    class FullOrder(Model, table=f"orders_{suffix}", key="id"):
        id: Column[int]
        spare: Column[int | None]
        shop: Column[int | None]
        price: Column[int | None]
        cost: Column[int | None]

    class FullShop(Model, table=f"shops_{suffix}", key="id"):
        id: Column[int]
        old: Column[int | None]
        rent: Column[int | None]
        size: Column[int | None]

    class PartOrder(Model, table=f"orders_{suffix}", key="id"):
        cost: Column[int | None]
        id: Column[int]
        price: Column[int | None]
        shop: Column[int | None]

    class PartShop(Model, table=f"shops_{suffix}", key="id"):
        rent: Column[int | None]
        id: Column[int]

    def rows(query):
        return lambda: [list(vars(row).values()) for row in query.collect()]

    def whole(query):
        return lambda: [vars(row) for row in query.collect()]

    asked = {}
    for model, order, shop in (("Full", FullOrder, FullShop), ("Part", PartOrder, PartShop)):
        orders, shops = db.table(order), db.table(shop)
        mine = {
            "count": orders.where(order.price > 50).count,
            "rows": rows(orders.select(order.id, order.price, order.cost).order_by(order.id)),
            "whole": whole(orders.order_by(order.id)),
            "get": lambda table=orders: (lambda row: row and vars(row))(table.get(3)),
        }
        if engine == "olap":
            joined = orders.join(shops, on=order.shop == shop.id)
            both = orders.select(v=order.price).union(shops.select(v=shop.rent))
            stream = orders.select(order.id, order.cost)
            mine |= {
                "total": rows(orders.select(total=order.price.sum(), n=count())),
                "stream": lambda query=stream: sorted(
                    [row.id, row.cost] for batch in query.stream(batch_rows=5) for row in batch),
                "join count": joined.where(shop.rent > 15).select(order.id).count,
                "join total": rows(joined.select(rent=shop.rent.sum(), cost=order.cost.sum())),
                "join right side": rows(shops.join(orders, on=order.shop == shop.id)
                                        .select(price=order.price.sum(), rent=shop.rent.sum())),
                "union total": rows(both.select(total=col.v.sum(), n=count())),
                "union count": both.where(col.v > 15).count,
            }
        asked |= {f"{model} {name}": ask for name, ask in mine.items()}
    named = db.table(f"orders_{suffix}")
    asked |= {"Named count": named.where(col.price > 50).count,
              "Named rows": rows(named.select(col.id, col.price, col.cost).order_by(col.id))}

    def by_hand(operation, *steps):
        """A plan that the program writes itself. It knows the columns from its own text and asks only for the ID."""
        source = {"table": db.table(f"orders_{suffix}").describe().id}
        if names:
            source["columns"] = list(ORDERS)
        done = db.submit(operation, {"plan": {"version": 2, "from": source, "steps": list(steps)}}).wait(timeout=60)
        if done.error is not None:
            raise done.error if isinstance(done.error, Exception) else ValueError(str(done.error))
        return done.result

    def hand_rows():
        found = by_hand("query.collect", {"do": "sort", "by": [["asc", ["col", 0]]]},
                        {"do": "select", "columns": [["id", ["col", 0]], ["price", ["col", 3]], ["cost", ["col", 4]]]})
        return [list(row) for row in zip(*found["values"], strict=True)]

    asked["Hand count"] = lambda: by_hand("query.count", {"do": "where", "all": [["gt", ["col", 3], ["int", "50"]]]})
    asked["Hand rows"] = hand_rows
    return asked


def program():
    from nabedra import Database

    asked = {}
    db = None
    for line in sys.stdin:
        said = json.loads(line)
        if "suffix" in said:
            db = Database(said["url"], said["token"], mode=said["engine"], timeout=60)
            asked = questions(db, said["suffix"], said["engine"], said["names"])
            print("{}", flush=True)
            continue
        while True:
            for name, ask in asked.items():
                try:
                    answer = {"answer": ask()}
                except Exception as error:  # Every refusal is judged by the other side.
                    answer = {"refused": f"{type(error).__name__}: {error}"}
                print(json.dumps({"question": name, **answer}), flush=True)
            if not said["until"] or os.path.exists(said["until"]):
                break
        print("{}", flush=True)


# What is right


class Tables:
    """The tables as this program made them, and the questions answered over plain rows."""

    def __init__(self, columns, rows, made=None):
        self.columns, self.rows = columns, rows
        self.made = made or {side: 0 for side in columns}

    def copy(self):
        return Tables({side: dict(columns) for side, columns in self.columns.items()},
                      {side: [dict(row) for row in rows] for side, rows in self.rows.items()}, dict(self.made))

    def changed(self, model, question):
        """The columns that the program knows and that are gone or have another type."""
        orders, shops = MODELS.get(model, MODELS["Full"])
        used = {"orders": orders}
        if "join" in question or "union" in question:
            used["shops"] = shops
        return {name for side, known in used.items() for name, kind in known.items()
                if self.columns[side].get(name) != kind}, \
               {name for side, known in used.items() for name in known if name not in self.columns[side]}

    def answer(self, model, question):
        """The right answer, or a TypeError or KeyError when there is none."""
        orders, shops = self.rows["orders"], self.rows["shops"]
        known = MODELS.get(model, MODELS["Full"])[0]
        for name in known:
            self.columns["orders"][name]

        def above(value, limit):
            return value is not None and value > limit

        def total(values):
            found = [value + 0 for value in values if value is not None]
            return sum(found) if found else None

        ordered = sorted(orders, key=lambda row: row["id"])
        if question == "count":
            return sum(above(row["price"], 50) for row in orders)
        if question == "rows":
            return [[row["id"], row["price"], row["cost"]] for row in ordered]
        if question == "whole":
            return [{name: row[name] for name in known} for row in ordered]
        if question == "get":
            return next(({name: row[name] for name in known} for row in orders if row["id"] == 3), None)
        if question == "total":
            return [[total(row["price"] for row in orders), len(orders)]]
        if question == "stream":
            return [[row["id"], row["cost"]] for row in ordered]
        if question.startswith("join"):
            pairs = [(order, shop) for order in orders for shop in shops
                     if order["shop"] is not None and order["shop"] == shop["id"]]
            if question == "join count":
                return sum(above(shop["rent"], 15) for _, shop in pairs)
            rent = total(shop["rent"] for _, shop in pairs)
            if question == "join total":
                return [[rent, total(order["cost"] for order, _ in pairs)]]
            return [[total(order["price"] for order, _ in pairs), rent]]
        values = [row["price"] for row in orders] + [row["rent"] for row in shops]
        if question == "union total":
            return [[total(values), len(values)]]
        return sum(above(value, 15) for value in values)


def send_operation(url, token, operation, payload):
    """One request without an ORM, again when the store was busy."""
    identity = str(uuid.uuid4())
    for _ in range(5):
        body = json.dumps({"request_id": identity, "operation": operation, "payload": payload}).encode()
        request = Request(url + "/v1/operations", data=body, headers={
            "Authorization": "Bearer " + token, "Content-Type": "application/json"})
        try:
            with urlopen(request, timeout=120) as response:
                return json.load(response)["data"]
        except HTTPError as error:
            refusal = json.load(error)["error"]
            if refusal["outcome"] != "unknown":
                if refusal["code"] not in ("storage_unavailable", "overloaded"):
                    break
                # Nothing was applied, so this is a new request. The same one would only give its outcome.
                identity = str(uuid.uuid4())
            time.sleep(1)
    raise ValueError(f"{operation}: {refusal}")


class Changer:
    """The other program. It sends its changes without an ORM, and keeps every state that the tables went through."""

    def __init__(self, send, suffix):
        self.send, self.suffix = send, suffix
        rows = {"orders": [{"id": n, "spare": n * 100_000, "shop": n % 4, "price": n * 10, "cost": n * 1000}
                           for n in range(12)],
                "shops": [{"id": n, "old": n * 7, "rent": n * 10 + 5, "size": n * 500} for n in range(4)]}
        self.now = Tables({"orders": dict(ORDERS), "shops": dict(SHOPS)}, rows)
        self.ids, self.states = {}, []
        for side in rows:
            self.create(side)
        self.states = [self.now.copy()]

    def create(self, side):
        columns, rows = self.now.columns[side], self.now.rows[side]
        self.ids[side] = self.send("table.create", {
            "name": f"{side}_{self.suffix}", "columns": [list(each) for each in columns.items()], "key": "id",
            "format": "parquet"})["id"]
        filled, self.now.rows[side] = rows, []
        self.states.append(self.now.copy())
        self.now.rows[side] = filled
        self.send("table.insert_many", {"table_id": self.ids[side], "columns": list(columns),
                                        "values": [[row[name] for row in rows] for name in columns]})
        self.states.append(self.now.copy())

    def add(self, side, name, kind="int?", value=lambda row: row["id"] * 13 + 1):
        self.send("table.add_column", {"table_id": self.ids[side], "column": [name, kind]})
        self.now.columns[side][name] = kind
        for row in self.now.rows[side]:
            row[name] = None
        self.states.append(self.now.copy())
        # Three rows are enough to tell the columns apart, and the others show that the column is empty.
        for row in self.now.rows[side][1:4]:
            row[name] = value(row)
            assert self.send("table.update", {"table_id": self.ids[side], "key": row["id"], "values": {name: row[name]}})
            self.states.append(self.now.copy())

    def drop(self, side, name):
        self.send("table.drop_column", {"table_id": self.ids[side], "column": name})
        del self.now.columns[side][name]
        for row in self.now.rows[side]:
            del row[name]
        self.states.append(self.now.copy())

    def again(self, side, columns, **values):
        """Drop the table and make one with the same name. Its values differ, so that an old answer is seen."""
        rows = [{name: row.get(name) for name in columns} for row in self.now.rows[side]]
        for row in rows:
            row.update({name: value(row) for name, value in values.items()})
        self.send("table.drop", {"table_id": self.ids[side]})
        self.now.columns[side], self.now.rows[side] = columns, []
        self.now.made[side] += 1
        self.now.rows[side] = rows
        self.create(side)


def changes(engine):
    """Name, side of the join and what the other program does."""
    def moved(columns):
        return dict([("id", "int"), *reversed([each for each in columns.items() if each[0] != "id"])])

    for side, known, unknown, columns in (("orders", "price", "spare", ORDERS), ("shops", "rent", "old", SHOPS)):
        other = "cost" if side == "orders" else "size"
        yield f"add to {side}", lambda c, s=side: c.add(s, "note")
        new = {known: lambda row: row["id"] * 7 + 40}
        without = {name: kind for name, kind in columns.items() if name != known}
        yield f"make {side} again in another order", lambda c, s=side, n=new, w=columns: c.again(s, moved(w), **n)
        yield f"make {side} again without {known}", lambda c, s=side, w=without: c.again(s, w)
        yield f"make {side} again with {known} as text", \
            lambda c, s=side, k=known, w=columns: c.again(s, {**w, k: "text?"}, **{k: lambda row: f"t{row['id']}"})
        if engine == "oltp":
            continue

        def move(c, s=side, w=columns):
            for name in reversed([name for name in w if name != "id"]):
                c.drop(s, name)
                # The column that joins the tables gets the same values.
                c.add(s, name, value=(lambda row: row["id"] % 4) if name == "shop" else lambda row: row["id"] * 13 + 1)

        def replaced(c, kind, value, s=side, k=known):
            c.drop(s, k)
            c.add(s, k, kind, value)

        yield f"drop {known} of {side}, which all know", lambda c, s=side, k=known: c.drop(s, k)
        yield f"drop {unknown} of {side}, which some know", lambda c, s=side, k=unknown: c.drop(s, k)
        yield f"rename {other} of {side}", lambda c, s=side, o=other: (c.drop(s, o), c.add(s, "renamed"))
        yield f"move all columns of {side}", move
        yield f"drop {known} of {side} and add it", lambda c, r=replaced: r(c, "int?", lambda row: row["id"] * 3 + 45)
        yield f"drop {known} of {side} and add it as text", lambda c, r=replaced: r(c, "text?", lambda row: f"t{row['id']}")
        yield f"drop {known} of {side} and add it as float", lambda c, r=replaced: r(c, "float?", lambda row: row["id"] * 9 + 0.5)


# Asking and judging


class Program:
    def __init__(self, language, orm, engine, url, token, names):
        env = {**os.environ, "PYTHONPATH": str(orm / "orm/python/src")}
        command = [sys.executable, __file__, "program"] if language == "python" else \
            ["node", str(HERE / "changing_columns.mjs"), str(orm / "orm/typescript/dist/index.js")]
        self.language, self.hello = language, {"url": url, "token": token, "engine": engine, "names": names}
        self.child = subprocess.Popen(command, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

    def say(self, message):
        self.child.stdin.write(json.dumps(message) + "\n")
        self.child.stdin.flush()

    def answers(self):
        while (line := self.child.stdout.readline()) != "{}\n":
            assert line, f"the {self.language} program stopped"
            yield json.loads(line)

    def open(self, suffix):
        self.say({**self.hello, "suffix": suffix})
        assert not list(self.answers())

    def ask(self, until=None):
        self.say({"until": until})
        return self.answers()


def same(answer, tables, model, question):
    try:
        return answer == tables.answer(model, question)
    except (KeyError, TypeError):
        return False


def judge(said, tables):
    """What is wrong with an answer when nothing changes any more, or None."""
    model, question = said["question"].split(" ", 1)
    changed, missing = tables.changed(model, question)
    if "answer" in said:
        if missing:
            return f"should be refused for {sorted(missing)}, and gave {said['answer']}"
        if not same(said["answer"], tables, model, question):
            try:
                right = tables.answer(model, question)
            except TypeError:
                right = "a refusal"
            return f"gave {said['answer']}, and right is {right}"
        return None
    if not changed:
        # A table opened by its name stays with the one that was dropped, and says so.
        return None if model == "Named" and tables.made["orders"] else f"should be answered, and was refused: {said['refused']}"
    # A model of TypeScript has the name of its table.
    if model in MODELS and not (any(f'"{name}"' in said["refused"] for name in changed)
                                and any(word in said["refused"] for word in (model + "Order", model + "Shop", "model orders_", "model shops_"))):
        return f"was refused without the column and the model: {said['refused']}"
    return None


def journey(args):
    sys.path[:0] = [str(HERE), str(ROOT / "server/tests"), str(ROOT / "orm/python/src")]
    if args.engine == "olap":
        from rel_e2e_olap import TOKEN, LocalCluster

        server = LocalCluster(args.binary, args.directory, 1, "8 MiB")
        started = closing(server)
    else:
        from oltp_runtime_acceptance import RuntimeServer

        args.directory.mkdir(parents=True)
        started = server = RuntimeServer(args.binary, args.directory, cli=True)
    with started:
        if args.engine == "olap":
            server.start()
        token = TOKEN if args.engine == "olap" else server.token
        send = partial(send_operation, server.url, token)
        programs = [Program(language, args.orm.resolve(), args.engine, server.url, token, not args.without_names)
                    for language in ("python", "typescript")]
        counts = {"right": 0, "refused": 0, "right while changing": 0, "refused while changing": 0}
        wrong, seen = [], {}
        part, parts = map(int, args.part.split("/"))
        chosen = list(changes(args.engine))[part - 1::parts]
        for number, (name, change) in enumerate(chosen):
            suffix = f"{number}_{uuid.uuid4().hex[:6]}"
            changer = Changer(send, suffix)
            for each in programs:
                each.open(suffix)
                for said in each.ask():
                    if fault := judge(said, changer.now):
                        wrong.append(f"{each.language}, before the change, {said['question']}: {fault}")
            stop = args.directory / f"stop-{suffix}"
            heard = {each.language: [] for each in programs}
            asking = [threading.Thread(target=lambda e=each: heard[e.language].extend(e.ask(str(stop)))) for each in programs]
            for each in asking:
                each.start()
            time.sleep(0.2)
            change(changer)
            stop.touch()
            for each in asking:
                each.join()
            for language, answers in heard.items():
                for said in answers:
                    model, question = said["question"].split(" ", 1)
                    if "refused" in said:
                        counts["refused while changing"] += 1
                    elif any(same(said["answer"], state, model, question) for state in changer.states):
                        counts["right while changing"] += 1
                    else:
                        wrong.append(f"{language}, {name}, {said['question']}, while changing: gave {said['answer']}")
            for each in programs:
                for said in each.ask():
                    fault = judge(said, changer.now)
                    if fault:
                        wrong.append(f"{each.language}, {name}, {said['question']}: {fault}")
                    else:
                        counts["right" if "answer" in said else "refused"] += 1
                    if "refused" in said:
                        seen.setdefault((each.language, said["refused"].replace(suffix, "N")), None)
            for side in changer.ids:
                send("table.drop", {"table_id": changer.ids[side]})
            print(f"{name}: {len(wrong)} wrong so far", flush=True)
        for each in programs:
            each.child.stdin.close()
            each.child.wait(timeout=30)
    (args.directory / "refusals.txt").write_text("\n".join(f"{language}: {text}" for language, text in seen) + "\n")
    print("\n".join(wrong))
    answers = sum(": gave " in fault or ", and gave " in fault for fault in wrong)
    print(json.dumps({"engine": args.engine, "changes": len(chosen), **counts, "wrong answers": answers,
                      "wrong refusals": len(wrong) - answers}))
    return 1 if wrong else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    what = parser.add_subparsers(dest="what", required=True)
    what.add_parser("program", help="the program that keeps its models. The journey starts it")
    trip = what.add_parser("journey")
    trip.add_argument("--engine", choices=("olap", "oltp"), required=True)
    trip.add_argument("--binary", type=Path, required=True)
    trip.add_argument("--directory", type=Path, required=True, help="a new directory for the store and the logs")
    trip.add_argument("--orm", type=Path, default=ROOT, help="the checkout with the ORMs of the programs")
    trip.add_argument("--without-names", action="store_true")
    trip.add_argument("--part", default="1/1", help="the first of three parts of the changes is 1/3, to run them together")
    args = parser.parse_args()
    return program() if args.what == "program" else journey(args)


if __name__ == "__main__":
    sys.exit(main())
