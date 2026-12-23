"""Judge what run.sh wrote, sentence by sentence.

    python3 analyze.py WORK/tsapp          (holds wrong/, right/ and fixed/)

It prints the counts and writes messages.tsv, one row for each wrong question and language.
"""
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).parent
ROOT = Path(sys.argv[1])
LANGUAGES = ("python", "typescript")

# Pairs that differ only in how each language writes a call, judged by reading the two messages (3).
SPELLING = {
    "J01": "on=X in Python, X alone in TypeScript",
    "L04": "per= and per",
    "F03": "format= and format, and the options object",
    "V01": "mode= and mode",
    "Z01": "join(other, on=...) and join(other, ...)",
    "Z04": "~x and x.not()",
    "Z15": "x - 1 and x.sub(1)",
    "Z19": "Order.price and s => s.price",
    "Z20": "Order.price and s => s.price",
}


def load(kind):
    folder = ROOT / kind
    manifest = json.loads((folder / "manifest.json").read_text())
    return manifest, {language: json.loads((folder / f"{language}.json").read_text())["results"]
                      for language in LANGUAGES}


def said(result):
    """The message without the place, which Python appends to it."""
    lines = result.get("message", "").split("\n")
    return " ".join(line for line in lines if not line.startswith("questions.py, line"))


def forbidden(result):
    return [request["operation"] for request in result["requests"] if request["operation"] != "files.describe"]


def refused(result):
    return result["error"] is not None and not forbidden(result)


def accepted(result):
    """A right question: the plan left for the server and the ORM had nothing against it."""
    sent = any(str(r["operation"]).startswith(("query.", "table.load")) for r in result["requests"])
    return sent and result["error"] in (None, "ProtocolError")


def spelled(message):
    """A message with the two languages' spelling of names and of calls made one."""
    message = re.sub(r"(?<=[a-z])([A-Z])", lambda found: "_" + found[1].lower(), message)
    for table, model in (("orders", "Order"), ("customers", "Customer"), ("products", "Product")):
        message = re.sub(rf"\b{table}\b(?=\.[a-z]|\)| has| with|\?|,| or)", model, message)
    message = re.sub(r"s => s\.", "col.", message)
    message = re.sub(r"alias\((\w+)\)", r"\1.alias()", message)
    for name, sign in (("gt", ">"), ("eq", "==")):
        message = re.sub(rf"\.{name}\(([^()]*)\)", rf" {sign} \1", message)
    message = re.sub(r"\{ ?([^{}]*?) ?\}", r"\1", message)
    message = re.sub(r"(\w+): ", r"\1=", message)
    message = re.sub(r"(mode|how)=", r"\1 ", message)
    message = re.sub(r"\b(bad_rows|errors|job|how)=(?= (is|can|takes))", r"\1", message)
    return message


def words(text):
    return set(re.findall(r"[A-Za-z_]+|\d+", text))


def counts(title, ids, test):
    for language in LANGUAGES:
        failed = [id for id in ids if not test(language, id)]
        print(f"{title} {language}: {len(ids) - len(failed)}/{len(ids)}" + (f"  failed: {' '.join(failed)}" if failed else ""))


def main():
    manifest, wrong = load("wrong")
    fixed_manifest, fixed = load("fixed")
    scope = {"HERE": HERE}
    exec((HERE / "fixes.py").read_text(), scope)
    fixes = scope["FIXES"]
    every = manifest["questions"]
    counted = [id for id in every if every[id]["counted"]]
    extra = [id for id in every if not every[id]["counted"]]
    print(f"{len(counted)} questions count, {sum(every[id]['spark'] for id in counted)} with a PySpark or pandas name,"
          f" {len(extra)} more are extra")
    print("steps and kinds:", json.dumps({area: sum(every[id]["area"] == area for id in counted)
                                           for area in dict.fromkeys(every[id]["area"] for id in counted)}))

    def names(language, id):
        message = said(wrong[language][id])
        return any(name.lower() in message.lower() for name in every[id]["names"])

    def fixes_it(language, id, meaning=True):
        if id not in fixes or isinstance(fixes[id][language], str):
            return False
        result = fixed[language].get(id)
        return result is not None and accepted(result) and not (meaning and language in fixes[id]["other"])

    def at_line(language, id):
        result, where = wrong[language][id], manifest[language][id]
        line = result.get("line") if result.get("file") in ("questions.py", "questions.mjs") else result.get("my_line")
        return refused(result) and line in where["marked"]

    def in_program(language, id):
        result, where = wrong[language][id], manifest[language][id]
        line = result.get("line") if result.get("file") in ("questions.py", "questions.mjs") else result.get("my_line")
        return refused(result) and line is not None and where["first"] <= line <= where["last"]

    print("\n(1) refused without a request other than files.describe")
    counts("(1)", counted, lambda language, id: refused(wrong[language][id]))
    print("\n(2) names the column or step (of the refused and not)")
    counts("(2a)", counted, lambda language, id: refused(wrong[language][id]) and names(language, id))
    print("(2) the printed correction gives a right question that means the same")
    counts("(2b)", counted, lambda language, id: refused(wrong[language][id]) and fixes_it(language, id))
    counts("(2b, only accepted, whatever it means)", counted,
           lambda language, id: refused(wrong[language][id]) and fixes_it(language, id, meaning=False))
    counts("(2a and 2b)", counted,
           lambda language, id: refused(wrong[language][id]) and names(language, id) and fixes_it(language, id))

    print("\n(3) same message apart from spelling")
    same = [id for id in counted if wrong["python"][id]["error"] and wrong["typescript"][id]["error"]
            and (id in SPELLING or spelled(said(wrong["python"][id])) == spelled(said(wrong["typescript"][id])))]
    print(f"(3) {len(same)}/{len(counted)}  differ: {' '.join(id for id in counted if id not in same)}")

    print("\n(4) the error points at my program")
    counts("(4, the line with the mistake)", counted, at_line)
    counts("(4, some line of the question)", counted, in_program)
    for language in LANGUAGES:
        kinds = {}
        for id in counted:
            result = wrong[language][id]
            if result["error"]:
                kinds[result["error"]] = kinds.get(result["error"], 0) + 1
        print(f"    errors raised, {language}: {kinds}")

    print("\n(5) right questions")
    right_manifest, right = load("right")
    ids = list(right_manifest["questions"])
    counts("(5)", ids, lambda language, id: right[language][id]["error"] is None
           and any(str(r["operation"]).startswith(("query.", "table.load")) for r in right[language][id]["requests"]))

    print("\nRight questions whose plans differ between the languages")

    def plan(language, id):
        sent = [r for r in right[language][id]["requests"] if str(r["operation"]).startswith(("query.", "table.load"))]
        text = json.dumps([(r["operation"], r["payload"]) for r in sent], sort_keys=True)
        return re.sub(r"[0-9a-f]{8}-[0-9a-f-]{27}", "ID", text)

    print("   ", " ".join(id for id in ids if plan("python", id) != plan("typescript", id)) or "none")

    print("\nExtra questions")
    counts("(1)", extra, lambda language, id: refused(wrong[language][id]))

    print("\nWords of a fix that the message didn't print and the question didn't have")
    for id, made in fixes.items():
        for language in LANGUAGES:
            if isinstance(made[language], str) or not wrong[language][id]["error"]:
                continue
            for old, new in made[language]:
                added = words(new) - words(old) - words(said(wrong[language][id]))
                if added:
                    print(f"    {id} {language}: {' '.join(sorted(added))}")

    with open(ROOT / "messages.tsv", "w") as out:
        out.write("id\tlanguage\tcounted\terror\tline\trequests\tfix accepted\tsame meaning\tmessage\n")
        for id in every:
            for language in LANGUAGES:
                result = wrong[language][id]
                out.write("\t".join(map(str, (
                    id, language, "yes" if every[id]["counted"] else "no", result["error"] or "none",
                    "ok" if at_line(language, id) else "no", ",".join(forbidden(result)) or "-",
                    "yes" if fixes_it(language, id, False) else "no" if id in fixes else "-",
                    "yes" if fixes_it(language, id) else "no" if id in fixes else "-",
                    said(result)))) + "\n")


main()
