"""Ask every question of the generated questions.py and write down what happened.

    CHECK_URL=... python run_python.py DIR
"""
import json
import os
import sys
import traceback
from urllib.request import Request, urlopen

import nabedra

DIR = os.path.abspath(sys.argv[1])
URL = os.environ["CHECK_URL"]


def server(path, method="GET"):
    with urlopen(Request(URL + path, method=method, data=b"" if method == "POST" else None)) as response:
        return json.load(response)


def main():
    with open(f"{DIR}/manifest.json") as handle:
        manifest = json.load(handle)
    sys.path.insert(0, DIR)
    import questions

    questions.create()
    library = os.path.dirname(nabedra.__file__)
    mine = f"{DIR}/questions.py"
    found = {}
    for id, where in manifest["python"].items():
        server("/reset", "POST")
        result = {"error": None}
        try:
            getattr(questions, id)()
        except Exception as error:
            frames = traceback.extract_tb(error.__traceback__)
            own = [frame.lineno for frame in frames if frame.filename == mine]
            result = {
                "error": type(error).__name__,
                "message": str(error),
                "notes": list(getattr(error, "__notes__", [])),
                "file": os.path.basename(getattr(error, "filename", None) or "") or None,
                "line": getattr(error, "lineno", None),
                # What a reader of the traceback sees: the deepest line of my program, and whose frame is last.
                "my_line": own[-1] if own else None,
                "last_frame": "mine" if frames[-1].filename == mine else
                              "the ORM" if frames[-1].filename.startswith(library) else frames[-1].filename,
                "printed": "".join(traceback.format_exception(error)),
            }
        result["requests"] = [{"operation": entry.get("operation"), "payload": entry.get("payload")}
                              for entry in server("/log")]
        found[id] = result
    with open(f"{DIR}/python.json", "w") as handle:
        json.dump({"library": library, "results": found}, handle, indent=1, ensure_ascii=False)


main()
