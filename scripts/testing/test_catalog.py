#!/usr/bin/env python3
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import catalog  # noqa: E402
from test_matrix import commit, git  # noqa: E402

RUST = r'''
fn helper() { let s = "}"; let c = '{'; }

#[test]
fn plain() {
    let v = vec![1, 2];
    assert_eq!(v.len(), 2); // a } in a comment
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs [ci g7] on Linux"]
async fn tokio_ignored() {
    if true { assert!(true); }
}

mod inner {
    #[test]
    pub(crate) fn plain() { assert!(true); }
}

#[cfg(test)]
fn not_a_test() {}
'''

PY = '''
import unittest

def test_module_level():
    assert True

class ATests(unittest.TestCase):
    def setUp(self):
        pass

    def test_one(self):
        self.assertTrue(True)

    async def test_two(self):
        pass
'''

NODE = '''
import test from "node:test";
test("adds numbers", () => { assert.equal(1 + 1, 2); });
test('quotes "inside"', async () => {});
it(`template name`, () => {});
describe("group", () => { it("nested", () => {}); });
'''


class ScanTests(unittest.TestCase):
    def test_repository_catalog_builds(self):
        built = catalog.dumps(catalog.build())
        # The orchestrator regenerates the committed file after merges, so only its shape is checked.
        self.assertGreater(json.loads(built)["count"], 1000)
        committed = json.loads(catalog.DEFAULT_OUT.read_text(encoding="utf-8"))
        self.assertEqual(committed["schema"], "nabedra.catalog/1")
        self.assertEqual(committed["count"], len(committed["tests"]))


class NewTests(unittest.TestCase):
    def test_new_and_changed(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            git(repo, "init", "-q", "-b", "main")
            base = commit(repo, {"server/src/x.rs": RUST, "orm/python/tests/test_a.py": PY}, "base")
            head = commit(repo, {
                "server/src/x.rs": RUST.replace("assert_eq!(v.len(), 2)", "assert_eq!(v.len(), 2 + 0)")
                + "\n#[test]\nfn added() {}\n",
                "orm/python/tests/test_a.py": PY,
                "orm/typescript/tests/b.test.mjs": NODE,
            }, "head")
            found = {t["id"]: t["status"] for t in catalog.new_tests(base, head, repo)}
            self.assertEqual(found["server/src/x.rs::plain"], "changed")
            self.assertEqual(found["server/src/x.rs::added"], "new")
            self.assertEqual(found["orm/typescript/tests/b.test.mjs::adds numbers"], "new")
            self.assertNotIn("server/src/x.rs::tokio_ignored", found)
            self.assertFalse(any(k.startswith("orm/python") for k in found))


if __name__ == "__main__":
    unittest.main()
