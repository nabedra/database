"""Makes the negative control of OLAP-006 in a copy of the server: a file is skipped by a wrong minimum.

`skip.rs` keeps a file for `column <= value` when the smallest value of the column is at most the value.
The copy takes the largest value for the smallest, so a file whose range holds the value is skipped.
"""
import pathlib
import sys

path = pathlib.Path(sys.argv[1]) / 'src/engine/plan/skip.rs'
text = path.read_text()
old = 'unknown(false, compare(function, bound(false), most))'
assert text.count(old) == 1, text.count(old)
path.write_text(text.replace(old, 'unknown(false, compare(function, bound(true), most))'))
print('negative control: the smallest value of a file is read as its largest one')
