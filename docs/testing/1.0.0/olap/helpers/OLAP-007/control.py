"""The negative control of OLAP-007: makes a server add the partial sums of floats in the order they arrive.

    python3 control.py COPY_OF_THE_SERVER_DIRECTORY

Two changes, each of which must find its text once:
- what other workers sent is added after this worker's own parts, in the order it came, and not in the order
  of the files;
- two partial sums of floats are added as floats, so the result is rounded after each one.
"""
import pathlib
import sys

server = pathlib.Path(sys.argv[1])


def replace(name, old, new):
    path = server / name
    text = path.read_text()
    assert text.count(old) == 1, (name, old, text.count(old))
    path.write_text(text.replace(old, new))


replace('src/engine/plan/run.rs',
        '''            let given = self.given.take(at, &states);
            in_order(from.files.into_iter().zip(own(from.parts)), given).1
''',
        '''            let given = self.given.take(at, &states);
            own(from.parts).chain(given.into_iter().map(|one| one.1)).collect()
''')
replace('columnar/src/operators/measure.rs',
        '''        cell.count += from.long()?;
        Ok(cell.sum.merge(&from.exact()?))
''',
        '''        cell.count += from.long()?;
        let other: Exact<i128> = from.exact()?;
        if let (Some(a), Some(b)) = (cell.sum.divided(1), other.divided(1))
            && a.is_finite()
            && b.is_finite()
            && (a + b).is_finite()
        {
            let (whole, exponent) = decode(a + b);
            cell.sum = Exact::default();
            return Ok(cell.sum.add(whole, exponent));
        }
        Ok(cell.sum.merge(&other))
''')
