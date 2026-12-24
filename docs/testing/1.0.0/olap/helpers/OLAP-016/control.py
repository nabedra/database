"""Makes the negative control in a temporary copy of the server: a save() that writes before it finishes the
checks. A row that fails a check ends the rows of the result, and the ones before it are committed; the client
is told of the failure only afterwards. It covers results that go to files as they come (create, replace and
append to a table without a key), which is where the check uses it.

    control.py <server folder of the copy>
"""
import pathlib
import sys

server = pathlib.Path(sys.argv[1])


def replace(name, old, new):
    path = server / name
    text = path.read_text()
    assert text.count(old) == 1, (name, old, text.count(old))
    path.write_text(text.replace(old, new))


replace('src/engine/plan/save.rs', '''            for batch in checked_rows(&mut running, &fit) {
                let batch = batch?;
''', '''            for batch in checked_rows(&mut running, &fit) {
                let batch = match batch {
                    Ok(batch) => batch,
                    Err(error) => {
                        *EARLY.lock().unwrap() = Some(error);
                        break;
                    }
                };
''')
replace('src/engine/plan/save.rs', '''/// The files of a result, or its rows until the files of the table are known.
''', '''/// The check that failed after rows had already been written.
pub(crate) static EARLY: std::sync::Mutex<Option<ProtocolError>> = std::sync::Mutex::new(None);

/// The files of a result, or its rows until the files of the table are known.
''')
replace('src/engine/plan/mod.rs', 'pub(crate) use save::{Change, Fit, Made, To, put_file};',
        'pub(crate) use save::{Change, EARLY, Fit, Made, To, put_file};')
replace('src/engine/save.rs', '''            if let Some(answer) = self.publish(request, body, binding, base, next).await? {
''', '''            if let Some(answer) = self.publish(request, body, binding, base, next).await? {
                if let Some(error) = super::plan::EARLY.lock().unwrap().take() {
                    return Err(error);
                }
''')
