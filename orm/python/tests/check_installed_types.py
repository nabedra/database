"""Run with the installed package and mypy; verify positive and negative journeys.

python -m pip install ./orm/python mypy
python orm/python/tests/check_installed_types.py
"""
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent / 'typing'
source = (ROOT / 'model_journey.py').read_text(encoding='utf-8-sig')
with tempfile.TemporaryDirectory(prefix='nabedra-installed-types-') as directory:
    work = Path(directory)
    config = work / 'mypy.ini'
    config.write_text('[mypy]\nplugins = nabedra.mypy\n')
    for negative in (False, True):
        fixture = work / 'journey.py'
        fixture.write_text(source if negative else '\n'.join(
            line for line in source.splitlines() if '# reject-' not in line))
        result = subprocess.run([sys.executable, '-m', 'mypy', '--no-incremental',
                                 '--config-file', str(config), str(fixture)],
                                cwd=work, text=True, capture_output=True)
        print(result.stdout, end='')
        print(result.stderr, end='', file=sys.stderr)
        if not negative:
            assert result.returncode == 0, 'valid installed-package journey failed'
        else:
            assert result.returncode == 1 and 'INTERNAL ERROR' not in result.stderr
            diagnostics = [line for line in result.stdout.splitlines() if ': error:' in line]
            expected = [i for i, line in enumerate(source.splitlines(), 1) if '# reject-' in line]
            assert diagnostics, 'invalid operations were accepted'
            assert all(any(f':{number}: error:' in line for number in expected)
                       for line in diagnostics), diagnostics
            for line_number in expected:
                assert any(f':{line_number}: error:' in line for line in diagnostics), line_number
print('Installed-package dataclass, row, column, comparison and aggregate checks passed')
