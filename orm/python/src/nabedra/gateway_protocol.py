"""Bounded wire validation, without ORM reconstruction."""
from __future__ import annotations
import json
import math
import re
import uuid
from types import MappingProxyType

MAX_BODY = 8 * 1024 * 1024
MUTATIONS = frozenset({'table.create', 'table.drop', 'table.add_column', 'table.drop_column', 'table.insert',
                       'table.insert_many', 'table.update', 'table.upsert', 'table.delete', 'table.load', 'query.save'})
FIELDS = {
    'table.create': {'name', 'columns', 'key', 'format'}, 'table.describe': {'name'},
    'table.describe_id': {'table_id'}, 'table.list': set(), 'table.drop': {'table_id'},
    'table.add_column': {'table_id', 'column'}, 'table.drop_column': {'table_id', 'column'},
    'table.insert': {'table_id', 'row'}, 'table.insert_many': {'table_id', 'columns', 'values'},
    'table.get': {'table_id', 'key'}, 'table.update': {'table_id', 'key', 'values'},
    'table.upsert': {'table_id', 'row'}, 'table.delete': {'table_id', 'key'},
    'table.load': {'table_id', 'files', 'format', 'bad_rows'}, 'files.describe': {'files', 'format'},
    'table.export': {'table_id', 'path'},
    'query.collect': {'plan'}, 'query.count': {'plan'}, 'query.explain': {'plan'},
    'query.save': {'plan', 'name', 'mode', 'job'},
}
STEPS = {
    'where': {'all'}, 'select': {'columns'}, 'join': {'with', 'on', 'how'}, 'sort': {'by'}, 'limit': {'rows', 'skip', 'per'},
    'distinct': set(), 'union': {'with'}, 'explode': {'column'},
}

def require(ok):
    if not ok:
        raise ValueError('Invalid Nabedra Database protocol')

def identity(value):
    require(type(value) is str and str(uuid.UUID(value)) == value)
    return value

def identifier(value):
    require(type(value) is str and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,63}', value))

def fields(value, expected):
    require(type(value) is dict and set(value) == expected)

def scalar(value):
    require(type(value) in (str, int, float, bool))
    if type(value) is int:
        require(-(2**63) <= value < 2**63)
    if type(value) is float:
        require(math.isfinite(value))

def text(value):
    require(type(value) is str and 0 < len(value) <= 65536)

def cell(value):
    """A value of a table. Lists and records hold others, and loads() has limited how deep."""
    if type(value) is list:
        for item in value:
            cell(item)
    elif type(value) is dict:
        row(value)
    elif value is not None:
        scalar(value)

def row(value):
    require(type(value) is dict and len(value) <= 128)
    for key, item in value.items():
        identifier(key)
        cell(item)

def names(value):
    require(type(value) is list and 0 < len(value) <= 128)
    for name in value:
        identifier(name)
    require(len(set(value)) == len(value))

def typed(value):
    require(type(value) is list and len(value) == 2)
    identifier(value[0])
    text(value[1])

def files(value, bad_rows):
    text(value['files'])
    require(value['format'] in ('parquet', 'csv', 'json') and value.get('bad_rows', 'stop') in bad_rows)

def source(value):
    """Where a plan reads and its steps. The server checks the expressions."""
    require(type(value) is dict and value.keys() >= {'from', 'steps'})
    start = value['from']
    require(type(start) is dict)
    if 'table' in start:
        fields(start, {'table', 'columns'})
        identity(start['table'])
        names(start['columns'])
    else:
        fields(start, {'files', 'format', 'columns', 'bad_rows'})
        files(start, ('stop', 'skip', 'keep'))
        require(type(start['columns']) is dict)
    require(type(value['steps']) is list and len(value['steps']) <= 1024)
    for step in value['steps']:
        require(type(step) is dict and type(step.get('do')) is str and step['do'] in STEPS)
        require(step.keys() - {'do'} <= STEPS[step['do']])
        if step['do'] in ('join', 'union'):
            require('with' in step)
            fields(step['with'], {'from', 'steps'})
            source(step['with'])

def payload(name, p):
    if name == 'table.list_page':
        require(type(p) is dict and p.keys() <= {'limit', 'cursor'})
        limit, cursor = p.get('limit'), p.get('cursor')
        require(limit is None or type(limit) is int and 1 <= limit <= 1000)
        if cursor is not None:
            identity(cursor)
        return
    require(type(name) is str and name in FIELDS)
    if name == 'query.collect' and type(p) is dict:
        if 'next' in p:
            fields(p, {'next'})
            text(p['next'])
            return
        require(p.get('format', 'arrow') == 'arrow')
        p = {key: each for key, each in p.items() if key != 'format'}
    fields(p, FIELDS[name])
    if 'table_id' in p:
        identity(p['table_id'])
    if 'name' in p:
        identifier(p['name'])
    if 'plan' in p:
        fields(p['plan'], {'version', 'from', 'steps'})
        require(type(p['plan']['version']) is int and p['plan']['version'] == 2)
        source(p['plan'])
    if name == 'table.create':
        require(type(p['columns']) is list and 0 < len(p['columns']) <= 128)
        for column in p['columns']:
            typed(column)
        names([column[0] for column in p['columns']])
        require(p['key'] in [column[0] for column in p['columns']] and p['format'] == 'parquet')
    elif name == 'table.insert_many':
        names(p['columns'])
        values = p['values']
        require(type(values) is list and len(values) == len(p['columns']) and all(type(each) is list for each in values))
        require(0 < len(values[0]) <= 10000 and all(len(each) == len(values[0]) for each in values))
        for each in values:
            for item in each:
                cell(item)
    elif name == 'table.add_column':
        typed(p['column'])
    elif name == 'table.drop_column':
        identifier(p['column'])
    elif name == 'query.save':
        require(p['mode'] in ('create', 'append', 'replace', 'merge'))
        if p['job'] is not None:
            text(p['job'])
    elif 'files' in p:
        files(p, ('stop', 'skip'))
    elif 'path' in p:
        text(p['path'])
    elif 'key' in p:
        require(type(p['key']) in (str, int))
        scalar(p['key'])
        if 'values' in p:
            row(p['values'])
    if 'row' in p:
        row(p['row'])

def loads(raw):
    require(type(raw) is bytes and len(raw) <= MAX_BODY)
    # Check structural depth before the JSON decoder allocates nested containers.
    depth = 0
    quoted = escaped = False
    for ch in raw:
        if quoted:
            if escaped:
                escaped = False
            elif ch == 92:
                escaped = True
            elif ch == 34:
                quoted = False
        elif ch == 34:
            quoted = True
        elif ch in (91, 123):
            depth += 1
            require(depth <= 96)
        elif ch in (93, 125):
            depth -= 1
    def unique(pairs):
        out = {}
        for k, v in pairs:
            require(k not in out)
            out[k] = v
        return out
    def finite(s):
        v = float(s)
        require(math.isfinite(v))
        return v
    def invalid(s):
        raise ValueError('Invalid number')
    value = json.loads(raw.decode('utf-8'), object_pairs_hook=unique,
                       parse_float=finite, parse_constant=invalid)
    # Reject lone surrogates, including those introduced by JSON escapes.
    def strings(v):
        if isinstance(v, str):
            v.encode('utf-8')
        elif isinstance(v, dict):
            for k, item in v.items():
                strings(k)
                strings(item)
        elif isinstance(v, list):
            for item in v:
                strings(item)
    strings(value)
    return value

def freeze(value):
    if isinstance(value, dict):
        return MappingProxyType({k: freeze(v) for k, v in value.items()})
    if isinstance(value, list):
        return tuple(freeze(v) for v in value)
    return value
