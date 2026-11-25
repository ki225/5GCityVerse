"""Reject reverse imports in on-prem domain, persistence and execution layers.

Checks normal, relative, nested and literal dynamic imports. This is a static
dependency guard, not proof that arbitrary injected callables perform no I/O.
"""
from __future__ import annotations

import ast
import json
from importlib.util import resolve_name
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / 'backend' / 'onprem'


def _inside(name, area):
    return name == area or name.startswith(area + '.')


def _forbidden(relative):
    area = relative.with_suffix('').as_posix().replace('/', '.')
    if area.endswith('.__init__'):
        area = area.removesuffix('.__init__')
    upper = ('api', 'orchestration', 'runtime', 'agents', 'operations', 'validation', 'integrations')
    pure = ('intents.domain', 'population', 'scenarios')
    if any(_inside(area, prefix) for prefix in pure) or (
            _inside(area, 'evidence') and not _inside(area, 'evidence.sources')):
        return (*upper, 'storage', 'intents.application', 'intents.interfaces',
                'intents.planning', 'evidence.sources', 'model_client', 'native_http')
    if _inside(area, 'storage'):
        return (*upper, 'intents.application', 'intents.interfaces')
    if _inside(area, 'api.projections'):
        return ('runtime', 'orchestration', 'storage', 'agents', 'operations',
                'intents.application', 'intents.interfaces', 'evidence.sources', 'model_client', 'native_http')
    if _inside(area, 'intents.application') or _inside(area, 'runtime'):
        return ('api', 'orchestration', 'agents', 'validation', 'operations')
    if _inside(area, 'agents'):
        return ('api', 'orchestration', 'storage.core.sql')
    if area == 'intents.configuration':
        return ('api', 'orchestration', 'agents', 'runtime', 'storage', 'integrations')
    if area in ('contracts', 'errors', 'json_codec', 'time_codec'):
        return (*upper, 'storage', 'intents.application', 'intents.interfaces', 'evidence.sources')
    return ()


def _imports(tree, package_name):
    importlib_names, import_functions = {'importlib'}, {'__import__'}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == 'importlib':
                    importlib_names.add(alias.asname or alias.name)
                yield node.lineno, alias.name
        elif isinstance(node, ast.ImportFrom):
            target = resolve_name('.' * node.level + (node.module or ''), package_name) if node.level else (node.module or '')
            if target == 'importlib':
                import_functions.update(alias.asname or alias.name for alias in node.names if alias.name == 'import_module')
            yield node.lineno, target
            for alias in node.names:
                yield node.lineno, target + '.' + alias.name
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not node.args:
            continue
        function = node.func
        dynamic = (isinstance(function, ast.Name) and function.id in import_functions or
                   isinstance(function, ast.Attribute) and function.attr == 'import_module' and
                   isinstance(function.value, ast.Name) and function.value.id in importlib_names)
        if dynamic and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str):
            name = node.args[0].value
            if name.startswith('.'):
                # import_module resolves against its explicit package argument.
                argument = node.args[1] if len(node.args) > 1 else next(
                    (k.value for k in node.keywords if k.arg == 'package'), None)
                context = argument.value if isinstance(argument, ast.Constant) else package_name
                name = resolve_name(name, context)
            yield node.lineno, name


CORE = 'storage.core'
CORE_ALLOWED = ('json_codec', 'errors', 'journal_sources')
CORE_ANCESTORS = ('backend', 'backend.onprem', 'backend.onprem.storage')
# Only storage/core opens SQLite connections; callbacks.py is stdlib-only because
# it is copied into pods, and storage/tests exercise the raw sqlite3 contract.
SQLITE_EXEMPT = ('storage/core/', 'storage/journals/callbacks.py', 'storage/tests/')


def _core_import_error(name):
    """Return True when a storage.core module imports outside the core boundary."""
    if name in CORE_ANCESTORS:
        return False
    prefix = 'backend.onprem.'
    if not name.startswith(prefix):
        return False
    inner = name[len(prefix):]
    return not (_inside(inner, CORE) or any(_inside(inner, allowed) for allowed in CORE_ALLOWED))


def _sqlite_import(name):
    return name == 'sqlite3' or name.startswith('sqlite3.')


def violations(package=PACKAGE):
    result = []
    for file in sorted(package.rglob('*.py')):
        relative = file.relative_to(package)
        if '__pycache__' in relative.parts:
            continue
        forbidden = _forbidden(relative)
        in_core = _inside(relative.with_suffix('').as_posix().replace('/', '.'), CORE)
        sqlite_checked = not any(relative.as_posix().startswith(prefix) or relative.as_posix() == prefix
                                 for prefix in SQLITE_EXEMPT)
        if not (forbidden or in_core or sqlite_checked):
            continue
        # Both a module and its package __init__ resolve relative imports against
        # their parent directory; removing node.level from a module name is wrong
        # for __init__.py and silently misses package-level reverse dependencies.
        package_name = '.'.join(('backend', 'onprem', *relative.parent.parts))
        tree = ast.parse(file.read_text(encoding='utf-8-sig'))
        for line, name in _imports(tree, package_name):
            bad = (any(_inside(name, 'backend.onprem.' + area) for area in forbidden)
                   or (in_core and _core_import_error(name))
                   or (sqlite_checked and _sqlite_import(name)))
            if bad:
                error = {'file': relative.as_posix(), 'line': line, 'import': name}
                if error not in result:
                    result.append(error)
    return result


if __name__ == '__main__':
    errors = violations()
    print(json.dumps({'violations': errors, 'status': 'failed' if errors else 'passed'}, indent=2))
    raise SystemExit(bool(errors))
