"""Check the on-prem package layout, protected dependencies and layer ratchet."""
from __future__ import annotations

import ast
import json
from importlib.util import resolve_name
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / 'backend' / 'onprem'
BASELINE = Path(__file__).with_name('dependency_baseline.json')
PREFIX = 'backend.onprem.'
LAYER = {
    'core': 0, 'domain': 1, 'storage': 2, 'runtime': 2, 'intents': 3,
    'agents': 3, 'orchestration': 4, 'api': 5, 'operations': 6,
}
BUILD_DIRS = {'images', 'traffic_manager'}


def _inside(name, area):
    return name == area or name.startswith(area + '.')


def layout_errors(package):
    errors = []
    expected = LAYER.keys() | BUILD_DIRS
    for entry in sorted(package.iterdir()):
        if entry.is_dir() and entry.name in expected:
            continue
        if entry.is_file() and entry.name == 'README.md':
            continue
        errors.append(f'Unexpected package root entry {entry.name}')
    for directory in sorted(expected):
        if not (package / directory).is_dir():
            errors.append(f'Missing package directory {directory}')
    if not (package / 'README.md').is_file():
        errors.append('Missing package README.md')
    for file in sorted(package.rglob('*.py')):
        rel = file.relative_to(package)
        if file.name in {'__init__.py', 'conftest.py'} or file.name.startswith('test_'):
            errors.append(f'Forbidden filename {rel.as_posix()}')
        if rel.parts[0] in BUILD_DIRS:
            continue
        if len(rel.parts) > 3 or rel.parts[0] == 'core' and len(rel.parts) != 2:
            errors.append(f'Invalid package depth {rel.as_posix()}')
    return errors


def _imports(tree, package_name, modules):
    """Yield resolved import targets, including literal calls inside functions."""
    importlibs, dynamic = {'importlib'}, {'__import__'}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == 'importlib':
                    importlibs.add(alias.asname or alias.name)
                yield node.lineno, alias.name
        elif isinstance(node, ast.ImportFrom):
            target = node.module or ''
            if node.level:
                target = resolve_name('.' * node.level + target, package_name)
            if target == 'importlib':
                dynamic.update(a.asname or a.name for a in node.names if a.name == 'import_module')
            for alias in node.names:
                child = target + '.' + alias.name
                yield node.lineno, child if child in modules else target
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not node.args:
            continue
        fn = node.func
        if not (isinstance(fn, ast.Name) and fn.id in dynamic or
                isinstance(fn, ast.Attribute) and fn.attr == 'import_module' and
                isinstance(fn.value, ast.Name) and fn.value.id in importlibs):
            continue
        arg = node.args[0]
        if not isinstance(arg, ast.Constant) or not isinstance(arg.value, str):
            continue
        name = arg.value
        if name.startswith('.'):
            context = node.args[1] if len(node.args) > 1 else next(
                (k.value for k in node.keywords if k.arg == 'package'), None)
            name = resolve_name(name, context.value if isinstance(context, ast.Constant) else package_name)
        yield node.lineno, name


def protected_error(source, name):
    if _inside(name, 'sqlite3'):
        if not (_inside(source, 'storage.core') or source == 'storage.journals.callbacks'):
            return 'SQLite outside storage/core or the standalone callback journal'
    if not name.startswith(PREFIX):
        return
    target = name.removeprefix(PREFIX)
    if _inside(source, 'storage.core') and not any(_inside(target, p) for p in (
            'storage.core', 'core.json_codec', 'core.errors', 'core.journal_sources')):
        return 'storage/core dependency outside its allowlist'
    projection = _inside(source, 'api.projections') or source == 'api.network.daily_observation_projection'
    if projection and any(_inside(target, p) for p in (
            'runtime', 'orchestration', 'storage', 'agents', 'operations',
            'intents.application', 'intents.interfaces')):
        return 'Public projection depends on a provider or application service'
    if _inside(source, 'agents') and _inside(target, 'storage.core.sql'):
        return 'Agent imports storage SQL'
    if _inside(source, 'intents.interfaces.configuration') and any(
            _inside(target, p) for p in ('api', 'orchestration', 'agents', 'runtime', 'storage', 'integrations')):
        return 'Configuration reader depends on a service'
    if any(_inside(target, p) for p in forbidden_dependencies(source, target)):
        return 'Protected dependency direction'


def forbidden_dependencies(source, target):
    """Keep the protected application, persistence and pure-domain boundaries.

    Some domains now share runtime/ with drivers. Pure traffic contracts and
    policy types in those features are independently checked by the layer ratchet.
    """
    outer = ('api', 'orchestration', 'agents', 'operations', 'validation', 'integrations')
    drivers = ('runtime.clients', 'runtime.resources', 'runtime.scenarios', 'runtime.teardown',
               'runtime.ue', 'runtime.scenarios.native_round_resources')
    if any(_inside(source, p) for p in (
            'domain.scenarios', 'domain.evidence', 'domain.city.population', 'domain.intents')):
        return (*outer, *drivers, 'storage', 'runtime.sources', 'intents.application',
                'intents.interfaces', 'intents.planning')
    if _inside(source, 'storage'):
        return (*outer, *drivers, 'intents.application', 'intents.interfaces')
    if source in {'core.errors', 'core.contracts', 'core.json_codec', 'core.time_codec'}:
        return (*outer, *drivers, 'storage', 'intents.application', 'intents.interfaces', 'runtime.sources')
    if _inside(source, 'agents'):
        return ('api', 'orchestration')
    driver_source = source.startswith(('runtime.clients.', 'runtime.resources.', 'runtime.scenarios.',
                                       'runtime.teardown.', 'runtime.ue.')) or source in {
        'runtime.sources.capture_timing', 'runtime.sources.dispatch_observation',
        'runtime.sources.observation_scope', 'runtime.scenarios.native_round_resources'}
    if driver_source or _inside(source, 'intents.application'):
        # The scenario resource adapter and model client retained their previous
        # callers when moved. Their new cross-layer edges still use the ratchet.
        if target in {'runtime.scenarios.native_round_resources', 'agents.model.model_client'}:
            return ()
        return ('api', 'orchestration', 'agents', 'validation', 'operations')
    return ()


def dependency_errors(package):
    sources = sorted(package.rglob('*.py'))
    modules = {'backend.onprem'}
    for path in sources:
        rel = path.relative_to(package).with_suffix('')
        for i in range(1, len(rel.parts) + 1):
            modules.add(PREFIX + '.'.join(rel.parts[:i]))
    hard, edges = set(), set()
    for path in sources:
        rel = path.relative_to(package)
        area = rel.parts[0]
        source = '.'.join(rel.with_suffix('').parts)
        tree = ast.parse(path.read_text(encoding='utf-8-sig'), filename=str(path))
        context = '.'.join(('backend', 'onprem', *rel.parent.parts))
        for line, name in _imports(tree, context, modules):
            reason = protected_error(source, name)
            if reason:
                hard.add(f'{rel.as_posix()}:{line} imports {name} ({reason})')
            if not name.startswith(PREFIX):
                continue
            inner = name.removeprefix(PREFIX)
            target = inner.split('.')[0]
            if area not in LAYER or target not in LAYER or area == target:
                continue
            if LAYER[target] < LAYER[area] or (area, target) == ('runtime', 'storage'):
                continue
            edges.add((rel.as_posix(), inner))
    return sorted(hard), edges


def main():
    errors = layout_errors(PACKAGE)
    hard, edges = dependency_errors(PACKAGE)
    errors.extend(hard)
    baseline = {(row['source'], row['target']) for row in json.loads(BASELINE.read_text(encoding='utf-8'))}
    for source, target in sorted(edges & baseline):
        print(f'WARNING baseline: {source} -> {target}')
    for source, target in sorted(baseline - edges):
        print(f'REMOVE stale baseline: {source} -> {target}')
    for source, target in sorted(edges - baseline):
        errors.append(f'New layer violation: {source} -> {target}')
    for error in errors:
        print(f'ERROR {error}')
    print(f'baseline={len(edges & baseline)} new={len(edges - baseline)} '
          f'stale={len(baseline - edges)} errors={len(errors)}')
    print('failed' if errors else 'passed')
    return bool(errors)


if __name__ == '__main__':
    raise SystemExit(main())
