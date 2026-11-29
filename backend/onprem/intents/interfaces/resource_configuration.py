"""resource configuration responsibilities."""
import hashlib, json
from pathlib import Path
import argparse
import os
from backend.onprem.domain.capacity.configuration import _require
from backend.onprem.intents.application.calibration import bind_calibration
from backend.onprem.domain.capacity.configuration import compile_resource_configuration

def nf_source_main(argv=None):
    import argparse, os
    parser=argparse.ArgumentParser(description=__doc__)
    for key in ('manifest','inventory','receipt','output'):parser.add_argument('--'+key,type=Path,required=True)
    parser.add_argument('--receipt-sha256', required=True)
    parser.add_argument('--target',action='append',required=True)
    args=parser.parse_args(argv)
    result=bind_calibration(_read_configuration(args.manifest),
        _read_configuration(args.inventory),args.receipt,args.receipt_sha256,targets=args.target)
    if not args.output.is_absolute() or args.output.is_symlink():parser.error('Exclusive absolute output required')
    raw=json.dumps(result,sort_keys=True,allow_nan=False).encode()
    with os.fdopen(os.open(args.output,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),'wb') as handle:handle.write(raw)
    print(json.dumps({'manifest_sha256':hashlib.sha256(raw).hexdigest(),'targets_bound':len(args.target),'native_execution_verified':False}))


def _read_configuration(path):
    source = Path(path)
    _require(source.is_absolute() and not source.is_symlink(), 'configuration_requires_absolute_regular_path')
    raw = source.read_bytes()
    _require(len(raw) <= 1_048_576, 'configuration_size_exceeded')
    return json.loads(raw)


def resource_configuration_main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('base', 'manifest', 'inventory', 'fragment'):
        parser.add_argument('--' + name, required=name != 'fragment')
    parser.add_argument('--output', required=True)
    args = parser.parse_args(argv)
    values = {name: _read_configuration(getattr(args, name))
              for name in ('base', 'manifest', 'inventory')}
    fragment = _read_configuration(args.fragment) if args.fragment else None
    config, report = compile_resource_configuration(**values, fragment=fragment)
    destination = Path(args.output)
    _require(destination.is_absolute() and not destination.is_symlink(), 'output_requires_absolute_private_path')
    raw = (json.dumps(config, sort_keys=True, separators=(',', ':')) + '\n').encode()
    # Exclusive create prevents overwriting a running deployment's pinned config.
    fd = os.open(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'wb') as stream:
        stream.write(raw)
    print(json.dumps({'configuration_sha256': hashlib.sha256(raw).hexdigest(), 'report': report}, sort_keys=True))
