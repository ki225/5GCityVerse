#!/usr/bin/env python3
"""Submit one bounded JSON operational command over the local Unix socket."""
import argparse
import json
import os
from pathlib import Path
import socket
import stat


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--socket',required=True,type=Path)
    parser.add_argument('--command', required=True, help='JSON command envelope')
    parser.add_argument('--output',required=True,type=Path)
    args=parser.parse_args()
    info=args.socket.lstat()
    if (not args.socket.is_absolute() or args.socket.is_symlink() or args.socket.resolve()!=args.socket
            or not stat.S_ISSOCK(info.st_mode)):
        parser.error('An exact local Unix socket is required')
    command = json.loads(args.command)
    encoded = json.dumps(command, allow_nan=False).encode() + b'\n'
    if len(encoded) > 4096:
        parser.error('Command exceeds 4096-byte socket limit')
    with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as client:
        client.settimeout(130)
        client.connect(str(args.socket))
        client.sendall(encoded)
        raw=b''
        while not raw.endswith(b'\n'):
            chunk=client.recv(4096)
            if not chunk or len(raw)+len(chunk)>65536:
                raise ValueError('Local operator response unavailable or oversized')
            raw+=chunk
    result=json.loads(raw)
    # Exclusive output: no replacement of original commissioning evidence.
    with os.fdopen(os.open(args.output,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600),'w') as stream:
        json.dump(result,stream,sort_keys=True,allow_nan=False)
        stream.write('\n')
    print(json.dumps({'ok':result.get('ok') is True,'private_receipt_written':True}))
    return 0 if result.get('ok') is True else 1


if __name__=='__main__':
    raise SystemExit(main())
