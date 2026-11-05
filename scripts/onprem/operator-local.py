#!/usr/bin/env python3
"""Submit one pre-written private approval to the live root-only Unix port."""
import argparse
import json
import os
from pathlib import Path
import socket
import stat


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--socket',required=True,type=Path)
    parser.add_argument('--approval-file',required=True)
    parser.add_argument('--output',required=True,type=Path)
    args=parser.parse_args()
    if os.geteuid()!=0:
        parser.error('Run as the explicitly authorized local root operator')
    info=args.socket.lstat()
    if (not args.socket.is_absolute() or args.socket.is_symlink() or args.socket.resolve()!=args.socket
            or not stat.S_ISSOCK(info.st_mode) or info.st_uid!=0 or info.st_mode&0o077):
        parser.error('An exact root-owned private Unix socket is required')
    with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as client:
        client.settimeout(130)
        client.connect(str(args.socket))
        client.sendall(json.dumps({'approval_file':args.approval_file}).encode()+b'\n')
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
