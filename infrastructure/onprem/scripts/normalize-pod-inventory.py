#!/usr/bin/env python3
"""Seal a retained project Pod inventory with exact duplicate identities collapsed."""
import argparse
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import re


def normalize(raw):
    if len(raw)>8*1024*1024:
        raise ValueError('Retained Pod inventory exceeds 8 MiB')
    def unique_keys(pairs):
        result={}
        for key,value in pairs:
            if key in result:raise ValueError('Duplicate JSON key in retained Pod inventory')
            result[key]=value
        return result
    data=json.loads(raw,object_pairs_hook=unique_keys)
    if (not isinstance(data,dict) or data.get('kind')!='List'
            or not isinstance(data.get('items'),list) or len(data['items'])>10000):
        raise ValueError('Expected retained project Pod List, maximum 10000 rows')
    pins={};items=[];duplicates=0
    for pod in data['items']:
        if not isinstance(pod,dict) or not isinstance(pod.get('metadata'),dict):
            raise ValueError('Retained Pod metadata missing')
        meta=pod['metadata'];uid=meta.get('uid');name=meta.get('name');namespace=meta.get('namespace')
        if (namespace not in {'free5gc-onprem','cityverse-device-canary'}
                or not isinstance(uid,str) or not re.fullmatch(r'[a-f0-9-]{36}',uid)
                or not isinstance(name,str) or not 1<=len(name)<=253
                or not re.fullmatch(r'[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?',name)):
            raise ValueError('Foreign or invalid retained Pod identity')
        identity=(namespace,name,uid)
        # Require the complete retained row to agree as well: never discard
        # distinct metadata while collapsing repeated CRI sandbox attempts.
        encoded=json.dumps(pod,sort_keys=True,separators=(',',':'),allow_nan=False)
        if uid in pins:
            if pins[uid]!=(identity,encoded):
                raise ValueError('Conflicting retained Pod UID identity or metadata')
            duplicates+=1
            continue
        pins[uid]=(identity,encoded);items.append(deepcopy(pod))
    if len(items)>1000:
        raise ValueError('Strict cleanup supports maximum 1000 unique Pod identities')
    result=deepcopy(data);result['items']=items
    output=(json.dumps(result,sort_keys=True,indent=2,allow_nan=False)+'\n').encode()
    report={'schemaVersion':'cityverse.pod-inventory-normalization/v1',
            'originalSha256':hashlib.sha256(raw).hexdigest(),
            'normalizedSha256':hashlib.sha256(output).hexdigest(),
            'originalRows':len(data['items']),'uniquePodIdentities':len(items),
            'exactDuplicateRows':duplicates,'uniqueUidSetPreserved':True}
    return output,report


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input',required=True,type=Path)
    parser.add_argument('--output',required=True,type=Path)
    parser.add_argument('--provenance',required=True,type=Path)
    args=parser.parse_args()
    if len({p.resolve() for p in (args.input,args.output,args.provenance)})!=3:
        parser.error('Input, output and provenance must be distinct files')
    raw=args.input.read_bytes();output,report=normalize(raw)
    report.update(originalPath=str(args.input.resolve()),normalizedPath=str(args.output.resolve()))
    # Never overwrite the original capture or an earlier cleanup receipt.
    for path in (args.output,args.provenance):
        if path.exists() or path.is_symlink():parser.error('New output and provenance paths required')
    for path,value in ((args.output,output),(args.provenance,(json.dumps(report,indent=2)+'\n').encode())):
        with os.fdopen(os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),'wb') as stream:
            stream.write(value)
    print(json.dumps(report,sort_keys=True))


if __name__=='__main__':main()
