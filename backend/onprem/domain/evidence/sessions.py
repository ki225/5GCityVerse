"""Pure native session identities, vendor joins and complete cohort fences."""
from __future__ import annotations

import ipaddress


def sctp_associations(raw):
    """Linux /proc/net/sctp/assocs, not LISTEN endpoints; ST3=ESTABLISHED."""
    lines=raw.splitlines()
    if not lines or lines[0].split()[:16]!=['ASSOC','SOCK','STY','SST','ST','HBKT','ASSOC-ID','TX_QUEUE','RX_QUEUE','UID','INODE','LPORT','RPORT','LADDRS','<->','RADDRS']:
        raise ValueError('SCTP association schema unavailable')
    result=[]
    for line in lines[1:]:
        if not line.strip():continue
        values=line.split();split=values.index('<->')
        if split<14 or len(values[split+1:])<12:raise ValueError('SCTP association row malformed')
        local=[str(ipaddress.IPv4Address(x.removeprefix('*'))) for x in values[13:split]]
        remote=[str(ipaddress.IPv4Address(x.removeprefix('*'))) for x in values[split+1:-11]]
        result.append({'state':int(values[4]),'id':int(values[6]),'localPort':int(values[11]),
                       'remotePort':int(values[12]),'local':local,'remote':remote})
    return result
