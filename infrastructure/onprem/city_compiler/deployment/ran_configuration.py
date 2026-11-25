"""One canonical native configuration for both Helm and read-only evidence."""


def deployed_gnbs(values):
    """Deployed cells in deterministic order: bootstrap gNB first, then additional ids."""
    bootstrap, cells = values['bootstrap'], {row['id']: row for row in values['city']['gnbs']}
    order = [bootstrap['selectedGnbId'], *bootstrap.get('additionalGnbIds', ())]
    return [cells[gnb_id] for gnb_id in order]


def configuration(values, gnb_id=None):
    bootstrap, city = values['bootstrap'], values['city']
    gnb_id = bootstrap['selectedGnbId'] if gnb_id is None else gnb_id
    selected = next(row for row in city['gnbs'] if row['id'] == gnb_id)
    if 'networkIndex' not in selected:
        raise ValueError('gNB ' + gnb_id + ' is a declaration without deployed transport')
    transport = bootstrap['upf']
    slices = sorted({(s['sst'], s['sd']) for s in city['slices'].values()})
    config = {'amfN2Ip': '172.22.2.10', 'ranN2Ip': '172.22.2.' + str(30 + selected['networkIndex']),
        'upfN3Ip': transport['n3Subnet'] + '.10', 'ranN3Ip': transport['n3Subnet'] + '.' + str(selected['n3Host']),
        'ranControlPlaneIp': '0.0.0.0', 'ranDataPlaneIp': '0.0.0.0', 'amfN2Port': 38412,
        'ranN2Port': 38413, 'upfN3Port': 2152, 'ranN3Port': 2152, 'ranControlPlanePort': 31413,
        'ranDataPlanePort': 31414, 'gnbId': '00035' + str(selected['networkIndex']),
        'gnbName': 'cv-fru-' + selected['workload'].removeprefix('gnb-'),
        'plmnId': {'mcc': '208', 'mnc': '93'},
        'tai': {'tac': '000001', 'broadcastPlmnId': {'mcc': '208', 'mnc': '93'}},
        'snssaiList': [{'sst': str(sst), 'sd': sd} for sst, sd in slices],
        'api': {'ip': '127.0.0.1', 'port': 40104}}
    if 'nativePair' in bootstrap:
        pair = bootstrap['nativePair']
        config.update(pduLifecycleMode=pair['pduLifecycleMode'],
                      pduCompletionTimeoutMilliseconds=pair['pduCompletionTimeoutMilliseconds'])
    return {'gnb': config, 'logger': {'level': 'info'}}
