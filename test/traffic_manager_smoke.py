"""Isolated Docker smoke: persistent manager, real bidirectional iperf, cleanup.

Run on Linux/WSL. Does not allocate UEs, contact the core, or call a model.
The localhost client deliberately tests the manager/worker contract, not UE TUN.
"""
from __future__ import annotations

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from backend.onprem.traffic.worker import command
from backend.onprem.traffic.batch import parse_detached_response
from backend.onprem.traffic.tuning import DEFAULT_TUNING, TUNED_SCHEMA, tuning_manifest
from backend.onprem.traffic.protocol import SHARD_PROFILE


def run(image, output):
    if os.name != 'posix':
        raise RuntimeError('Run this smoke test inside Linux/WSL')
    name = 'cityverse-manager-smoke-' + uuid4().hex[:12]
    access = secrets.token_hex(32)
    uid, client_uid = str(uuid4()), str(uuid4())
    port = None
    connection = None
    reservation = None
    result = {'scope': 'isolated-manager-iperf-smoke', 'ueTunTested': False, 'aiTested': False,
              'image': image, 'passed': False, 'cleanupVerified': False}

    def docker(*args, **kwargs):
        return subprocess.run(['docker', *args], capture_output=True, text=True,
                              timeout=kwargs.get('timeout', 15), check=False,
                              env=kwargs.get('env'))

    def control(action, *, timeout=5):
        nonlocal connection
        if connection is None:
            connection = HTTPConnection('127.0.0.1', port, timeout=timeout)
        argv = command(action, None if action == 'identity' else reservation)
        payload = json.dumps({'action': action, 'encoded': argv[-2], 'epoch': 0,
            'scriptSha256': hashlib.sha256(argv[2].encode()).hexdigest(),
            'timeout': timeout, 'podUid': uid}).encode()
        connection.timeout = timeout
        if connection.sock is not None:
            connection.sock.settimeout(timeout)
        connection.request('POST', '/v1/control', body=payload,
                           headers={'Authorization': 'Bearer '+access})
        try:
            response = connection.getresponse()
            raw = response.read(7*1024*1024+513).decode('ascii')
        except Exception:
            connection.close()
            connection = None
            raise
        if response.status != 200:
            raise RuntimeError('Manager rejected '+action+' status='+str(response.status))
        if action == 'identity':
            return raw.split()[1:]
        return parse_detached_response(action, raw, token=reservation['token'])

    try:
        # Docker reads the generated credential from this process environment;
        # the value is absent from argv and from every artifact.
        started = docker('run', '-d', '--name', name, '--read-only', '--tmpfs', '/tmp:rw,size=64m',
            '-p', '127.0.0.1::9084', '-e', 'CITYVERSE_TRAFFIC_MANAGER_TOKEN',
            '-e', 'POD_UID='+uid, '-e', 'POD_NAME=n6-embb-smoke-0', '-e', 'POD_NAMESPACE=free5gc-onprem',
            image, env=dict(os.environ, CITYVERSE_TRAFFIC_MANAGER_TOKEN=access))
        if started.returncode != 0:
            raise RuntimeError('Isolated manager container failed to start')
        published = docker('inspect', '--format', '{{json .NetworkSettings.Ports}}', name)
        port = int(json.loads(published.stdout)['9084/tcp'][0]['HostPort'])
        inspected = docker('inspect', '--format', '{{.State.Pid}}', name)
        pid = int(inspected.stdout.strip())
        if pid <= 1:
            raise RuntimeError('Isolated container process identity unavailable')
        # The immutable server binds the N6 address explicitly. Add it only to
        # this disposable container's loopback, never to the host namespace.
        assigned = subprocess.run(['nsenter', '-t', str(pid), '-n', '--', 'ip',
            'address', 'add', '172.22.60.100/32', 'dev', 'lo'], capture_output=True, timeout=3)
        if assigned.returncode != 0:
            raise RuntimeError('Isolated N6 address setup failed')
        # Health GET retries are read-only; no control command is replayed.
        ready = False
        for _ in range(30):
            probe = HTTPConnection('127.0.0.1', port, timeout=1)
            try:
                probe.request('GET', '/healthz')
                response = probe.getresponse()
                ready = response.status == 200 and response.read() == b'ok\n'
            except OSError:
                pass
            finally:
                probe.close()
            if ready:
                break
            time.sleep(.1)
        if not ready:
            raise RuntimeError('Manager readiness deadline')
        connection = HTTPConnection('127.0.0.1', port, timeout=5)
        boot, netns = control('identity', timeout=2)
        socket_before = connection.sock
        origin = time.clock_gettime(time.CLOCK_BOOTTIME)
        jobs = [{'key': 'u00-'+direction, 'endpoint': '172.22.60.100', 'port': 5200+index,
                 'ueIp': '10.101.0.1', 'tun': 'ueTun0', 'direction': direction, 'offeredKbps': 100,
                 'duration': 18, 'uePod': 'cv-ue-g1-0', 'ueUid': client_uid,
                 'receiverPod': 'n6-embb-smoke-0', 'receiverUid': uid}
                for index, direction in enumerate(('ul', 'dl'))]
        manifest = ''.join(f'{j["key"]}\t{j["endpoint"]}\t{j["port"]}\t{j["ueIp"]}\t{j["tun"]}\t{j["direction"]}\t{j["offeredKbps"]}\t{SHARD_PROFILE}\n' for j in jobs)
        roles = [{'role': role, 'namespace': 'free5gc-onprem', 'pod': pod, 'podUid': owner,
                  'containerID': 'containerd://'+str(index+1)*64, 'restartCount': 0,
                  'bootId': boot, 'netns': netns}
                 for index, (role, pod, owner) in enumerate([
                     ('server', 'n6-embb-smoke-0', uid), ('client', 'cv-ue-g1-0', client_uid)])]
        reservation = dict(schemaVersion=TUNED_SCHEMA, profile=SHARD_PROFILE, roundId=str(uuid4()),
            generation=1, shardIndex=0, shardCount=2, token=uuid4().hex, jobs=jobs,
            trafficTuning=dict(DEFAULT_TUNING),
            manifestSha256=hashlib.sha256(tuning_manifest(manifest, DEFAULT_TUNING).encode()).hexdigest(),
            createdMonotonic=origin, admissionDeadline=origin+52, clientChildDeadline=origin+64,
            serverChildDeadline=origin+68, transportDeadline=origin+73,
            clockSource='CLOCK_BOOTTIME', clockBootId=boot, roles=roles,
            selectedRole='server', selectedPodUid=uid, selectedBootId=boot, selectedNetns=netns)
        control('capability', timeout=2)
        t0 = time.monotonic()
        control('start', timeout=10)
        result['startSeconds'] = time.monotonic()-t0
        latencies = []
        for _ in range(20):
            t0 = time.monotonic()
            assert control('status')['state'] == 'LISTENING'
            latencies.append(time.monotonic()-t0)
        result['status'] = {'samples': 20, 'medianSeconds': sorted(latencies)[10],
                            'p95Seconds': sorted(latencies)[18], 'subprocessesPerRead': 0}
        result['sameControlConnection'] = connection.sock is socket_before

        def client(job):
            argv = ['exec', name, 'iperf3', '-c', job['endpoint'], '-p', str(job['port']), '-u',
                    '-b', '100000', '-l', '1200', '-t', '18', '-w', '1048576', '-J']
            if job['direction'] == 'dl':
                argv.append('-R')
            completed = docker(*argv, timeout=25)
            if completed.returncode != 0:
                raise RuntimeError('Real iperf client failed')
            report = json.loads(completed.stdout)
            if report.get('error'):
                raise RuntimeError('Real iperf client reported error')
            end = report['end']
            rate = end.get('sum_received', end.get('sum', {})).get('bits_per_second', 0)
            if rate <= 0:
                raise RuntimeError('Real iperf receive rate missing')
            return {'direction': job['direction'], 'receivedBps': rate}
        with ThreadPoolExecutor(max_workers=2) as pool:
            result['flows'] = list(pool.map(client, jobs))
        for _ in range(20):
            state = control('status')['state']
            if state == 'SEALED':
                break
            if state in {'FAILED', 'CANCELLED'}:
                raise RuntimeError('Worker ended without sealed results')
            time.sleep(.1)
        sealed = control('collect', timeout=10)
        assert sealed['count'] == len(jobs)
        for row in sealed['batchOutput'].splitlines():
            fields = row.split('\t')
            assert len(fields) == 6 and fields[4] == '0'
            report = json.loads(base64.b64decode(fields[5]))
            assert not report.get('error') and 'end' in report
        result['sealedRecords'] = sealed['count']
        control('cancel')  # Checks process identity, descendants and owned socket inodes.
        result['cleanupVerified'] = True
        # Also cover the distinct small-cohort server protocol. Its long server
        # request must coexist with ready/cancel on a separate control connection.
        from backend.onprem.traffic.protocol import build_jobs, worker_command, LEGACY_PROFILE
        assigned = subprocess.run(['nsenter', '-t', str(pid), '-n', '--', 'ip',
            'address', 'add', '172.22.61.20/32', 'dev', 'lo'], capture_output=True, timeout=3)
        assert assigned.returncode == 0
        # Synthetic owner metadata is confined to this disposable transport
        # test. No test-framework dependency or real subscriber is required.
        row = dict(slice='embb', ip='10.101.0.1', supi='imsi-208930100000001', generation=1,
            pod='cv-ue-g1-0', podUid=client_uid, receiverPod='n6-embb-smoke-0', receiverUid=uid,
            tun='uesimtun0', sessionId='1', pfcpSeid='1', smContextRef='urn:uuid:'+str(uuid4()),
            dnn='internet', sst=1, sd='000001', upf='upf-embb',
            upfEpoch=boot+':'+netns+':6:'+str(uuid4()))
        small_jobs = build_jobs([row], aggregate_kbps=100, offered_by_supi={row['supi']: 100})
        batch_token = uuid4().hex
        def batch_control(mode):
            argv = worker_command(mode, batch_token, small_jobs if mode == 'server' else (), profile=LEGACY_PROFILE)
            payload = json.dumps(dict(mode='batch', token=batch_token, action=mode, encoded=argv[7],
                epoch=0, scriptSha256=hashlib.sha256(argv[2].encode()).hexdigest(),
                timeout=38 if mode=='server' else 5, podUid=uid)).encode()
            peer = HTTPConnection('127.0.0.1', port, timeout=38 if mode=='server' else 5)
            try:
                peer.request('POST', '/v1/control', body=payload, headers={'Authorization':'Bearer '+access})
                response = peer.getresponse()
                body = response.read().decode('ascii')
                if response.status != 200:
                    raise RuntimeError('Small-cohort manager control rejected')
                return body
            finally:
                peer.close()
        with ThreadPoolExecutor(max_workers=3) as pool:
            server = pool.submit(batch_control, 'server')
            # Readiness can initially report a non-ready worker, without replaying start.
            ready = False
            for _ in range(20):
                try:
                    ready = batch_control('ready').strip() == 'READY'
                except RuntimeError:
                    pass
                if ready:
                    break
                time.sleep(.1)
            assert ready
            def short_client(job):
                argv = ['exec', name, 'iperf3', '-c', job.endpoint, '-p', str(job.port),
                        '-u', '-b', '100000', '-l', '1200', '-t', '5', '-J']
                if job.direction == 'dl':
                    argv.append('-R')
                completed = docker(*argv, timeout=12)
                assert completed.returncode == 0 and not json.loads(completed.stdout).get('error')
            list(pool.map(short_client, small_jobs))
            records = server.result(timeout=3).splitlines()
        assert len(records) == 2 and all(r.split('\t')[4] == '0' for r in records)
        batch_control('cancel')
        result['smallCohortServerRecords'] = len(records)
        result['smallCohortReadyWhileServerRunning'] = True
        result['passed'] = result['sameControlConnection'] is True
    finally:
        if reservation is not None and not result['passed']:
            # Private diagnostic, before cancellation removes process artifacts.
            diagnostic = docker('exec', name, 'bash', '-c',
                'find /tmp -maxdepth 2 -type f -printf "%f\\n"; '
                'for f in /proc/[0-9]*/stat; do cat "$f"; done; cat /proc/net/tcp', timeout=5)
            output.with_suffix('.diagnostic.txt').write_text(diagnostic.stdout)
            raw_jobs = docker('exec', name, 'bash', '-c',
                'for f in /tmp/cityverse-detached-*/*.raw; do [[ ! -f $f ]] || cat "$f"; done', timeout=5)
            errors = []
            for row in raw_jobs.stdout.splitlines():
                fields = row.split('\t')
                if len(fields) == 6:
                    raw = base64.b64decode(fields[5]).decode('utf-8', errors='replace')
                    errors.append({'key': fields[1], 'exitCode': fields[4], 'output': raw[:2000]})
            output.with_suffix('.worker-errors.json').write_text(json.dumps(errors, indent=2))
        if reservation is not None and not result['cleanupVerified']:
            try:
                control('cancel')
                result['cleanupVerified'] = True
            except Exception:
                pass
        if connection is not None:
            connection.close()
        logs = docker('logs', name)
        output.with_suffix('.manager.log').write_text(logs.stderr + logs.stdout)
        removed = docker('rm', '-f', name)
        result['isolatedContainerRemoved'] = removed.returncode == 0
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(result, indent=2)+'\n')
    if not result['passed'] or not result['cleanupVerified'] or not result['isolatedContainerRemoved']:
        raise RuntimeError('Smoke did not pass all required checks')
    print(json.dumps(result))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--image', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    run(args.image, args.output)
