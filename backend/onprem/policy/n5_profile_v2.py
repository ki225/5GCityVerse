"""Pure, UNWIRED request builder for the uncommissioned directional v2 pilot.

No network, journal mutation, capability enable or installed/effect assertion.
Two distinct subcomponents each hold ONE signed classifier. Reordering the same
two descriptions in both components is not equivalent: pinned PCF deduplicates
PCC rules using unordered description membership.

Pinned source expectations for literal '1 Mbps' (UL/DL order):
 UL-classifier QER: MBR 1024/1000 Kbps, GBR 1024/0 Kbps.
 DL-classifier QER: MBR 1000/1024 Kbps, GBR 0/1024 Kbps.
Requested MIR in the absent direction does NOT imply installed GBR there.
Dynamic PCC/PDR/QER/QFI IDs and actual effects require the separate native gate.

PCF df6c0daacbc7fe5f610f19665e169f013eb05721:
 internal/sbi/processor/policyauthorization.go:67-105,230-244,1498-1623,1705-1749
 internal/context/ue.go:522-558 (Mbps conversion uses 1024, output is Kbps)
 internal/util/pcc_rule.go:150-174 (unordered existing-rule matching)
SMF 2232d2992f204207e58830ac8ee55bf0cd832f92:
 internal/context/pcc_rule.go:36-40,88-99 (first description, same UL/DL pair)
 internal/util/qos_convert.go:12-48 (empty=0, literal Mbps uses 1000)
"""
from urllib.parse import urlsplit
import re

from backend.onprem.evidence.capture_contract import PROFILE_BIDIR, verify_intent
from backend.onprem.policy.policy import PolicyBlocked


CALLBACK_ORIGIN = 'http://cityverse-af-callback:9082'
BINDING_FIELDS = {'supi', 'ip', 'dnn', 'sst', 'sd', 'smContextRef', 'podUid', 'tun', 'generation'}


def build_v2_n5_request(envelope, binding, *, keys, now, callback_uri):
    """Trusted producer input only; returned request is not a policy receipt.

    The callback must already be durably registered for this exact action.
    This pure function validates its shape, not registration/provenance; the
    caller still needs durable ownership, callback and final pre-POST guards.
    Rates/receiver/directions are fixed by the signed profile, never arguments.
    """
    intent = verify_intent(envelope, keys=keys, now=now)
    if intent['profileId'] != PROFILE_BIDIR:
        raise PolicyBlocked('n5.v2_profile_required')
    if (not isinstance(binding, dict) or set(binding) != BINDING_FIELDS
            or type(binding['generation']) is not int or binding['generation'] != intent['generation']
            or binding['dnn'] != 'internet' or type(binding['sst']) is not int
            or binding['sst'] != 1 or binding['sd'] != '000001'
            or any(binding[k] != intent['target'][v] for k, v in
                   (('supi', 'supi'), ('ip', 'ip'), ('smContextRef', 'smContextRef'),
                    ('podUid', 'uePodUid'), ('tun', 'tun')))):
        raise PolicyBlocked('n5.v2_target_binding_mismatch')
    if not isinstance(callback_uri, str):
        raise PolicyBlocked('n5.v2_callback_invalid')
    uri, origin = urlsplit(callback_uri), urlsplit(CALLBACK_ORIGIN)
    if ((uri.scheme, uri.netloc) != (origin.scheme, origin.netloc)
            or uri.username or uri.password or uri.query or uri.fragment
            or callback_uri != CALLBACK_ORIGIN + uri.path
            or not re.fullmatch(r'/notifications/' + re.escape(intent['actionId']) + r'/[a-f0-9]{64}', uri.path)):
        raise PolicyBlocked('n5.v2_callback_invalid')
    component = {'medCompN': 1, 'medType': 'AUDIO',
                 'marBwUl': '1 Mbps', 'marBwDl': '1 Mbps',
                 'mirBwUl': '1 Mbps', 'mirBwDl': '1 Mbps',
                 'medSubComps': {
                     '1': {'fNum': 1, 'fStatus': 'ENABLED',
                           'fDescs': [intent['targetFlowDescriptions']['ul']]},
                     '2': {'fNum': 2, 'fStatus': 'ENABLED',
                           'fDescs': [intent['targetFlowDescriptions']['dl']]}}}
    return {'ascReqData': {'suppFeat': '0', 'notifUri': callback_uri,
            'supi': binding['supi'], 'ueIpv4': binding['ip'], 'dnn': 'internet',
            'sliceInfo': {'sst': 1, 'sd': '000001'}, 'medComponents': {'1': component}}}
