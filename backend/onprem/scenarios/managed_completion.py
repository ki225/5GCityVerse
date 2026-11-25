"""Evaluate the final receiver sample against the exact verified managed run."""

import math
from datetime import datetime


def verified_objectives_met(binding, decision, proof, now):
    """Independently check the supported managed single-receiver objective and its scope."""
    if not binding or binding.get('state') != 'bound':
        return False
    try:
        intent = binding['nativeIntent']
        scope = intent['managed_run']
        (session,) = binding['cohort']
        (objective,) = intent['objectives']
        (demand,) = decision['executionContext']['canonicalIntent']['serviceDemands']
        (started,) = decision['executionContext']['nativeInput']['spatial_context']['startupReceipt'][
            'demands'
        ]
        (running_job,) = started['trafficRunIds']
        (target,) = demand['resolvedQualityProfile']['targets']
        verification = decision['verification']
        effect = verification['effect']
        (verdict,) = effect['objectives']
        receipts = verification['nativeReceipts']
        (sample,) = proof['managedReceiverSamples']
        interval = sample['received']
        cutoff = datetime.fromisoformat(verification['observedAt'].replace('Z', '+00:00')).timestamp()
        start, end, rate = (interval[k] for k in ('source_start', 'source_end', 'bits_per_second'))
        request_id = scope['traffic_request_id']
        return (
            scope['scenario_run_id']
            == binding['scenarioRunId']
            == proof['scenarioRunId']
            == sample['roundId']
            and sample['requestId'] == request_id
            and sample['generation'] == scope['generation']
            and sample['sessionKey'] == session
            and sample['ueId'] == demand['ueId']
            and sample['demandId'] == demand['demandId']
            and sample['serviceId'] == demand['serviceId']
            and started['demandId'] == demand['demandId']
            and sample['nativeJobId'] == running_job
            and sample['direction'] == 'ul'
            and bool(sample['nativeJobId'])
            and proof['managedIntentBindingDigest'] == binding['bindingDigest']
            and decision['authorization']['state'] == 'allowed'
            and decision['decision']['kind'] == 'adjust'
            and bool(receipts)
            and set(receipts) == set(decision['operations'])
            and all(
                row['state'] == 'effect_verified' and row['request']['operation_id'] == op
                for op, row in receipts.items()
            )
            and verification['operationApplied'] is True
            and verification['passed'] is True
            and verification['observedFulfilment'] == 'met'
            and effect['source'] == 'current-native-receiver'
            and effect['owner_id'] == intent['intent_id']
            and effect['operation_id'] == decision['decision']['formalOperationId']
            and set(effect['session_keys']) == {session}
            and all(
                effect.get(k) is True
                for k in (
                    'service_effect_verified',
                    'objectives_met',
                    'evaluation_protocol_verified',
                    'protected_services_met',
                    'same_membership',
                    'fresh_window',
                )
            )
            and verdict['metric'] == objective['metric'] == 'ul_throughput'
            and verdict['status'] == 'passed'
            and set(verdict['targets']) == {session}
            and not verdict['failed']
            and not verdict['missing']
            and objective['scope'] == 'per_session'
            and objective['direction'] == 'at_least'
            and objective['unit'] == target['unit'] == 'bps'
            and objective['statistic'] == target['statistic'] == 'mean'
            and target['direction'] == 'UL'
            and target['metric'] == 'app_received_bps'
            and target['comparator'] == 'gte'
            and objective['provenance'] == target['measurementDefinitionRef'] == 'app-rate-v1'
            and sample['windowMs'] == target['windowMs'] == objective['window_seconds'] * 1000
            and all(type(n) in (float, int) and math.isfinite(n) for n in (start, end, rate))
            and cutoff <= start < end <= now.timestamp()
            and now.timestamp() - end <= 15
            and (end - start) * 1000 >= target['windowMs']
            and rate >= objective['target'] == target['threshold']
        )
    except (KeyError, TypeError, ValueError, OverflowError):
        return False
