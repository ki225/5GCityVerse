from pathlib import Path
import unittest
from unittest.mock import Mock, patch

import msgspec

from backend.onprem.domain.city.definitions import Resources
from backend.onprem.domain.city.profiles import ApplicationProfile, StartupPolicy, TrafficProfile, profile_record
from backend.onprem.domain.intents.city_resolution import resolve_city_intent
from backend.onprem.domain.intents.quality_targets import is_rate_target, is_rtt_target, target_met
from backend.onprem.intents.sources.city_demand_source import StartupMapping, validate_catalog_workloads
from backend.onprem.operations.deployment import commission_catalog

DIRECTIONS = {'default': 'uplink', 'web-browsing': 'downlink', 'video-streaming': 'downlink',
              'video-meeting': 'bidirectional', 'online-gaming': 'bidirectional',
              'monitoring': 'uplink', 'iot-telemetry': 'uplink'}


def commissioned(concurrency=2):
    records = [profile_record(ref, 'v1', 'traffic', TrafficProfile(
        adapter='iperf3-traffic-manager', purpose='workload', protocol='UDP', direction=direction,
        offered_bps=1_200_000, parallel_flows=1, measurement_window_ms=5000, repeat_workload=True))
        for ref, direction in DIRECTIONS.items()]
    app = ApplicationProfile(
        adapter='iperf3-traffic-manager', server_image_ref='server', client_image_ref='client', tool_version='1',
        service_ids=('embb',), max_concurrent_flows_per_instance=concurrency, resources=Resources(1, 1))
    startup = StartupPolicy(admission_profile_ref='a', max_attempts_per_demand=1, attempt_timeout_ms=1,
                            smf_instance_id='smf')
    records += [profile_record('app', 'v1', 'application', app), profile_record('startup', 'v1', 'startup', startup)]
    city = Mock(config_revision='1')
    city.profile.return_value = Mock(identities=(), profile_ids=('app',))
    public = dict(cityDefinitionRef=dict(cityId='city', revision='1'),
                  serviceMappings=dict(embb=dict(slice=dict(sst=1, sd=None), dnn='internet')))
    with patch.object(commission_catalog, 'project_validated_city', return_value=public), \
            patch.object(commission_catalog, 'save_exact', return_value=Path('layout.json')):
        document = commission_catalog.catalog_document(
            Mock(city=city, compiled={}, source_profiles=tuple(records)), Path('.'))
    return document, records, city


def resolve(document, profile_id, quality='基本', rate=2_000_000):
    ref = dict(cityId='city', revision='1')
    scenario = dict(scenarioRunId='run', revision='1')
    source = dict(
        cityDefinitionRef=ref, scenarioDemandRef=scenario,
        cityDefinition=dict(cityId='city', sites=[], hosts=[], ueRoster=[dict(ueId='ue', serviceIds=['embb'])]),
        catalog=document['catalog'], continuityProfile=document['continuityProfile'],
        operationProfile=document['operationProfile'],
        serviceDemands=[dict(demandId='d', ueId='ue', serviceId='embb', qualityLevel=quality,
                             continuityRequirement='僅觀測連線狀態',
                             traffic=dict(profileId=profile_id, loadParameters=dict(targetSendRateBps=rate)))])
    request = dict(schemaVersion='cityverse.city-demand/v1', requestId='r',
                   cityDefinitionRef=ref, scenarioDemandRef=scenario)
    result = resolve_city_intent(request, source=source)
    assert result['resolutionStatus'] == 'ready', result['reasonCodes']
    return result['serviceDemands'][0]


class ServiceQualityTest(unittest.TestCase):
    def test_rtt_judged_per_application(self):
        document = commissioned()[0]
        for profile_id, expected in (('web-browsing', True), ('online-gaming', False)):
            targets = resolve(document, profile_id)['resolvedQualityProfile']['targets']
            rtt, = [t for t in targets if is_rtt_target(t)]
            self.assertIs(target_met(rtt, 45), expected)

    def test_rates_scale_per_direction(self):
        document = commissioned()[0]
        for profile_id, expected in (
                ('default', {'receiver-mean-ul-bps': 1_666_667}),
                ('web-browsing', {'receiver-mean-dl-bps': 1_600_000}),
                ('online-gaming', {'receiver-mean-ul-bps': 1_700_000, 'receiver-mean-dl-bps': 1_800_000})):
            demand = resolve(document, profile_id)
            rates = {t['targetId']: t['threshold']
                     for t in demand['resolvedQualityProfile']['targets'] if is_rate_target(t)}
            self.assertEqual(rates, expected)
            self.assertNotIn('qualityProfiles', demand['resolvedTraffic'])

    def test_legacy_fallback_and_all_levels_resolve(self):
        document = commissioned()[0]
        service = document['catalog']['services']['embb']
        self.assertEqual(service['qualityProfiles'], service['trafficProfiles']['default']['qualityProfiles'])
        for profile_id in DIRECTIONS:
            resolve(document, profile_id, '高品質')
        del service['trafficProfiles']['default']['qualityProfiles']
        self.assertTrue(resolve(document, 'default')['resolvedQualityProfile'])

    def test_bidirectional_needs_two_flows(self):
        for concurrency in (2, 1):
            document, records, city = commissioned(concurrency)
            mapping = msgspec.convert(document['startup'], type=StartupMapping, strict=True)
            profiles = commission_catalog.ProfileCatalog(tuple(records))
            with patch('backend.onprem.intents.sources.city_demand_source.profile_issues', return_value=([], [])):
                check = lambda: validate_catalog_workloads(document['catalog'], mapping, profiles, city)
                if concurrency == 2:
                    check()
                else:
                    with self.assertRaisesRegex(ValueError, 'concurrency'):
                        check()


if __name__ == '__main__':
    unittest.main()
