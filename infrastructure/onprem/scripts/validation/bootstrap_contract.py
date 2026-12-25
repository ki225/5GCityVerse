"""Static bootstrap cross-resource invariants; never runtime readiness evidence."""

import ipaddress
import json

import yaml
from compiled_contract import deployed_cells, upf_peers
from gnb_artifact import verify_from_environment
from native_artifact_profiles import HISTORICAL_GNB, REGISTRATION_PAIR
from native_pair_contract import validate_pair


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate_bootstrap(names, *, require_deployable=False):
    document = names.get(("ConfigMap", "cityverse-bootstrap-contract"))
    if document is None:
        require(not require_deployable, "bootstrap contract missing")
        return "not_configured"
    contract = json.loads(document["data"]["bootstrap.json"])
    require(contract["schemaVersion"] == "cityverse.bootstrap/v1", "unsupported bootstrap contract")
    require(contract["effectState"] == "declared", "bootstrap cannot assert observed readiness")
    services = contract["serviceCatalog"]
    require(bool(services), "bootstrap has no services")
    pools = [ipaddress.ip_network(service["uePool"], strict=True) for service in services.values()]
    require(all(pool.version == 4 for pool in pools), "bootstrap requires IPv4 UE pools")
    require(not any(left.overlaps(right) for i, left in enumerate(pools) for right in pools[i + 1:]),
            "service UE pools overlap")
    upf = names[("Deployment", contract["upfInstanceId"])]
    attachments = json.loads(upf["spec"]["template"]["metadata"]["annotations"]["k8s.v1.cni.cncf.io/networks"])
    transport = [ipaddress.ip_interface(item["ips"][0]) for item in attachments]
    require(all(address.version == 4 for address in transport), "bootstrap transport requires IPv4")
    require(not any(left.network.overlaps(right.network) for i, left in enumerate(transport)
                    for right in transport[i + 1:]), "bootstrap transport interface subnets overlap")
    require(not any(pool.overlaps(address.network) for pool in pools for address in transport),
            "UE pool overlaps bootstrap transport")

    capability = contract["ranCapability"]
    gnb = names[("Deployment", contract["gnbWorkloadId"])]["spec"]["template"]["spec"]
    actual_image = gnb["containers"][0]["image"]
    require(actual_image == capability["image"], "RAN capability image differs from workload")
    main = gnb["containers"][0]
    require(main["name"] == contract["gnbWorkloadId"]
            and main.get("command") == ["/bin/sh", "-c", "exec ./free-ran-ue gnb -c /etc/cityverse/gnb.json"]
            and not main.get("args") and main.get("workingDir", "/free-ran-ue") == "/free-ran-ue",
            "RAN workload does not execute the verified binary/config")
    require(main.get("volumeMounts") == [{"name": "config", "mountPath": "/etc/cityverse", "readOnly": True}],
            "RAN mounts may replace verified executable/config")
    config_volumes = [v for v in gnb.get("volumes", []) if v["name"] == "config"]
    require(config_volumes == [{"name": "config", "configMap": {"name": contract["gnbWorkloadId"] + "-config"}}],
            "RAN config volume does not match validated ConfigMap")
    # An input ConfigMap/Helm values object is not a trust source. Even a fully
    # populated self-attestation must never authorize a deployment.
    require(capability["requiredCapability"] == "cityverse.free-ran-gnb.snssai-list/v1",
            "unsupported required RAN capability")
    expected = {(int(value["sst"]), value["sd"]) for value in services.values()}
    gnb_configs = [json.loads(doc["data"]["gnb.json"])
                   for (kind, name), doc in names.items()
                   if kind == "ConfigMap" and name == contract["gnbWorkloadId"] + "-config"]
    require(len(gnb_configs) == 1, "selected gNB config missing")
    configured = gnb_configs[0]["gnb"]
    require("snssai" not in configured, "retired singular gNB S-NSSAI configuration")
    actual = [(int(value["sst"]), value["sd"]) for value in configured["snssaiList"]]
    require(len(actual) == len(set(actual)) and set(actual) == expected,
            "selected gNB does not advertise the complete service slice set")
    validate_service_routes(names, contract)
    validate_transport_and_nssf(names, contract, gnb_configs[0], document["metadata"]["namespace"])
    pair = contract.get("nativePair")
    if pair is not None:
        validate_pair(pair, actual_image, configured)
    verified = verify_from_environment(actual_image, gnb_configs[0],
        profile=REGISTRATION_PAIR if pair is not None else HISTORICAL_GNB,
        multi_upf=len(declared_upfs(names) or ()) > 1)
    status = "offline_artifact_verified" if verified else "blocked_ran_image_capability"
    if require_deployable:
        require(verified, "bootstrap blocked: explicit trusted offline RAN artifact proof required")
        require(pair is not None, "bootstrap blocked: historical multi-slice RAN is not a deferred registration pair")
    if verified and pair is not None:
        status = "offline_pair_capability_verified"
    return status


def declared_upfs(names):
    document = names.get(("ConfigMap", "cityverse-city-inventory"))
    return json.loads(document["data"]["city.json"]).get("upfs") if document else None


def validate_service_routes(names, contract):
    services = contract["serviceCatalog"]
    expected = {(s["sst"], s["sd"], s["dnn"], s["uePool"]) for s in services.values()}
    smf = yaml.safe_load(names[("ConfigMap", "smf-config")]["data"]["smfcfg.yaml"])["configuration"]
    nodes = smf["userplaneInformation"]["upNodes"]
    anchors = {name: node for name, node in nodes.items() if node["type"] == "UPF"}
    upfs = declared_upfs(names)
    slots = {u["name"]: u for u in upfs} if upfs else {contract["upfInstanceId"]: None}
    require(contract["upfInstanceId"] in slots and set(anchors) == set(slots),
            "SMF UPF set differs from declared UPFs")
    if upfs:
        links = smf["userplaneInformation"]["links"]
        require(len(links) == len(slots) and all(link["A"] == "ran-access" for link in links)
                and {link["B"] for link in links} == set(slots), "SMF UPF links differ from declared UPFs")
    for name, slot in slots.items():
        anchor = anchors[name]
        routes = expected if slot is None else {(s["sst"], s["sd"], s["dnn"], slot["uePools"][key])
                                                for key, s in services.items()}
        actual = {(s["sNssai"]["sst"], s["sNssai"]["sd"], d["dnn"], pool["cidr"])
                  for s in anchor["sNssaiUpfInfos"] for d in s["dnnUpfInfoList"] for pool in d["pools"]}
        require(actual == routes, "UPF SMF service routes differ from catalog: " + name)
        upf = yaml.safe_load(names[("ConfigMap", name + "-config")]["data"]["upfcfg.yaml"])
        require({(d["dnn"], d["cidr"]) for d in upf["dnnList"]} == {row[2:] for row in routes},
                "UPF DNN pools differ from catalog: " + name)
        require(anchor["nodeID"] == upf["pfcp"]["nodeID"] == upf["pfcp"]["addr"],
                "UPF PFCP identities disagree: " + name)
        require(len(upf["gtpu"]["ifList"]) == 1 and len(anchor["interfaces"]) == 1,
                "bootstrap requires one N3 interface per UPF")
        require(anchor["interfaces"][0]["endpoints"] == [upf["gtpu"]["ifList"][0]["addr"]],
                "UPF N3 endpoints disagree: " + name)
    admitted = {(s["sNssai"]["sst"], s["sNssai"]["sd"], d["dnn"])
                for s in smf["snssaiInfos"] for d in s["dnnInfos"]}
    require(admitted == {row[:3] for row in expected}, "SMF admitted services differ from catalog")
    amfs = [yaml.safe_load(doc["data"]["amfcfg.yaml"])["configuration"]
            for (kind, _), doc in names.items()
            if kind == "ConfigMap" and "amfcfg.yaml" in doc.get("data", {})]
    require(len(amfs) == 1, "bootstrap requires exactly one AMF configuration")
    expected_slices = {row[:2] for row in expected}
    require(bool(amfs[0]["plmnSupportList"]) and all({(s["sst"], s["sd"]) for s in plmn["snssaiList"]} == expected_slices
                for plmn in amfs[0]["plmnSupportList"]), "AMF slice coverage differs from catalog")
    require(set(amfs[0]["supportDnnList"]) == {row[2] for row in expected},
            "AMF DNN coverage differs from catalog")


def validate_transport_and_nssf(names, contract, gnb_config, namespace):
    """Compare actual pod attachments with protocol configuration, not labels."""
    def config(name, key):
        doc = names[("ConfigMap", name)]
        require(doc["metadata"].get("namespace") == namespace, "config namespace mismatch: " + name)
        return yaml.safe_load(doc["data"][key])

    def networks(name, expected_interfaces):
        doc = names[("Deployment", name)]
        require(doc["metadata"].get("namespace") == namespace, "workload namespace mismatch: " + name)
        rows = json.loads(doc["spec"]["template"]["metadata"]["annotations"]["k8s.v1.cni.cncf.io/networks"])
        result = {}
        for row in rows:
            interface = row["interface"]
            require(interface not in result and len(row["ips"]) == 1, "duplicate interface or ambiguous IP")
            require(row.get("namespace", namespace) == namespace and "/" not in row["name"],
                    "foreign Multus namespace")
            nad = names[("NetworkAttachmentDefinition", row["name"])]
            require(nad["metadata"].get("namespace") == namespace, "NAD namespace mismatch")
            cni = json.loads(nad["spec"]["config"])
            require(cni["type"] == "ipvlan" and cni["ipam"]["type"] == "static"
                    and bool(cni["master"]), "unsupported bootstrap NAD")
            address = ipaddress.ip_interface(row["ips"][0])
            require(address.version == 4 and address.network.prefixlen == 24,
                    "bootstrap attachment requires IPv4 /24")
            result[interface] = (row["name"], str(address.ip), address.network)
        require(set(result) == expected_interfaces, "bootstrap Multus interface set differs: " + name)
        return result

    upf_name, gnb_name = contract["upfInstanceId"], contract["gnbWorkloadId"]
    require(names[("ConfigMap", gnb_name + "-config")]["metadata"].get("namespace") == namespace,
            "gNB config namespace mismatch")
    upf = config(upf_name + "-config", "upfcfg.yaml")
    smf = config("smf-config", "smfcfg.yaml")["configuration"]
    upf_nets = networks(upf_name, {"n3", "n4", "n6"})
    smf_nets = networks("smf", {"n4"})
    gnb_nets = networks(gnb_name, {"n2", "n3"})
    require(upf_nets["n4"][0] == smf_nets["n4"][0] == "n4"
            and upf_nets["n4"][2] == smf_nets["n4"][2], "PFCP attachments differ")
    require(upf_nets["n4"][1] == upf["pfcp"]["addr"] == upf["pfcp"]["nodeID"],
            "UPF PFCP address differs from N4 attachment")
    require(smf_nets["n4"][1] == smf["pfcp"]["nodeID"] == smf["pfcp"]["listenAddr"]
            == smf["pfcp"]["externalAddr"] and smf_nets["n4"][1] != upf_nets["n4"][1],
            "SMF PFCP address differs from N4 attachment")
    require(upf_nets["n3"][0] == gnb_nets["n3"][0]
            and upf_nets["n3"][2] == gnb_nets["n3"][2], "N3 attachment networks differ")
    gnb = gnb_config["gnb"]
    require(upf_nets["n3"][1] == upf["gtpu"]["ifList"][0]["addr"] == gnb["upfN3Ip"],
            "UPF GTP address differs from N3 attachment or gNB remote")
    require(gnb_nets["n3"][1] == gnb["ranN3Ip"] and gnb_nets["n2"][1] == gnb["ranN2Ip"]
            and gnb["ranN3Ip"] != gnb["upfN3Ip"], "gNB local address differs from attachment")
    require(all(d["natifname"] == "n6" for d in upf["dnnList"]), "UPF DNN egress differs from N6 interface")
    inventory = config("cityverse-virtual-sites", "virtual-sites.json")
    deployed = deployed_cells(inventory)
    expected_cells = [contract["selectedGnbId"], *contract.get("additionalGnbIds", ())]
    require(set(expected_cells) == set(deployed) and len(expected_cells) == len(deployed)
            and len(set(deployed.values())) == len(deployed)
            and deployed[contract["selectedGnbId"]] == gnb_name
            and deployed == contract.get("deployedGnbWorkloads", {contract["selectedGnbId"]: gnb_name}),
            "bootstrap gNB inventory differs from contract")
    n3_addresses = {upf_name: upf_nets["n3"][1]}
    expected_links = set()
    for cell_id, name in deployed.items():
        local = networks(name, {"n2", "n3"})
        cfg = config(name + "-config", "gnb.json")["gnb"]
        require(local["n3"][0] == upf_nets["n3"][0] and local["n3"][2] == upf_nets["n3"][2]
                and local["n3"][1] == cfg["ranN3Ip"] and local["n2"][1] == cfg["ranN2Ip"]
                and cfg["upfN3Ip"] == upf_nets["n3"][1], "gNB transport differs: " + cell_id)
        n3_addresses[name] = local["n3"][1]
        expected_links.update(((name, upf_name, cell_id), (upf_name, name, cell_id)))
    upfs = declared_upfs(names)
    if upfs:
        expected_links = set()
        n4_addresses, n6_addresses = [smf_nets["n4"][1]], []
        for slot in upfs:
            slot_name = slot["name"]
            nets = networks(slot_name, {"n3", "n4", "n6"})
            slot_cfg = config(slot_name + "-config", "upfcfg.yaml")
            require(all(nets[key][2] == upf_nets[key][2] for key in ("n3", "n4", "n6"))
                    and nets["n3"][:2] == (slot["n3Network"], f"{slot['n3Subnet']}.{int(slot['n3Host'])}")
                    and nets["n4"][:2] == ("n4", slot["n4Address"])
                    and nets["n6"][:2] == (slot["n6Network"], f"{slot['n6Subnet']}.{int(slot['n6Host'])}"),
                    "UPF attachments differ from declared transport: " + slot_name)
            require(slot_cfg["pfcp"]["addr"] == slot_cfg["pfcp"]["nodeID"] == nets["n4"][1]
                    and slot_cfg["gtpu"]["ifList"][0]["addr"] == nets["n3"][1]
                    and all(d["natifname"] == "n6" for d in slot_cfg["dnnList"]),
                    "UPF configuration differs from attachments: " + slot_name)
            spec = names[("Deployment", slot_name)]["spec"]
            pod = spec["template"]
            require(spec["replicas"] == slot["replicas"], "UPF replicas differ from declaration: " + slot_name)
            require(spec["selector"]["matchLabels"]["app.kubernetes.io/name"]
                    == pod["metadata"]["labels"]["app.kubernetes.io/name"] == slot_name
                    and [v["configMap"]["name"] for v in pod["spec"]["volumes"] if v["name"] == "config"]
                    == [slot_name + "-config"]
                    and all(c["args"][:4] == ["--upf", slot_name, "--commissioned-upf", slot_name]
                            for c in pod["spec"]["containers"] if c["name"] == "upf-evidence"),
                    "UPF workload identity differs: " + slot_name)
            n3_addresses[slot_name] = nets["n3"][1]
            n4_addresses.append(nets["n4"][1])
            n6_addresses.append(nets["n6"][1])
            for cell_id in upf_peers(inventory["compiledCity"]["connectivity"], deployed, slot["site"]):
                name = deployed[cell_id]
                expected_links.update(((name, slot_name, cell_id), (slot_name, name, cell_id)))
        require(len(set(n4_addresses)) == len(n4_addresses) and len(set(n6_addresses)) == len(n6_addresses),
                "UPF N4 or N6 addresses overlap")
    require(len(set(n3_addresses.values())) == len(n3_addresses), "bootstrap N3 addresses overlap")
    require(len(inventory["links"]) == len(expected_links) and
            {(link["sourceId"], link["targetId"], link["cellId"]) for link in inventory["links"]}
            == expected_links, "bootstrap N3 link endpoints differ")
    require(all(link["peerIp"] == n3_addresses[link["targetId"]] for link in inventory["links"]),
            "N3 delay peer differs from actual attachment")
    nssf = config("nssf-config", "nssfcfg.yaml")["configuration"]
    expected = {(s["sst"], s["sd"]) for s in contract["serviceCatalog"].values()}
    plmn = gnb["plmnId"]
    tai = {"plmnId": plmn, "tac": gnb["tai"]["tac"]}

    def slices(rows):
        values = [(s["sst"], s["sd"]) for s in rows]
        return len(values) == len(expected) and set(values) == expected

    require(nssf["supportedPlmnList"] == [plmn], "NSSF PLMN differs from selected gNB")
    supported = nssf["supportedNssaiInPlmnList"]
    require(len(supported) == 1 and supported[0]["plmnId"] == plmn
            and slices(supported[0]["supportedSnssaiList"]), "NSSF slice coverage differs from catalog")
    areas = nssf["taList"]
    require(len(areas) == 1 and areas[0]["tai"] == tai and areas[0]["accessType"] == "3GPP_ACCESS"
            and slices(areas[0]["supportedSnssaiList"]), "NSSF tracking-area coverage differs")
    instances = nssf["nsiList"]
    require(slices([entry["snssai"] for entry in instances])
            and all(entry["nsiInformationList"] and all(info.get("nsiId")
                and info.get("nrfId") == smf["nrfUri"] + "/nnrf-nfm/v1/nf-instances"
                for info in entry["nsiInformationList"]) for entry in instances), "NSSF NSI coverage differs")
