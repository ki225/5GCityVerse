{{/* Only placement and schema validation; API behaviour belongs to backend/. */}}
{{- define "cityverse.selector" -}}
{{- $root := index . 0 -}}
{{- $site := index . 1 -}}
{{- if eq $root.Values.city.placement.mode "colocated" -}}
{{- required "city.placement.nodeSelector is required for colocated mode" $root.Values.city.placement.nodeSelector | toYaml -}}
{{- else if eq $root.Values.city.placement.mode "physical" -}}
{{- dict "cityverse.io/site" $site | toYaml -}}
{{- else -}}
{{- fail "city.placement.mode must be physical or colocated" -}}
{{- end -}}
{{- end -}}

{{/* Declared directional delay is compiled from the versioned connectivity profile. */}}
{{- define "cityverse.n3Links" -}}
{{- required "validated metre city compilation required" .Values.city.n3Links | toJson -}}
{{- end -}}

{{/* Read-only Pod-local endpoint; implementation remains in the backend-owned source CM. */}}
{{- define "cityverse.ranEvidenceContainer" -}}
{{- $root := index . 0 -}}
{{- $role := index . 1 -}}
name: {{ $role }}-evidence
image: {{ $root.Values.images.ranEvidence }}
imagePullPolicy: IfNotPresent
workingDir: /opt/cityverse
command: [python, -m, backend.onprem.api.network.evidence_endpoint]
args: [--role, {{ $role }}, --host, "$(POD_IP)", --port, "9083"]
env:
  - {name: POD_IP, valueFrom: {fieldRef: {fieldPath: status.podIP}}}
  - {name: POD_UID, valueFrom: {fieldRef: {fieldPath: metadata.uid}}}
  - {name: PYTHONDONTWRITEBYTECODE, value: "1"}
ports: [{name: ran-evidence, containerPort: 9083, protocol: TCP}]
securityContext:
  runAsNonRoot: true
  runAsUser: 65532
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities: {drop: [ALL]}
resources: {{ $root.Values.nativeRuntime.ranEvidence.resources | toYaml | nindent 2 }}
readinessProbe: {httpGet: {path: /healthz, port: 9083}, periodSeconds: 5, timeoutSeconds: 1}
volumeMounts:
  - {name: ran-evidence-source, mountPath: /opt/cityverse/backend, readOnly: true}
  {{- if eq $role "gnb" }}
  - {name: config, mountPath: /etc/cityverse, readOnly: true}
  {{- end }}
{{- end -}}

{{/* Read-only tc statistics exporter (netlink dump, no tc binary, no capabilities); Prometheus finds it by Pod annotation. */}}
{{- define "cityverse.tcExporterContainer" -}}
{{- $root := index . 0 -}}
{{- $role := index . 1 -}}
{{- $id := index . 2 -}}
name: tc-exporter
image: {{ $root.Values.images.ranEvidence }}
imagePullPolicy: IfNotPresent
command: [python, /opt/cityverse/tc/tc_stats.py]
args: [--role, {{ $role }}, --id, {{ $id }}, --host, "$(POD_IP)", --port, "9084"]
env:
  - {name: POD_IP, valueFrom: {fieldRef: {fieldPath: status.podIP}}}
  - {name: PYTHONDONTWRITEBYTECODE, value: "1"}
ports: [{name: tc-metrics, containerPort: 9084, protocol: TCP}]
securityContext:
  runAsNonRoot: true
  runAsUser: 65532
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities: {drop: [ALL]}
# Requests stay 0 on purpose: the pinned whole-pod request of a gNB or UPF (compiled_contract.py) must not change.
resources: {requests: {cpu: "0", memory: "0"}, limits: {cpu: 50m, memory: 64Mi}}
# Liveness only: a dead exporter restarts itself and never makes the gNB or UPF Pod NotReady.
livenessProbe: {httpGet: {path: /healthz, port: 9084}, initialDelaySeconds: 5, periodSeconds: 10, timeoutSeconds: 2, failureThreshold: 6}
volumeMounts:
  - {name: tc-exporter-source, mountPath: /opt/cityverse/tc, readOnly: true}
{{- end -}}

{{- define "cityverse.ranSelector" -}}
{{- $root := index . 0 -}}
{{- $gnb := index . 1 -}}
{{- if eq $root.Values.city.placement.mode "colocated" -}}
{{- include "cityverse.selector" (list $root "") -}}
{{- else -}}
{{- default (dict "cityverse.io/role" "ran") $gnb.nodeSelector | toYaml -}}
{{- end -}}
{{- end -}}

{{- define "cityverse.gnbConfig" -}}
{{- $root := index . 0 -}}
{{- $gnb := index . 1 -}}
{{- $snssais := list -}}
{{- $perGnb := default (dict) $root.Values.bootstrap.gnbConfigurations -}}
{{- if hasKey $perGnb $gnb.id -}}
{{- index $perGnb $gnb.id | toJson -}}
{{- else if and $root.Values.bootstrap.gnbConfiguration (eq $gnb.id $root.Values.bootstrap.selectedGnbId) -}}
{{- $root.Values.bootstrap.gnbConfiguration | toJson -}}
{{- else -}}
{{- range $group := (include "cityverse.serviceGroups" $root | fromJson) -}}
{{- $snssais = append $snssais (dict "sst" (toString $group.sst) "sd" $group.sd) -}}
{{- end -}}
{{- $transport := include "cityverse.bootstrapUpf" $root | fromJson -}}
{{- $config := dict "gnb" (dict
  "amfN2Ip" "172.22.2.10" "ranN2Ip" (printf "172.22.2.%d" (add 30 $gnb.networkIndex))
  "upfN3Ip" (printf "%s.10" $transport.n3Subnet) "ranN3Ip" (printf "%s.%d" $transport.n3Subnet (int $gnb.n3Host))
  "ranControlPlaneIp" "0.0.0.0" "ranDataPlaneIp" "0.0.0.0"
  "amfN2Port" 38412 "ranN2Port" 38413 "upfN3Port" 2152 "ranN3Port" 2152
  "ranControlPlanePort" 31413 "ranDataPlanePort" 31414
  "gnbId" (printf "00035%d" (int $gnb.networkIndex)) "gnbName" (printf "cv-fru-%s" (trimPrefix "gnb-" $gnb.workload))
  "plmnId" (dict "mcc" "208" "mnc" "93")
  "tai" (dict "tac" "000001" "broadcastPlmnId" (dict "mcc" "208" "mnc" "93"))
  "snssaiList" $snssais
  "api" (dict "ip" "127.0.0.1" "port" 40104)) "logger" (dict "level" "info") -}}
{{- with $root.Values.bootstrap.nativePair -}}
{{- $_ := set $config.gnb "pduLifecycleMode" .pduLifecycleMode -}}
{{- $_ := set $config.gnb "pduCompletionTimeoutMilliseconds" .pduCompletionTimeoutMilliseconds -}}
{{- end -}}
{{- $config | toJson -}}
{{- end -}}
{{- end -}}
