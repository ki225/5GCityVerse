{{/*
  One UPF ConfigMap + Deployment. Used for the shared UPF (rendered as-is) and for the
  pre-declared slots (serialized into the cityverse-upf-slots ConfigMap, never applied by Helm).
  Context: root, id, site, description, n3Network, n3Ip, n4Ip, n6Network, n6Ip, n6Subnet,
  pools (list of {dnn, cidr}), resources, checksum (pre-hashed config input).
*/}}
{{- define "cityverse.upfWorkload" -}}
{{- $r := .root -}}
{{- $id := .id -}}
{{- $name := trimPrefix "upf-" $id -}}
{{- $labels := dict "app.kubernetes.io/name" $id "cityverse.io/runtime" "kubeadm" "cityverse.io/role" "upf" "cityverse.io/component" "upf" -}}
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: upf-{{ $name }}-config
  namespace: {{ $r.Release.Namespace }}
data:
  upfcfg.yaml: |
    version: 1.0.3
    description: {{ .description }}
    pfcp:
      addr: {{ .n4Ip }}
      nodeID: {{ .n4Ip }}
      retransTimeout: 1s
      maxRetrans: 3
    gtpu:
      forwarder: gtp5g
      ifList:
        - {addr: {{ .n3Ip }}, type: N3}
    dnnList:
    {{- range $pool := .pools }}
      - {dnn: {{ $pool.dnn | quote }}, cidr: {{ $pool.cidr }}, natifname: n6}
    {{- end }}
    logger: {enable: true, level: info, reportCaller: false}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: upf-{{ $name }}
  namespace: {{ $r.Release.Namespace }}
  labels: {cityverse.io/site: {{ .site }}, cityverse.io/compute-site-id: {{ .site }}}
spec:
  replicas: {{ if hasKey . "replicas" }}{{ .replicas }}{{ else }}1{{ end }}
  strategy: {type: Recreate}
  selector:
    matchLabels: {{ $labels | toYaml | nindent 6 }}
  template:
    metadata:
      labels:
        {{- $labels | toYaml | nindent 8 }}
        cityverse.io/site: {{ .site }}
        cityverse.io/compute-site-id: {{ .site }}
      annotations:
        checksum/config: {{ .checksum }}
        {{- if $r.Values.nativeRuntime.enabled }}
        checksum/native-collector: {{ $r.Values.nativeRuntime.upfEvidence | toJson | sha256sum }}
        prometheus.io/scrape: "true"
        prometheus.io/path: /metrics
        prometheus.io/port: "9084"
        {{- end }}
        k8s.v1.cni.cncf.io/networks: {{ list (dict "name" .n3Network "interface" "n3" "ips" (list (printf "%s/24" .n3Ip))) (dict "name" "n4" "interface" "n4" "ips" (list (printf "%s/24" .n4Ip))) (dict "name" .n6Network "interface" "n6" "ips" (list (printf "%s/24" .n6Ip))) | toJson | quote }}
    spec:
      automountServiceAccountToken: false
      nodeSelector:
        {{- include "cityverse.selector" (list $r .site) | nindent 8 }}
        cityverse.io/gtp5g-ready: "true"
      containers:
        - name: upf-{{ $name }}
          image: {{ $r.Values.images.upf }}
          securityContext: {privileged: true}
          resources: {{ .resources | toYaml | nindent 12 }}
          command: [/bin/sh, -ec]
          args:
            - |
              echo 1 > /proc/sys/net/ipv4/ip_forward
              iptables -C FORWARD -j ACCEPT 2>/dev/null || iptables -A FORWARD -j ACCEPT
              {{- range $pool := .pools }}
              iptables -t nat -C POSTROUTING -s {{ $pool.cidr }} -o n6 -j MASQUERADE 2>/dev/null || iptables -t nat -A POSTROUTING -s {{ $pool.cidr }} -o n6 -j MASQUERADE
              ip rule show | grep -Fq 'from {{ $pool.cidr }} lookup 1200' || ip rule add from {{ $pool.cidr }} table 1200
              {{- end }}
              ip route replace {{ .n6Subnet }}.0/24 dev n6 table 1200
              ip route replace default via {{ .n6Subnet }}.1 dev n6 table 1200
              exec /free5gc/upf -c /etc/cityverse/upfcfg.yaml
          readinessProbe:
            exec: {command: [/bin/sh, -ec, "ip link show upfgtp; grep -qi ':2265 ' /proc/net/udp"]}
            initialDelaySeconds: 5
            periodSeconds: 5
            timeoutSeconds: 5
            failureThreshold: 6
          volumeMounts:
            - {name: config, mountPath: /etc/cityverse, readOnly: true}
        {{- if $r.Values.nativeRuntime.enabled }}
        - name: upf-evidence
          image: {{ $r.Values.images.upfEvidence }}
          workingDir: /opt/cityverse
          command: [python, -m, backend.onprem.operations.collectors.upf]
          args: [--upf, upf-{{ $name }}, --commissioned-upf, upf-{{ $name }}, --interface, upfgtp, --host, "$(POD_IP)", --port, "9081", --loopback-listener, --policy-evidence]
          env:
            - {name: POD_IP, valueFrom: {fieldRef: {fieldPath: status.podIP}}}
            - {name: POD_UID, valueFrom: {fieldRef: {fieldPath: metadata.uid}}}
            - {name: PYTHONDONTWRITEBYTECODE, value: "1"}
          ports: [{name: upf-evidence, containerPort: 9081, protocol: TCP}]
          securityContext:
            runAsUser: 0
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: {drop: [ALL], add: [NET_ADMIN]}
          resources: {{ $r.Values.nativeRuntime.upfEvidence.resources | toYaml | nindent 12 }}
          readinessProbe: {tcpSocket: {port: 9081}, periodSeconds: 5, timeoutSeconds: 5}
          volumeMounts: [{name: native-collector-source, mountPath: /opt/cityverse/backend, readOnly: true}]
        - {{ include "cityverse.tcExporterContainer" (list $r "upf" $id) | nindent 10 | trim }}
        {{- end }}
      volumes:
        - name: config
          configMap: {name: upf-{{ $name }}-config}
        {{- if $r.Values.nativeRuntime.enabled }}
        - name: native-collector-source
          configMap:
            name: {{ required "nativeRuntime.upfEvidence.existingSourceConfigMap is required" $r.Values.nativeRuntime.upfEvidence.existingSourceConfigMap }}
            items: [{key: onprem__operations__collectors__upf.py, path: onprem/operations/collectors/upf.py}]
        - name: tc-exporter-source
          configMap:
            name: cityverse-tc-exporter-source
            items: [{key: tc_stats.py, path: tc_stats.py}]
        {{- end }}
{{- end -}}
