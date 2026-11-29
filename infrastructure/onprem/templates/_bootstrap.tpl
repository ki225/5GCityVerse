{{/* Deployment intent is independent of the complete facility catalog. */}}
{{- define "cityverse.bootstrapUpf" -}}
{{- $profile := .Files.Get "profiles/shared-upf.yaml" | fromYaml -}}
{{- mergeOverwrite $profile (deepCopy (default (dict) .Values.bootstrap.upf)) | toJson -}}
{{- end -}}

{{/* Multiple DNNs may share one S-NSSAI. Native SMF expects one entry per
     S-NSSAI with a DNN list, not duplicate S-NSSAI objects. */}}
{{- define "cityverse.serviceGroups" -}}
{{- $groups := dict -}}
{{- range $id, $service := .Values.city.slices -}}
{{- $key := printf "%03d-%s" (int $service.sst) $service.sd -}}
{{- $group := default (dict "sst" $service.sst "sd" $service.sd "services" (dict)) (index $groups $key) -}}
{{- $_ := set $group.services $id $service -}}
{{- $_ := set $groups $key $group -}}
{{- end -}}
{{- $groups | toJson -}}
{{- end -}}

{{- define "cityverse.bootstrapGnb" -}}
{{- $selected := dict -}}
{{- range .Values.city.gnbs -}}
{{- if eq .id $.Values.bootstrap.selectedGnbId -}}{{- $selected = . -}}{{- end -}}
{{- end -}}
{{- if not $selected -}}{{- fail "bootstrap.selectedGnbId references an unknown gNB" -}}{{- end -}}
{{- $selected | toJson -}}
{{- end -}}

{{/* Deployed gNBs: the bootstrap gNB first, then bootstrap.additionalGnbIds. */}}
{{- define "cityverse.deployedGnbs" -}}
{{- $deployed := list (include "cityverse.bootstrapGnb" . | fromJson) -}}
{{- range $id := default (list) .Values.bootstrap.additionalGnbIds -}}
{{- $found := dict -}}
{{- range $.Values.city.gnbs -}}{{- if eq .id $id -}}{{- $found = . -}}{{- end -}}{{- end -}}
{{- if not $found -}}{{- fail "bootstrap.additionalGnbIds references an unknown gNB" -}}{{- end -}}
{{- $deployed = append $deployed $found -}}
{{- end -}}
{{- $deployed | toJson -}}
{{- end -}}
