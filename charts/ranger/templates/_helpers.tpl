{{- define "ranger.fullname" -}}
{{- printf "%s-ranger" .Release.Name | trunc 55 | trimSuffix "-" -}}
{{- end -}}

{{- define "ranger.selectorLabels" -}}
app.kubernetes.io/name: ranger
app.kubernetes.io/instance: {{ .Release.Name | quote }}
app.kubernetes.io/component: server
{{- end -}}

{{- define "ranger.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}
{{- end -}}

{{- define "ranger.securityContext" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end -}}

{{- define "ranger.podSecurityContext" -}}
runAsNonRoot: true
runAsUser: 65532
runAsGroup: 65532
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{- define "ranger.extproc.fullname" -}}
{{- printf "%s-ranger-extproc" .Release.Name | trunc 55 | trimSuffix "-" -}}
{{- end -}}

{{- define "ranger.extproc.selectorLabels" -}}
app.kubernetes.io/name: ranger
app.kubernetes.io/instance: {{ .Release.Name | quote }}
app.kubernetes.io/component: extproc
{{- end -}}

{{/*
The Kubernetes membership allowlist, comma-joined: "*" when clusterWide, else
the validated, de-duplicated namespaces (default: the release namespace).
*/}}
{{- define "ranger.kubernetesMembership.namespaces" -}}
{{- $km := .Values.kubernetesMembership -}}
{{- if $km.clusterWide -}}
{{- if $km.namespaces -}}
{{- fail "kubernetesMembership.namespaces and kubernetesMembership.clusterWide are mutually exclusive" -}}
{{- end -}}
*
{{- else -}}
{{- $namespaces := $km.namespaces | default (list .Release.Namespace) | uniq -}}
{{- range $namespaces -}}
{{- if not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" (toString .)) -}}
{{- fail (printf "kubernetesMembership.namespaces: %q is not a valid namespace name (a lowercase DNS-1123 label); use clusterWide for every namespace" (toString .)) -}}
{{- end -}}
{{- if gt (len (toString .)) 63 -}}
{{- fail (printf "kubernetesMembership.namespaces: %q is longer than 63 characters" (toString .)) -}}
{{- end -}}
{{- end -}}
{{- join "," $namespaces -}}
{{- end -}}
{{- end -}}
