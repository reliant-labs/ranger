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

{{- define "ranger.operator.fullname" -}}
{{- printf "%s-ranger-operator" .Release.Name | trunc 55 | trimSuffix "-" -}}
{{- end -}}

{{- define "ranger.operator.selectorLabels" -}}
app.kubernetes.io/name: ranger
app.kubernetes.io/instance: {{ .Release.Name | quote }}
app.kubernetes.io/component: operator
{{- end -}}

{{/*
The Lease's name: operator.leaseName, else one per release so two releases in a
namespace never contend for a lease.
*/}}
{{- define "ranger.operator.leaseName" -}}
{{- default (include "ranger.operator.fullname" .) .Values.operator.leaseName -}}
{{- end -}}

{{/*
The namespaces the operator watches, comma-joined: "*" when clusterWide, else
the validated, de-duplicated operator.namespaces (default: the release
namespace).
*/}}
{{- define "ranger.operator.namespaces" -}}
{{- $op := .Values.operator -}}
{{- if $op.clusterWide -}}
{{- if $op.namespaces -}}
{{- fail "operator.namespaces and operator.clusterWide are mutually exclusive" -}}
{{- end -}}
*
{{- else -}}
{{- $namespaces := $op.namespaces | default (list .Release.Namespace) | uniq -}}
{{- range $namespaces -}}
{{- if not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" (toString .)) -}}
{{- fail (printf "operator.namespaces: %q is not a valid namespace name (a lowercase DNS-1123 label); use clusterWide for every namespace" (toString .)) -}}
{{- end -}}
{{- if gt (len (toString .)) 63 -}}
{{- fail (printf "operator.namespaces: %q is longer than 63 characters" (toString .)) -}}
{{- end -}}
{{- end -}}
{{- join "," $namespaces -}}
{{- end -}}
{{- end -}}

{{/*
The operator's rules on the watched namespaces, used by the Role (namespaced)
and the ClusterRole (clusterWide): exactly the verbs of docs/design/operator.md
Decision 7; keep them in step with it.
*/}}
{{- define "ranger.operator.rules" }}
- apiGroups: [ranger.reliantlabs.io]
  resources: [rangerjobs]
  verbs: [get, list, watch, update, patch]
- apiGroups: [ranger.reliantlabs.io]
  resources: [rangerjobs/status]
  verbs: [get, update, patch]
- apiGroups: [ranger.reliantlabs.io]
  resources: [rangerjobs/finalizers]
  verbs: [update]
- apiGroups: [""]
  resources: [secrets]
  verbs: [get, list, watch, create, update, delete]
- apiGroups: [""]
  resources: [events]
  verbs: [create, patch]
{{- end }}
