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

{{/*
The namespace ranger extproc runs in: extproc.namespace, else the release's.
An InferencePool's endpointPickerRef names a Service in the pool's own
namespace, so the picker may have to run there (docs/design/istio.md).
*/}}
{{- define "ranger.extproc.namespace" -}}
{{- $ns := toString (default .Release.Namespace .Values.extproc.namespace) -}}
{{- if not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $ns) -}}
{{- fail (printf "extproc.namespace: %q is not a valid namespace name" $ns) -}}
{{- end -}}
{{- $ns -}}
{{- end -}}

{{/*
The control plane URL extproc uses by default: this release's server Service,
qualified with its namespace when extproc runs in another one.
*/}}
{{- define "ranger.extproc.defaultRangerURL" -}}
{{- if eq (include "ranger.extproc.namespace" .) .Release.Namespace -}}
{{- printf "http://%s:%v" (include "ranger.fullname" .) .Values.service.port -}}
{{- else -}}
{{- printf "http://%s.%s.svc:%v" (include "ranger.fullname" .) .Release.Namespace .Values.service.port -}}
{{- end -}}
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
The operator instance (design M4): operator.instance, else the release name, so
two releases never share a finalizer. A DNS label of at most 40 characters: it
is part of finalizer names, API key names and label values.
*/}}
{{- define "ranger.operator.instance" -}}
{{- $i := toString (default .Release.Name .Values.operator.instance) -}}
{{- if gt (len $i) 40 -}}
{{- fail (printf "operator.instance %q is longer than 40 characters; set operator.instance (the release name is the default)" $i) -}}
{{- end -}}
{{- if not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $i) -}}
{{- fail (printf "operator.instance %q must be a DNS label (lowercase letters, digits and '-'); set operator.instance (the release name is the default)" $i) -}}
{{- end -}}
{{- $i -}}
{{- end -}}

{{/*
The operator's policy (design L9), validated so a typo cannot disable it.
*/}}
{{- define "ranger.operator.policyLoadSources" -}}
{{- $p := .Values.operator.policy -}}
{{- if not $p.loadSources -}}
{{- fail "operator.policy.loadSources must list at least one load source (rangelet, router, none, prometheus)" -}}
{{- end -}}
{{- range $p.loadSources -}}
{{- if not (toString .) -}}
{{- fail "operator.policy.loadSources must not contain an empty name" -}}
{{- end -}}
{{- end -}}
{{- join "," $p.loadSources -}}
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
