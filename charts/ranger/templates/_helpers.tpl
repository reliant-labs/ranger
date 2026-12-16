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

{{/*
"namespace: <ns>" for an extproc object's metadata, only when
extproc.namespace moves it out of the release namespace: an explicit release
namespace would break `helm template | kubectl apply -n <ns>`.
*/}}
{{- define "ranger.extproc.metaNamespace" -}}
{{- $ns := include "ranger.extproc.namespace" . -}}
{{- if ne $ns .Release.Namespace -}}
namespace: {{ $ns }}
{{- end -}}
{{- end -}}

{{/*
Whether extproc learns callers from its Istio sidecar's
x-forwarded-client-cert (docs/design/istio.md, Decision 2): only behind that
sidecar, which the chart then configures with SANITIZE_SET on an mTLS-only
port. "true" or "".
*/}}
{{- define "ranger.istio.callerIdentity" -}}
{{- if and .Values.istio.enabled .Values.istio.extprocSidecar -}}true{{- end -}}
{{- end -}}

{{/*
The callers of one Istio target, as allowed_callers YAML ({namespaces,
principals}): its sidecar namespaces, and each gateway's principals (or its
namespace when it lists none). Empty when a sidecar namespace is the root
namespace: every mesh workload is a client, so nothing narrows the route.
Called with (dict "t" <target> "istio" .Values.istio).
*/}}
{{- define "ranger.istio.callers" -}}
{{- $t := .t -}}
{{- $namespaces := list -}}
{{- $principals := list -}}
{{- $anyPeer := false -}}
{{- $sidecars := $t.sidecars | default dict -}}
{{- if (hasKey $sidecars "enabled" | ternary $sidecars.enabled true) -}}
{{- range ($sidecars.namespaces | default (list $t.namespace)) -}}
{{- if eq (toString .) (toString $.istio.rootNamespace) -}}{{- $anyPeer = true -}}{{- end -}}
{{- $namespaces = append $namespaces (toString .) -}}
{{- end -}}
{{- end -}}
{{- range $t.gateways -}}
{{- if .principals -}}
{{- range .principals -}}{{- $principals = append $principals (toString . | trimPrefix "spiffe://") -}}{{- end -}}
{{- else -}}
{{- $namespaces = append $namespaces (toString .namespace) -}}
{{- end -}}
{{- end -}}
{{- if not $anyPeer -}}
{{- $out := dict -}}
{{- with ($namespaces | uniq) }}{{- $_ := set $out "namespaces" . -}}{{- end -}}
{{- with ($principals | uniq) }}{{- $_ := set $out "principals" . -}}{{- end -}}
{{- if $out }}{{ toYaml $out }}{{ end -}}
{{- end -}}
{{- end -}}

{{/*
extproc's route table as YAML. A string (--set-file) is used verbatim and a
map rendered with toYaml, unless Istio targets bind routes to their callers:
then the table is parsed, each target's route gains allowed_callers (unless
it sets its own) and the result is rendered. Fails on a target naming a
route the table lacks.
*/}}
{{- define "ranger.extproc.routes" -}}
{{- $r := .Values.extproc.routes -}}
{{- $istio := .Values.istio -}}
{{- if not (and $istio.enabled $istio.targets) -}}
{{- if kindIs "string" $r }}{{ $r }}{{ else }}{{ toYaml $r }}{{ end -}}
{{- else -}}
{{- $m := dict -}}
{{- if kindIs "string" $r -}}
{{- $m = fromYaml $r -}}
{{- if hasKey $m "Error" -}}
{{- fail (printf "extproc.routes does not parse as YAML: %s" (get $m "Error")) -}}
{{- end -}}
{{- else -}}
{{- $m = deepCopy $r -}}
{{- end -}}
{{- range $i, $t := $istio.targets -}}
{{- $name := toString (default $t.name $t.route) -}}
{{- $found := false -}}
{{- range $m.routes -}}
{{- if eq (toString .name) $name -}}
{{- $found = true -}}
{{- if and (include "ranger.istio.callerIdentity" $) (not (hasKey . "allowed_callers")) -}}
{{- $callers := include "ranger.istio.callers" (dict "t" $t "istio" $istio) | fromYaml -}}
{{- if $callers -}}{{- $_ := set . "allowed_callers" $callers -}}{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if not $found -}}
{{- fail (printf "istio.targets[%d] (%s) names route %q, which extproc.routes does not define" $i (toString $t.name) $name) -}}
{{- end -}}
{{- end -}}
{{- toYaml $m -}}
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
