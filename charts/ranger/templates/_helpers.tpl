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
