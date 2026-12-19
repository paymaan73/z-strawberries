{{/* Names, labels and settings shared by the templates. */}}

{{- define "zs.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "zs.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "zs.headless" -}}
{{- printf "%s-headless" (include "zs.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "zs.selectorLabels" -}}
app.kubernetes.io/name: {{ include "zs.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "zs.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{ include "zs.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "zs.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "zs.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "zs.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}

{{- define "zs.cluster" -}}
{{- eq .Values.mode "cluster" -}}
{{- end -}}

{{- define "zs.replicas" -}}
{{- if eq .Values.mode "cluster" -}}{{ .Values.cluster.replicas }}{{- else -}}1{{- end -}}
{{- end -}}

{{/* The cluster members: <pod>=<pod>.<headless>.<ns>.svc:<raftPort>:<httpPort>,... */}}
{{- define "zs.members" -}}
{{- $full := include "zs.fullname" . -}}
{{- $domain := printf "%s.%s.svc" (include "zs.headless" .) .Release.Namespace -}}
{{- $ports := printf "%d:%d" (int .Values.cluster.raftPort) (int .Values.httpPort) -}}
{{- $members := list -}}
{{- range $i := until (int .Values.cluster.replicas) -}}
{{- $pod := printf "%s-%d" $full $i -}}
{{- $members = append $members (printf "%s=%s.%s:%s" $pod $pod $domain $ports) -}}
{{- end -}}
{{- join "," $members -}}
{{- end -}}

{{/* The chart's own Secret holds whatever the values give inline. */}}
{{- define "zs.secretName" -}}
{{- include "zs.fullname" . -}}
{{- end -}}

{{- define "zs.apiKeysSecret" -}}
{{- $v := .Values.apiKeys -}}
{{- if $v.existingSecret -}}{{ $v.existingSecret }}
{{- else if $v.keys -}}{{ include "zs.secretName" . }}
{{- end -}}
{{- end -}}

{{- define "zs.encryptionSecret" -}}
{{- $v := .Values.encryption -}}
{{- if $v.existingSecret -}}{{ $v.existingSecret }}
{{- else if $v.keys -}}{{ include "zs.secretName" . }}
{{- end -}}
{{- end -}}

{{- define "zs.s3Secret" -}}
{{- $v := .Values.backups.credentials -}}
{{- if $v.existingSecret -}}{{ $v.existingSecret }}
{{- else if $v.accessKeyId -}}{{ include "zs.secretName" . }}
{{- end -}}
{{- end -}}

{{- define "zs.smtpSecret" -}}
{{- $v := .Values.alerts.smtp -}}
{{- if $v.existingSecret -}}{{ $v.existingSecret }}
{{- else if $v.password -}}{{ include "zs.secretName" . }}
{{- end -}}
{{- end -}}

{{- define "zs.slackSecret" -}}
{{- $v := .Values.slack -}}
{{- if not $v.enabled -}}
{{- else if $v.existingSecret -}}{{ $v.existingSecret }}
{{- else if $v.signingSecret -}}{{ include "zs.secretName" . }}
{{- end -}}
{{- end -}}

{{- define "zs.ssoSecret" -}}
{{- $v := .Values.sso -}}
{{- if not $v.enabled -}}
{{- else if $v.existingSecret -}}{{ $v.existingSecret }}
{{- else if or $v.clientSecret $v.sessionSecret -}}{{ include "zs.secretName" . }}
{{- end -}}
{{- end -}}

{{/* "true" when some secret is given inline, so the chart makes its own Secret. */}}
{{- define "zs.ownSecret" -}}
{{- $api := and (not .Values.apiKeys.existingSecret) .Values.apiKeys.keys -}}
{{- $enc := .Values.encryption -}}
{{- $encInline := and $enc.enabled (not $enc.existingSecret) $enc.keys -}}
{{- $creds := .Values.backups.credentials -}}
{{- $s3 := and .Values.backups.enabled (not $creds.existingSecret) $creds.accessKeyId -}}
{{- $smtp := and (not .Values.alerts.smtp.existingSecret) .Values.alerts.smtp.password -}}
{{- $sl := .Values.slack -}}
{{- $slack := and $sl.enabled (not $sl.existingSecret) $sl.signingSecret -}}
{{- $so := .Values.sso -}}
{{- $sso := and $so.enabled (not $so.existingSecret) (or $so.clientSecret $so.sessionSecret) -}}
{{- if or $api $encInline $s3 $smtp $slack $sso -}}true{{- end -}}
{{- end -}}

{{/* Grace period: the shutdown timeout plus room; a cluster node may first drain (preStop)
     and then hand over what is left on SIGTERM, each up to the timeout. */}}
{{- define "zs.grace" -}}
{{- $t := int .Values.shutdownTimeoutSeconds -}}
{{- $extra := int .Values.terminationGraceExtraSeconds -}}
{{- if eq .Values.mode "cluster" -}}{{ add (mul 2 $t) $extra }}
{{- else -}}{{ add $t $extra }}
{{- end -}}
{{- end -}}

{{- define "zs.validate" -}}
{{- if not (has .Values.mode (list "single" "cluster")) -}}
{{- fail "mode must be single or cluster" -}}
{{- end -}}
{{- if and (eq .Values.mode "cluster") (lt (int .Values.cluster.replicas) 3) -}}
{{- fail "cluster mode needs cluster.replicas of 3 or more (3 or 5 recommended)" -}}
{{- end -}}
{{- $enc := .Values.encryption -}}
{{- if and $enc.enabled (not $enc.existingSecret) (not $enc.keys) -}}
{{- fail "encryption.enabled needs encryption.existingSecret or encryption.keys" -}}
{{- end -}}
{{- $b := .Values.backups -}}
{{- if and $b.enabled (not $b.bucket) -}}
{{- fail "backups.enabled needs backups.bucket" -}}
{{- end -}}
{{- if and $b.enabled (not $b.credentials.existingSecret) (not $b.credentials.accessKeyId) -}}
{{- fail "backups.enabled needs credentials.existingSecret, or accessKeyId and secretAccessKey" -}}
{{- end -}}
{{- end -}}
