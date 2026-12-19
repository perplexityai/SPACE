{{- define "space-openshell-gateway.labels" -}}
app.kubernetes.io/name: space-openshell-gateway
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "space-openshell-gateway.selectorLabels" -}}
app.kubernetes.io/name: space-openshell-gateway
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "space-openshell-gateway.socketPath" -}}
{{- printf "%s/%s" (trimSuffix "/" .Values.socket.directory) .Values.socket.name -}}
{{- end -}}

{{/*
Rejects values that would start an unusable or silently insecure pair.
*/}}
{{- define "space-openshell-gateway.validate" -}}
{{- $db := .Values.gateway.database -}}
{{- $state := .Values.gateway.state -}}
{{- if and (not $state.allowEphemeral) (not $db.existingSecret.name) (not (regexMatch "^postgres(ql)?://" $db.url)) -}}
{{- if or (not $state.existingClaim) (not (hasPrefix "sqlite:/var/openshell/" $db.url)) -}}
{{- fail "gateway requires durable storage: set gateway.state.existingClaim for SQLite under /var/openshell, or configure an external database; gateway.state.allowEphemeral is for disposable tests only" -}}
{{- end -}}
{{- end -}}
{{- if not .Values.driver.spaceApiEndpoint -}}
{{- fail "driver.spaceApiEndpoint is required: the SPACE native API base URL" -}}
{{- end -}}
{{- if or (not .Values.driver.spaceApiToken.existingSecret.name) (not .Values.driver.spaceApiToken.existingSecret.key) -}}
{{- fail "driver.spaceApiToken.existingSecret.name and .key are required: the Secret holding the SPACE API token" -}}
{{- end -}}
{{- if not (regexMatch "^[A-Za-z0-9_-]+$" (.Values.gateway.computeDriverName | default "" | toString)) -}}
{{- fail (printf "gateway.computeDriverName %q must be non-empty and contain only letters, digits, '_' and '-'" (.Values.gateway.computeDriverName | default "" | toString)) -}}
{{- end -}}
{{- if has .Values.gateway.computeDriverName (list "vm" "docker" "podman" "kubernetes") -}}
{{- fail (printf "gateway.computeDriverName %q is reserved by a built-in OpenShell driver" .Values.gateway.computeDriverName) -}}
{{- end -}}
{{- if not (regexMatch "^sha256:[0-9a-f]{64}$" (.Values.gateway.image.digest | default "")) -}}
{{- fail "gateway.image.digest is required: the sha256 digest that pins the upstream gateway image" -}}
{{- end -}}
{{- if and (not .Values.gateway.tls.disabled) (not .Values.gateway.tls.secretName) -}}
{{- fail "gateway.tls.secretName is required unless gateway.tls.disabled is true" -}}
{{- end -}}
{{- if and .Values.gateway.tls.disabled .Values.gateway.tls.clientCaSecretName -}}
{{- fail "gateway.tls.clientCaSecretName needs TLS: unset it or set gateway.tls.disabled to false" -}}
{{- end -}}
{{- if and (not .Values.gateway.localPki.generate) (not .Values.gateway.jwt.secretName) -}}
{{- fail "gateway.jwt.secretName is required unless gateway.localPki.generate is true" -}}
{{- end -}}
{{- if and .Values.gateway.localPki.generate .Values.gateway.jwt.secretName -}}
{{- fail "set either gateway.jwt.secretName or gateway.localPki.generate, not both" -}}
{{- end -}}
{{- end -}}
