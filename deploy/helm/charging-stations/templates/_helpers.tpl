{{/* Вспомогательные шаблоны чарта. */}}

{{/* Общие метки ресурсов. Аргумент — корневой контекст. */}}
{{- define "charging.labels" -}}
app.kubernetes.io/name: charging-stations
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}

{{/* Метки селектора. Аргумент — имя компонента.
Селектор намеренно уже общих метк: у pod'а и Service совпадает только
компонент, поэтому полный набор метк можно расширять без пересоздания
неизменяемых полей Deployment/StatefulSet. */}}
{{- define "charging.selectorLabels" -}}
app.kubernetes.io/component: {{ . }}
{{- end -}}

{{/* Полное имя образа приложения. Аргументы: root, app. */}}
{{- define "charging.appImage" -}}
{{- printf "%s/%s:%s" .root.Values.image.registry .app .root.Values.image.tag -}}
{{- end -}}

{{/* Имена общих объектов. */}}
{{- define "charging.secretName" -}}
{{- printf "%s-secrets" .Release.Name -}}
{{- end -}}

{{- define "charging.configMapName" -}}
{{- printf "%s-config" .Release.Name -}}
{{- end -}}
