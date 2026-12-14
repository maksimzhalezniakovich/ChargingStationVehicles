{{/* Init-контейнер, ждущий TCP-порт зависимости.
Аргументы: host, port. Возвращает элемент списка initContainers. */}}
{{- define "charging.waitFor" -}}
- name: wait-for-{{ .host }}
  image: busybox:1.37.0
  command:
    - sh
    - -c
    - until nc -z {{ .host }} {{ .port }}; do echo "waiting for {{ .host }}:{{ .port }}"; sleep 3; done
{{- end -}}
