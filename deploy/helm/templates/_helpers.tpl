{{/*
Expand the name of the chart.
*/}}
{{- define "qserv.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "qserv.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "qserv.labels" -}}
helm.sh/chart: {{ include "qserv.chart" . }}
{{ include "qserv.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.Version | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "qserv.selectorLabels" -}}
app.kubernetes.io/name: {{ include "qserv.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Validate the deployment mode, failing the render on a typo rather than silently falling through to "full"
(which would start the whole system when the operator asked for a database-only or upgrade deployment).
*/}}
{{- define "qserv.mode" -}}
{{- $m := .Values.mode | default "full" -}}
{{- if not (has $m (list "full" "db-only" "mariadb-upgrade")) -}}
{{- fail (printf "invalid mode %q: expected one of full, db-only, mariadb-upgrade" $m) -}}
{{- end -}}
{{- $m -}}
{{- end }}

{{/*
Mode flags. Both "db-only" and "mariadb-upgrade" run the MariaDB containers alone, with every Qserv container
gated off; "mariadb-upgrade" additionally replaces the MariaDB container command with the upgrade script
below.
*/}}
{{- define "qserv.enable" -}}
{{- $m := include "qserv.mode" . -}}
{{- if or (eq $m "db-only") (eq $m "mariadb-upgrade") -}}
czar: false
worker: false
registry: false
replication: false
{{- else -}} {{/* full */}}
czar: true
worker: true
registry: true
replication: true
{{- end -}}
{{- end }}

{{/*
True (a non-empty string) when running in "mariadb-upgrade" mode.
*/}}
{{- define "qserv.mariadbUpgrade" -}}
{{- if eq (include "qserv.mode" .) "mariadb-upgrade" -}}true{{- end -}}
{{- end }}

{{/*
The MariaDB container command used in "mariadb-upgrade" mode: ../files/mariadb-upgrade.sh, inlined verbatim
into the czar/worker/repl StatefulSets. See that file for what it does and why. It takes no template
substitutions -- .Values.mariadbUpgrade.force reaches it as the QSERV_MARIADB_UPGRADE_FORCE environment
variable, set alongside MARIADB_ROOT_PASSWORD in each StatefulSet -- so it is plain bash that shellcheck and
"bash -n" can read, and it is deliberately NOT passed through tpl.
*/}}
{{- define "qserv.mariadbUpgradeScript" -}}
{{- .Files.Get "files/mariadb-upgrade.sh" | trimSuffix "\n" -}}
{{- end }}

{{/*
The extra MariaDB container environment needed in "mariadb-upgrade" mode. Rendered as list items, to be
appended to the container's existing env.
*/}}
{{- define "qserv.mariadbUpgradeEnv" -}}
- name: QSERV_MARIADB_UPGRADE_FORCE
  value: {{ (.Values.mariadbUpgrade | default dict).force | default false | quote }}
{{- end }}

{{/*
Path of the mariadbd --init-file generated for a MariaDB instance before it starts. Today it carries
password convergence only (see the generator below), but it is the general hook for any SQL that has to be
applied with full privileges before the server accepts connections, so both it and the volume it lives on
are named for the mechanism rather than for that one use.

Defined once here because the path is named in three places that must agree: the init container that writes
it, the MariaDB container argument that reads it, and -- as QSERV_DB_INIT_FILE -- the "mariadb-upgrade" mode
script, which bypasses the image entrypoint and so starts its own mariadbd. It lives on the "mariadb-init"
volume, an emptyDir with medium: Memory, because it carries plaintext passwords and should never reach a
disk.
*/}}
{{- define "qserv.mariadbInitFile" -}}
/mariadb-init/init.sql
{{- end }}

{{/*
The init-file generator: ../files/mariadb-init.sh, inlined verbatim into the czar/worker/repl StatefulSets
by the init container below. See that file for what it generates and why. Like the upgrade script above it
takes no template substitutions -- everything reaches it as environment variables, set by the init
container -- so it is plain bash that shellcheck and "bash -n" can read, and it is deliberately NOT passed
through tpl.
*/}}
{{- define "qserv.mariadbInitScript" -}}
{{- .Files.Get "files/mariadb-init.sh" | trimSuffix "\n" -}}
{{- end }}

{{/*
The init container that writes the file above, rendered as a list item. It runs in every mode: the
invariant is that no mariadbd ever starts without its init file, and so -- for as long as that file's only
content is password convergence -- without converging its credentials first.

Takes a dict, because the generator differs per component only in which secret it reads and which service
user that secret carries:

  ctx          - the root context
  secretVolume - name of the pod volume holding this component's secret, which every one of the three
                 StatefulSets already declares, so no new secret volume is needed anywhere
  serviceUser  - qsmaster (czar, worker) or qsreplica (repl)
  serviceKey   - the key in that secret holding serviceUser's password

The MariaDB image is reused here rather than the Qserv one: this needs nothing but bash, and reusing it
means no additional image to pull before the pod can start.
*/}}
{{- define "qserv.mariadbInitContainer" -}}
- name: mariadb-init
  image: {{ .ctx.Values.mariadbImageName | quote }}
  imagePullPolicy: {{ .ctx.Values.mariadbImagePullPolicy | quote }}
  env:
    - name: QSERV_DB_SECRETS_DIR
      value: /secrets
    - name: QSERV_DB_SERVICE_USER
      value: {{ .serviceUser | quote }}
    - name: QSERV_DB_SERVICE_PASSWORD_FILE
      value: {{ .serviceKey | quote }}
    - name: QSERV_DB_INIT_FILE
      value: {{ include "qserv.mariadbInitFile" .ctx | quote }}
  command: ["bash", "-c"]
  args:
    - |
      {{- include "qserv.mariadbInitScript" .ctx | nindent 6 }}
  volumeMounts:
    - name: mariadb-init
      mountPath: /mariadb-init
    - name: {{ .secretVolume }}
      mountPath: /secrets
      readOnly: true
{{- end }}

{{/*
The pod volume the init container writes to and the MariaDB container reads, rendered as a list item.
*/}}
{{- define "qserv.mariadbInitVolume" -}}
- name: mariadb-init
  emptyDir:
    medium: Memory
    sizeLimit: 1Mi
{{- end }}
