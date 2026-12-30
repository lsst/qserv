#!/bin/bash
# This file is part of qserv.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (https://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

# Generates the "mariadbd --init-file" for a MariaDB instance: the SQL applied with full privileges before
# the server accepts connections. Its only content today is convergence of the instance's credentials to the
# values held in its Kubernetes secret; anything else that must be in place before the first client connects
# belongs here too, which is why the file, the volume and this script are named for the mechanism.
#
# Run as an init container in the czar/worker/repl StatefulSets by the "qserv.mariadbInitContainer" helper;
# this file is the only copy, inlined verbatim into each of them. Everything it needs arrives as environment
# variables (below), so it takes no template substitutions and is deliberately NOT passed through tpl -- it
# stays plain bash that shellcheck and "bash -n" can read.
#
# Why the credential convergence exists: MARIADB_ROOT_PASSWORD reaches the MariaDB containers as env from a
# secretKeyRef, and all three of their probes authenticate with it. Env from a secret is frozen at pod start,
# so editing a secret alone would eventually bring up a container whose probes use the new password against a
# datadir that still holds the old one: the startup probe never passes and liveness kills the container.
# mariadbd runs its --init-file with full privileges after the listening socket is created but before it
# accepts connections, so applying ALTER USER there closes that window completely -- no client, probes
# included, can observe the pre-convergence state -- and needs no knowledge of the previous password. The
# secret is therefore the source of truth for these credentials and the datadir follows it at every server
# start. Rotation is then just: edit the secret, restart the pods.
#
# Note that an error in an init file is close to silent: mariadbd logs a bare "ERROR: nnnn ..." line with no
# [ERROR] tag, skips the REST of the file, and starts anyway. So this script fails closed -- any missing,
# unreadable, empty or unusable secret exits non-zero, failing the init container so the pod never starts,
# which is loud -- and it stages its output and renames it into place, so mariadbd can never be handed a
# partially written file.

set -euo pipefail

# Set by the init container; no defaults, because every one of these is a correctness requirement and a
# wrong guess here writes a plausible-looking init file for the wrong instance.
SECRETS_DIR="${QSERV_DB_SECRETS_DIR:?QSERV_DB_SECRETS_DIR is not set}"
SERVICE_USER="${QSERV_DB_SERVICE_USER:?QSERV_DB_SERVICE_USER is not set}"
SERVICE_PASSWORD_FILE="${QSERV_DB_SERVICE_PASSWORD_FILE:?QSERV_DB_SERVICE_PASSWORD_FILE is not set}"
INIT_FILE="${QSERV_DB_INIT_FILE:?QSERV_DB_INIT_FILE is not set}"

# The one key name that is the same in all three secrets.
ROOT_PASSWORD_FILE="mariadb-root-password"

# To stderr: stdout is captured by the command substitutions below, and a diagnostic swallowed into a
# password would be both lost and dangerous.
log() { echo "[mariadb-init] $*" >&2; }

fail() {
    log "FATAL: $*"
    exit 1
}

# Read one password from the mounted secret. Command substitution strips trailing newlines, so a secret
# written with or without one reads the same. Anything that cannot survive an init file is refused rather
# than mangled: the file is parsed one statement per line, so an embedded line break would truncate a
# statement and silently skip everything after it.
read_password() { # secret-key -> prints the password
    local path="${SECRETS_DIR}/$1" value
    [ -e "${path}" ] || fail "no such secret: $1"
    [ -r "${path}" ] || fail "secret is not readable: $1"
    value="$(cat "${path}")" || fail "could not read secret: $1"
    [ -n "${value}" ] || fail "secret is empty: $1"
    case "${value}" in
    *$'\n'* | *$'\r'*) fail "secret contains a line break, which an init file cannot carry: $1" ;;
    esac
    printf '%s' "${value}"
}

# Quote a password as a MariaDB single-quoted string literal. Backslash first: doing it second would double
# the backslashes this function itself introduces.
sql_literal() { # password -> prints '...'
    local value="$1"
    value="${value//\\/\\\\}"
    value="${value//\'/\'\'}"
    printf "'%s'" "${value}"
}

# The user name is interpolated as a SQL identifier, and it comes from the chart rather than from a secret,
# but check it anyway: this is the one value here that is not quoted as a literal.
[[ ${SERVICE_USER} =~ ^[A-Za-z0-9_]+$ ]] || fail "implausible service user name: ${SERVICE_USER}"

# Separate assignments, not nested substitutions: the exit status of "x=$(f "$(g)")" is f's, so a failure in
# g would be masked and "set -e" would not fire.
root_password="$(read_password "${ROOT_PASSWORD_FILE}")"
service_password="$(read_password "${SERVICE_PASSWORD_FILE}")"
root_literal="$(sql_literal "${root_password}")"
service_literal="$(sql_literal "${service_password}")"

umask 077
mkdir -p "$(dirname "${INIT_FILE}")"

# One statement per line, because that is how an init file is parsed. Root first: it is the credential the
# probes authenticate with, so even a file that somehow stopped part-way leaves the instance reachable.
# Both host rows are covered -- '@localhost' and '@%' are all the MariaDB image and the schema migrations
# ever create -- and they are hardcoded rather than read from mysql.global_priv because this runs before any
# server is up to ask. ALTER USER IF EXISTS makes an absent row a no-op, which is what keeps this correct on
# a freshly initialized datadir, where the service user does not exist until smig has created it; creating
# users and granting them privileges stays with smig, this converges passwords only.
tmp_file="${INIT_FILE}.tmp"
{
    printf "ALTER USER IF EXISTS 'root'@'localhost' IDENTIFIED BY %s;\n" "${root_literal}"
    printf "ALTER USER IF EXISTS 'root'@'%%' IDENTIFIED BY %s;\n" "${root_literal}"
    printf "ALTER USER IF EXISTS '%s'@'localhost' IDENTIFIED BY %s;\n" "${SERVICE_USER}" "${service_literal}"
    printf "ALTER USER IF EXISTS '%s'@'%%' IDENTIFIED BY %s;\n" "${SERVICE_USER}" "${service_literal}"
} >"${tmp_file}" || fail "could not write ${tmp_file}"

# 0440, not 0400: this is written by the init container and read by mariadbd in another container of the
# same pod. They share a uid today (the StatefulSets' securityContext pins runAsUser/runAsGroup to 1000), so
# either mode works, but group-readable keeps it working if that ever becomes two uids in one group, and
# mariadbd aborts outright on an init file it cannot read. Still never world-readable.
chmod 0440 "${tmp_file}"
mv -f "${tmp_file}" "${INIT_FILE}"

log "wrote ${INIT_FILE}: root and ${SERVICE_USER}, at '@localhost' and '@%'"
