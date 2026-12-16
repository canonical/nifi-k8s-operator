# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Constants for the NiFi K8s charm."""

CONTAINER_NAME = "nifi"
SERVICE_NAME = "nifi"
READY_CHECK_NAME = "nifi-ready"

# The Canonical NiFi rock runs the workload as the shared non-root user
# _daemon_ (uid/gid 584792), which owns /opt/nifi and the /var/lib/nifi repositories.
WORKLOAD_USER = "_daemon_"
WORKLOAD_GROUP = "_daemon_"

# The rock installs NiFi directly at /opt/nifi (no nifi-current symlink).
NIFI_HOME = "/opt/nifi"
NIFI_PROPERTIES_PATH = f"{NIFI_HOME}/conf/nifi.properties"
STATE_MANAGEMENT_XML_PATH = f"{NIFI_HOME}/conf/state-management.xml"
AUTHORIZERS_XML_PATH = f"{NIFI_HOME}/conf/authorizers.xml"

# TLS files for NiFi. They're written into the container's own filesystem, not a
# volume, so a pod restart removes them; reconcile writes them again from the
# library's secrets. Writing them never restarts NiFi.
TLS_DIR = f"{NIFI_HOME}/conf/tls"
TLS_CERT_PATH = f"{TLS_DIR}/cert.pem"
TLS_KEY_PATH = f"{TLS_DIR}/key.pem"
TLS_CA_PATH = f"{TLS_DIR}/ca.pem"

# The charm's own client certificate stays in the charm container, never in
# the workload. The directory is next to the charm code, under the unit's agent dir.
CLIENT_TLS_DIR_NAME = "nifi-client-tls"
# App secret whose existence records that NiFi is switched to HTTPS.
TLS_ENABLED_SECRET_LABEL = "tls-enabled"
# Records which certificates relation the TLS files were written from.
TLS_RELATION_ID_FILE = "relation-id"

# X.509 limit on a certificate's common name (RFC 5280, ub-common-name).
TLS_COMMON_NAME_MAX_LENGTH = 64

NIFI_HTTP_HOST = "0.0.0.0"
NIFI_PORT = 8080
NIFI_HTTPS_PORT = 8443
# Seconds between NiFi's checks for changed certificate files.
TLS_RELOAD_INTERVAL = 10
# Seconds NiFi gets to reload changed certificate files: two of its checks.
TLS_RELOAD_WAIT = 2 * TLS_RELOAD_INTERVAL

# Juju storage mount paths (defined in charmcraft.yaml). Absolute /var/lib/nifi
# paths, matching the rock's default repository locations, so the storage mounts
# line up without overriding any NiFi properties.
DATA_DIR = "/var/lib/nifi/data"
CONTENT_REPO_DIR = "/var/lib/nifi/content_repository"
PROVENANCE_REPO_DIR = "/var/lib/nifi/provenance_repository"

# NiFi's users and policies, on the nifi-data volume so they survive pod restarts.
# NiFi seeds the charm identity as first admin only while they're empty, and
# never resets them.
USERS_XML_PATH = f"{DATA_DIR}/conf/users.xml"
AUTHORIZATIONS_XML_PATH = f"{DATA_DIR}/conf/authorizations.xml"

# The rock installs openjdk-21-jre-headless via stage-packages, which does not
# register the /usr/bin/java alternative, so nifi.sh cannot find Java on PATH.
# JAVA_HOME must be set in the Pebble service environment or NiFi exits at start.
JAVA_HOME = "/usr/lib/jvm/java-21-openjdk-amd64"

# NiFi log directory. The rock pre-creates /var/log/nifi (owned _daemon_:_daemon_)
# and it is not a Juju storage mount, so the workload can write to it directly.
# bin/nifi-env.sh only honours NIFI_LOG_DIR when NIFI_OVERRIDE_NIFIENV is "true";
# without that flag it silently falls back to $NIFI_HOME/logs.
NIFI_LOG_DIR = "/var/log/nifi"

# Pebble waits this long after SIGTERM before SIGKILL. `nifi.sh run` execs the NiFi
# JVM directly, so bootstrap.conf's graceful.shutdown.seconds does not apply; the
# JVM's shutdown hook gives processors nifi.flowcontroller.graceful.shutdown.period
# (10 sec, set in nifi.properties.j2) and then closes the repositories. Pebble's
# 5s default would SIGKILL NiFi mid-shutdown on every restart. Kept below Juju's
# 30s pod terminationGracePeriodSeconds so a pod deletion also shuts down cleanly.
NIFI_KILL_DELAY = "25s"

# Juju config & secret schema
SENSITIVE_PROPS_KEY_CONFIG = "sensitive-props-key"
SENSITIVE_PROPS_KEY_FIELD = "sensitive-props-key"
SENSITIVE_PROPS_KEY_MIN_LENGTH = 12
OIDC_ADMIN_GROUP_CONFIG = "oidc-admin-group"

# Unit status messages
MSG_PEBBLE_NOT_READY = "Cannot connect to workload container"
MSG_NIFI_STARTING = "NiFi is starting"
MSG_SERVICE_START_FAILED = "Failed to (re)start NiFi service"
MSG_CONFIG_WRITE_FAILED = "Failed to write NiFi configuration"
MSG_TLS_WAITING = "Waiting for TLS certificates"
MSG_TLS_DENIED = "TLS certificate request denied: {reason}"
MSG_TLS_WRITE_FAILED = "Failed to write TLS certificate files"
MSG_TLS_READ_FAILED = "Failed to read TLS certificate from workload; will retry"
MSG_TLS_CANNOT_DISABLE = "TLS can't be disabled once enabled; relate a TLS provider"
MSG_TLS_NO_CLIENT_AUTH = "TLS {which} certificate does not allow client authentication"
MSG_TLS_INVALID_CERTIFICATE = "TLS provider sent a certificate that can't be read"
MSG_TLS_SUBJECT_CHANGED = (
    "TLS provider changed the charm certificate's subject; use a provider that keeps it"
)
MSG_TLS_NAME_TOO_LONG = (
    "Application name too long for a TLS certificate; redeploy with a shorter name"
)
MSG_GIT_REGISTRY_NOT_READY = "Waiting for git-registry relation data"
MSG_INGRESS_NOT_READY = "Waiting for ingress URL"
MSG_GIT_REGISTRY_API_ERROR = "Failed to configure NiFi flow registry client"
MSG_NIFI_API_AUTH_FAILED = "Cannot authenticate to NiFi API"
MSG_NIFI_API_ERROR = "NiFi API call failed; see juju debug-log"
MSG_GIT_REGISTRY_SSH_UNSUPPORTED = (
    "NiFi flow registry does not support SSH auth; "
    "reconfigure git-integrator with credentials (personal access token)"
)
MSG_OAUTH_REQUIRES_TLS = "oauth relation requires HTTPS; relate a TLS provider"
MSG_OAUTH_REQUIRES_INGRESS = "oauth relation requires ingress (OIDC callback URL)"
MSG_OAUTH_REQUIRES_HTTPS_INGRESS = (
    "oauth relation requires an HTTPS ingress URL; enable TLS on the ingress provider"
)
MSG_OAUTH_INVALID_CLIENT_CONFIG = "Invalid OAuth client config; see juju debug-log"
MSG_OAUTH_INVALID_PROVIDER_DATA = "Cannot read the OAuth provider data; see juju debug-log"
MSG_OAUTH_WAITING_CLIENT = "Waiting for OAuth client registration"

# Relation names
CERTIFICATES_RELATION = "certificates"
GIT_REGISTRY_RELATION = "git-registry"
INGRESS_RELATION = "ingress"
OAUTH_RELATION = "oauth"
RECEIVE_CA_CERT_RELATION = "receive-ca-cert"

# OIDC single sign-on (nifi.properties)
OIDC_IDENTIFYING_CLAIM = "email"
OIDC_FALLBACK_IDENTIFYING_CLAIM = "sub"
OIDC_DEFAULT_GROUPS_CLAIM = "groups"
# NiFi requests openid and email itself; offline_access gets a refresh token.
OIDC_ADDITIONAL_SCOPES = "offline_access"
# What NiFi trusts for its calls to the identity provider: NIFI is ca.pem (NiFi's
# truststore, where CAs from receive-ca-cert land), JDK is the JVM's public CAs.
OIDC_TRUSTSTORE_NIFI = "NIFI"
OIDC_TRUSTSTORE_JDK = "JDK"
OIDC_TOKEN_REFRESH_WINDOW = 60  # seconds
OIDC_CONNECT_TIMEOUT = 5  # seconds
OIDC_READ_TIMEOUT = 5  # seconds

# OAuth client registration over the oauth relation. The scope is ours, never the
# provider's databag scope, which lists what it supports (airflow-coordinator-k8s#80).
# It must cover what NiFi requests: openid, email and the additional scopes.
OAUTH_SCOPE = f"openid email {OIDC_ADDITIONAL_SCOPES}"
OAUTH_GRANT_TYPES = ("authorization_code", "refresh_token")
OAUTH_TOKEN_ENDPOINT_AUTH_METHOD = "client_secret_basic"
# Relative to NiFi's root, so after the ingress context path.
OIDC_CALLBACK_PATH = "/nifi-api/access/oidc/callback"

# NiFi flow registry client
FLOW_REGISTRY_CLIENT_NAME = "juju-git-registry"

MSG_SENSITIVE_KEY_MISSING = (
    f"Missing required config '{SENSITIVE_PROPS_KEY_CONFIG}' (Juju user secret)"
)
MSG_SENSITIVE_KEY_INVALID = (
    f"Cannot read '{SENSITIVE_PROPS_KEY_CONFIG}' secret; "
    f"ensure it exists, is granted to the application, "
    f"and exposes field '{SENSITIVE_PROPS_KEY_FIELD}'"
)
MSG_SENSITIVE_KEY_TOO_SHORT = (
    f"'{SENSITIVE_PROPS_KEY_CONFIG}' must be at least "
    f"{SENSITIVE_PROPS_KEY_MIN_LENGTH} characters long"
)
MSG_PROPERTY_READ_ERROR = "Failed to read nifi.properties from workload; will retry"
MSG_KEY_ROTATION_FAILED = "Failed to rotate nifi.sensitive.props.key"
