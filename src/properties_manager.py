# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""NiFi configuration file renderer and property manager."""

import logging
from dataclasses import dataclass, field

import ops
from jinja2 import Environment, FileSystemLoader, TemplateError

import constants

logger = logging.getLogger(__name__)

_TEMPLATES_DIR = "src/templates"


@dataclass(frozen=True)
class OidcSettings:
    """The identity provider's client registration, for NiFi's OIDC login."""

    discovery_url: str
    client_id: str
    client_secret: str = field(repr=False)
    # The provider's name for the groups claim; empty means the default.
    groups_claim: str = ""
    # NIFI for an IdP whose CA is in ca.pem, JDK for one signed by a public CA.
    truststore_strategy: str = constants.OIDC_TRUSTSTORE_NIFI

    @property
    def complete(self) -> bool:
        """Whether NiFi has all it needs to start with OIDC login."""
        return all(v.strip() for v in (self.discovery_url, self.client_id, self.client_secret))


def _java_property_value(value: str) -> str:
    """Escape a value so Java's Properties.load reads it back unchanged, on one line."""
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace("\r", "\\r")


class NifiPropertiesManager:
    """Manages NiFi configuration files: renders from templates and reads from workload."""

    def __init__(self, templates_dir: str = _TEMPLATES_DIR):
        self._env = Environment(
            loader=FileSystemLoader(str(templates_dir)),
            autoescape=False,
            # Drop the line break after each {% %} tag, so the HTTP render stays
            # byte for byte what it was before the HTTPS block existed.
            trim_blocks=True,
        )
        self._env.filters["java_property"] = _java_property_value

    def render_nifi_properties(
        self,
        sensitive_props_key: str,
        proxy_host: str = "",
        proxy_context_path: str = "",
        https_host: str = "",
        oidc: OidcSettings | None = None,
    ) -> str:
        """Render nifi.properties from the Jinja2 template.

        Args:
            sensitive_props_key: Value for nifi.sensitive.props.key, sourced from
                the Juju user secret bound to the `sensitive-props-key` config.
            proxy_host: Value for nifi.web.proxy.host, derived from the ingress URL.
            proxy_context_path: Value for nifi.web.proxy.context.path, derived from
                the ingress URL. Empty for host-based routing.
            https_host: The pod FQDN, the name on the server certificate. When
                set, NiFi serves HTTPS on it only (with the TLS files, identity
                mapping and managed authorizer); when empty, HTTP as today.
            oidc: The identity provider's client registration. Rendered over
                HTTPS only, and only when complete; anonymous access is turned
                off exactly when it is rendered.
        """
        if not (https_host and oidc and oidc.complete):
            oidc = None
        context = {
            "data_dir": constants.DATA_DIR,
            "content_repo_dir": constants.CONTENT_REPO_DIR,
            "provenance_repo_dir": constants.PROVENANCE_REPO_DIR,
            "http_host": constants.NIFI_HTTP_HOST,
            "http_port": constants.NIFI_PORT,
            "sensitive_props_key": sensitive_props_key,
            "state_management_xml_path": constants.STATE_MANAGEMENT_XML_PATH,
            "proxy_host": proxy_host,
            "proxy_context_path": proxy_context_path,
            "https_host": https_host,
            "https_port": constants.NIFI_HTTPS_PORT,
            "tls_cert_path": constants.TLS_CERT_PATH,
            "tls_key_path": constants.TLS_KEY_PATH,
            "tls_ca_path": constants.TLS_CA_PATH,
            "tls_reload_interval": constants.TLS_RELOAD_INTERVAL,
            "authorizers_xml_path": constants.AUTHORIZERS_XML_PATH,
            "allow_anonymous": oidc is None,
            "oidc": oidc,
            "oidc_groups_claim": (oidc and oidc.groups_claim)
            or constants.OIDC_DEFAULT_GROUPS_CLAIM,
            "oidc_identifying_claim": constants.OIDC_IDENTIFYING_CLAIM,
            "oidc_fallback_identifying_claim": constants.OIDC_FALLBACK_IDENTIFYING_CLAIM,
            "oidc_additional_scopes": constants.OIDC_ADDITIONAL_SCOPES,
            "oidc_token_refresh_window": constants.OIDC_TOKEN_REFRESH_WINDOW,
            "oidc_connect_timeout": constants.OIDC_CONNECT_TIMEOUT,
            "oidc_read_timeout": constants.OIDC_READ_TIMEOUT,
        }
        try:
            return self._env.get_template("nifi.properties.j2").render(**context)
        except TemplateError as e:
            raise RuntimeError(f"Failed to render nifi.properties: {e}") from e

    def render_state_management_xml(self) -> str:
        """Render state-management.xml from the Jinja2 template."""
        try:
            return self._env.get_template("state-management.xml.j2").render(
                data_dir=constants.DATA_DIR
            )
        except TemplateError as e:
            raise RuntimeError(f"Failed to render state-management.xml: {e}") from e

    def render_authorizers_xml(self, charm_identity: str) -> str:
        """Render authorizers.xml, seeding `charm_identity` as NiFi's first admin."""
        try:
            return self._env.get_template("authorizers.xml.j2").render(
                charm_identity=charm_identity,
                users_xml_path=constants.USERS_XML_PATH,
                authorizations_xml_path=constants.AUTHORIZATIONS_XML_PATH,
            )
        except TemplateError as e:
            raise RuntimeError(f"Failed to render authorizers.xml: {e}") from e

    @staticmethod
    def get_nifi_property(container, property_name: str) -> str | None:
        """Read a single property value from the on-disk nifi.properties file.

        Returns None if the file does not exist or the property is not found.
        Raises ops.pebble.Error if the file exists but cannot be read.
        """
        if not container.exists(constants.NIFI_PROPERTIES_PATH):
            return None

        try:
            content = container.pull(constants.NIFI_PROPERTIES_PATH).read()
        except ops.pebble.Error:
            logger.exception("Failed to read %s from nifi.properties", property_name)
            raise

        prefix = f"{property_name}="
        for line in content.splitlines():
            if line.startswith(prefix):
                return line.split("=", 1)[1]
        return None
