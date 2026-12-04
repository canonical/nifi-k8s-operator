# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Shared pieces for the integration tests that run NiFi over HTTPS."""

import dataclasses
import http.client
import json
import pathlib
import socket
import ssl
import time

import jubilant
from conftest import APP_NAME, NIFI_IMAGE, UNIT, make_sensitive_key

import constants

CA_APP = "self-signed-certificates"
CA_CHANNEL = "1/stable"

# Where the charm keeps its client certificate, in the charm container.
CLIENT_TLS_DIR = f"/var/lib/juju/agents/unit-{APP_NAME}-0/{constants.CLIENT_TLS_DIR_NAME}"


def unit_fqdn(model: str, number: int = 0) -> str:
    """The name on a unit's NiFi certificate."""
    return f"{APP_NAME}-{number}.{APP_NAME}-endpoints.{model}.svc.cluster.local"


@dataclasses.dataclass
class Nifi:
    """How to reach this unit's NiFi over HTTPS from the test runner."""

    address: str
    fqdn: str
    ca_file: str
    context: ssl.SSLContext
    charm_context: ssl.SSLContext
    charm_identity: str

    def get(self, path: str, *, as_charm: bool = True) -> tuple[int, str]:
        """GET a NiFi API path, with or without the charm's client certificate."""
        return self.request("GET", path, as_charm=as_charm)

    def request(
        self,
        method: str,
        path: str,
        body: dict | None = None,
        *,
        as_charm: bool = True,
        context: ssl.SSLContext | None = None,
    ) -> tuple[int, str]:
        """Call a NiFi API path, with or without the charm's client certificate.

        NiFi's certificate names the pod FQDN, which the runner can't resolve, so
        connect to the pod address and check the certificate against the FQDN.
        """
        context = context or (self.charm_context if as_charm else self.context)
        with socket.create_connection(
            (self.address, constants.NIFI_HTTPS_PORT), timeout=30
        ) as raw:
            with context.wrap_socket(raw, server_hostname=self.fqdn) as tls:
                conn = http.client.HTTPConnection(self.fqdn, timeout=30)
                conn.sock = tls
                conn.request(
                    method,
                    f"/nifi-api{path}",
                    body=json.dumps(body) if body is not None else None,
                    headers={"Content-Type": "application/json"},
                )
                response = conn.getresponse()
                return response.status, response.read().decode()

    def served_certificate(self) -> bytes:
        """The certificate NiFi presents, in DER."""
        with socket.create_connection(
            (self.address, constants.NIFI_HTTPS_PORT), timeout=30
        ) as raw:
            with self.context.wrap_socket(raw, server_hostname=self.fqdn) as tls:
                return tls.getpeercert(binary_form=True)


def wait_for_https(juju: jubilant.Juju, unit: str = UNIT) -> str:
    """Wait until NiFi accepts connections on its HTTPS port, then for the charm to settle.

    Right after a change the status is often still the old active one, so the
    port comes first. Active afterwards means the charm's own HTTPS calls work
    too. Returns the unit address.
    """
    deadline = time.monotonic() + 900
    while True:
        # A unit just added may not be listed, or have an address, yet.
        status = juju.status().apps[APP_NAME].units.get(unit)
        address = status.address if status else ""
        try:
            socket.create_connection((address, constants.NIFI_HTTPS_PORT), timeout=5).close()
            break
        except OSError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(5)
    juju.wait(
        lambda status: jubilant.all_active(status) and jubilant.all_agents_idle(status),
        delay=15,
        timeout=900,
    )
    return address


def charm_tls_file(juju: jubilant.Juju, name: str, directory: pathlib.Path) -> str:
    """Copy one of the charm's client TLS files to the runner and return its path."""
    path = directory / name
    path.write_text(juju.ssh(UNIT, f"cat {CLIENT_TLS_DIR}/{name}"))
    return str(path)


def charm_context(juju: jubilant.Juju, ca_file: str, directory: pathlib.Path) -> ssl.SSLContext:
    """A TLS context trusting the CA and presenting the charm's current certificate.

    The certificate and key are read together, so a renewal can't come between them.
    """
    path = directory / "charm.pem"
    path.write_text(juju.ssh(UNIT, f"cat {CLIENT_TLS_DIR}/cert.pem {CLIENT_TLS_DIR}/key.pem"))
    context = ssl.create_default_context(cafile=ca_file)
    context.load_cert_chain(str(path))
    return context


def deploy_nifi_with_tls(
    juju: jubilant.Juju,
    nifi_charm: pathlib.Path,
    directory: pathlib.Path,
    ca_config: dict | None = None,
) -> Nifi:
    """Deploy NiFi on HTTP, then relate a CA so it switches to HTTPS."""
    juju.deploy(nifi_charm, app=APP_NAME, resources={"nifi-image": NIFI_IMAGE})
    juju.deploy(CA_APP, channel=CA_CHANNEL, config=ca_config)
    secret_uri = juju.add_secret(
        "nifi-sensitive-key", {constants.SENSITIVE_PROPS_KEY_FIELD: make_sensitive_key()}
    )
    juju.grant_secret("nifi-sensitive-key", APP_NAME)
    juju.config(APP_NAME, {constants.SENSITIVE_PROPS_KEY_CONFIG: secret_uri})
    juju.wait(jubilant.all_active, delay=15, timeout=900)

    juju.integrate(f"{APP_NAME}:{constants.CERTIFICATES_RELATION}", f"{CA_APP}:certificates")
    address = wait_for_https(juju)
    ca_file = charm_tls_file(juju, "ca.pem", directory)
    return Nifi(
        address=address,
        fqdn=unit_fqdn(juju.model),
        ca_file=ca_file,
        context=ssl.create_default_context(cafile=ca_file),
        charm_context=charm_context(juju, ca_file, directory),
        charm_identity=f"CN=charm.{APP_NAME}.{juju.model}.svc.cluster.local",
    )
