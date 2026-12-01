# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Integration tests for serving NiFi over HTTPS with the `certificates` relation."""

import dataclasses
import http.client
import json
import socket
import ssl
import sys
import time
import urllib.request

import jubilant
import lightkube
import pytest
from conftest import APP_NAME, NIFI_IMAGE, UNIT, make_sensitive_key
from helpers import replace_pod

import constants

MODEL_CONFIG = {"update-status-hook-interval": "10s"}

CA_APP = "self-signed-certificates"
CA_CHANNEL = "1/stable"

TRAEFIK = "traefik-k8s"
TRAEFIK_CHANNEL = "latest/stable"
# Traefik publishes its URL before the route itself is live.
ROUTE_READY_TIMEOUT = 300

# Where the charm keeps its client certificate, in the charm container.
CLIENT_TLS_DIR = f"/var/lib/juju/agents/unit-{APP_NAME}-0/{constants.CLIENT_TLS_DIR_NAME}"


@pytest.fixture(scope="module")
def juju(request: pytest.FixtureRequest):
    """Own model for this module, like test_ingress.py: it deploys the same application."""
    with jubilant.temp_model(config=MODEL_CONFIG) as j:
        j.wait_timeout = 20 * 60
        yield j

        if request.session.testsfailed:
            time.sleep(0.5)
            print(j.debug_log(limit=1000), end="", file=sys.stderr)


@dataclasses.dataclass
class Nifi:
    """How to reach this unit's NiFi over HTTPS from the test runner."""

    address: str
    fqdn: str
    context: ssl.SSLContext
    charm_context: ssl.SSLContext
    charm_identity: str

    def get(self, path: str, *, as_charm: bool = True) -> tuple[int, str]:
        """GET a NiFi API path, with or without the charm's client certificate."""
        return self.request("GET", path, as_charm=as_charm)

    def request(
        self, method: str, path: str, body: dict | None = None, *, as_charm: bool = True
    ) -> tuple[int, str]:
        """Call a NiFi API path, with or without the charm's client certificate.

        NiFi's certificate names the pod FQDN, which the runner can't resolve, so
        connect to the pod address and check the certificate against the FQDN.
        """
        context = self.charm_context if as_charm else self.context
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


def _wait_for_https(juju: jubilant.Juju) -> str:
    """Wait until NiFi accepts connections on its HTTPS port, then for the charm to settle.

    Right after a change the status is often still the old active one, so the
    port comes first. Active afterwards means the charm's own HTTPS calls work
    too. Returns the unit address.
    """
    deadline = time.monotonic() + 900
    while True:
        address = juju.status().apps[APP_NAME].units[UNIT].address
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


def _file(juju: jubilant.Juju, name: str, tmp_path_factory) -> str:
    """Copy one of the charm's client TLS files to the runner and return its path."""
    path = tmp_path_factory.mktemp("tls") / name
    path.write_text(juju.ssh(UNIT, f"cat {CLIENT_TLS_DIR}/{name}"))
    return str(path)


@pytest.fixture(scope="module")
def nifi(juju: jubilant.Juju, nifi_charm, tmp_path_factory) -> Nifi:
    """Deploy NiFi on HTTP, then relate a CA so it switches to HTTPS."""
    juju.deploy(nifi_charm, app=APP_NAME, resources={"nifi-image": NIFI_IMAGE})
    juju.deploy(CA_APP, channel=CA_CHANNEL)
    secret_uri = juju.add_secret(
        "nifi-sensitive-key", {constants.SENSITIVE_PROPS_KEY_FIELD: make_sensitive_key()}
    )
    juju.grant_secret("nifi-sensitive-key", APP_NAME)
    juju.config(APP_NAME, {constants.SENSITIVE_PROPS_KEY_CONFIG: secret_uri})
    juju.wait(jubilant.all_active, delay=15, timeout=900)

    juju.integrate(f"{APP_NAME}:{constants.CERTIFICATES_RELATION}", f"{CA_APP}:certificates")
    address = _wait_for_https(juju)

    ca = _file(juju, "ca.pem", tmp_path_factory)
    context = ssl.create_default_context(cafile=ca)
    charm_context = ssl.create_default_context(cafile=ca)
    charm_context.load_cert_chain(
        _file(juju, "cert.pem", tmp_path_factory), _file(juju, "key.pem", tmp_path_factory)
    )
    return Nifi(
        address=address,
        fqdn=f"{APP_NAME}-0.{APP_NAME}-endpoints.{juju.model}.svc.cluster.local",
        context=context,
        charm_context=charm_context,
        charm_identity=f"CN=charm.{APP_NAME}.{juju.model}.svc.cluster.local",
    )


def test_charm_calls_nifi_as_its_admin(nifi: Nifi):
    """NiFi verifies with the CA, and maps the charm's certificate to the seeded admin."""
    status, body = nifi.get("/flow/current-user")
    assert status == 200, body
    assert json.loads(body)["identity"] == nifi.charm_identity


def test_anonymous_has_no_access(nifi: Nifi):
    """Without a client certificate NiFi treats the caller as anonymous and refuses it."""
    status, _ = nifi.get("/controller/registry-clients", as_charm=False)
    assert status == 401


def test_http_port_is_closed(nifi: Nifi):
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection((nifi.address, constants.NIFI_PORT), timeout=5).close()


def test_traefik_reaches_nifi_over_https(juju: jubilant.Juju, nifi: Nifi):
    """Traefik calls NiFi over HTTPS once it trusts the CA that signed NiFi's certificate.

    current-user answers anyone (anonymous included), so a 200 shows the HTTPS hop
    works; Traefik answers 5xx itself if it can't verify NiFi.
    """
    juju.deploy(TRAEFIK, channel=TRAEFIK_CHANNEL, trust=True)
    juju.integrate(f"{APP_NAME}:{constants.INGRESS_RELATION}", f"{TRAEFIK}:ingress")
    juju.integrate(f"{TRAEFIK}:receive-ca-cert", f"{CA_APP}:send-ca-cert")
    juju.wait(
        lambda status: jubilant.all_active(status) and jubilant.all_agents_idle(status),
        delay=15,
        timeout=900,
    )
    task = juju.run(f"{TRAEFIK}/0", "show-proxied-endpoints")
    url = json.loads(task.results["proxied-endpoints"])[APP_NAME]["url"].rstrip("/")

    deadline = time.monotonic() + ROUTE_READY_TIMEOUT
    while True:
        try:
            with urllib.request.urlopen(f"{url}/nifi-api/flow/current-user", timeout=30) as resp:  # noqa: S310 (http ingress URL)
                body = resp.read().decode()
                break
        except OSError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(5)
    assert json.loads(body)["identity"] == "anonymous"


def test_https_and_users_survive_pod_replacement(juju: jubilant.Juju, nifi: Nifi):
    """The new pod comes back on HTTPS, with NiFi's users still on the volume.

    A user is added first: seeded users alone would come back even if the users
    file were lost, since NiFi seeds them again into an empty file.
    """
    status, body = nifi.request(
        "POST",
        "/tenants/users",
        {"revision": {"version": 0}, "component": {"identity": "CN=survives-pod-replacement"}},
    )
    assert status == 201, body

    replace_pod(lightkube.Client(), f"{APP_NAME}-0", juju.model)
    nifi.address = _wait_for_https(juju)
    status, body = nifi.get("/tenants/users")
    assert status == 200, body
    identities = {u["component"]["identity"] for u in json.loads(body)["users"]}
    assert {nifi.charm_identity, "CN=survives-pod-replacement"} <= identities


def test_removing_the_relation_keeps_https_and_blocks(juju: jubilant.Juju, nifi: Nifi):
    juju.remove_relation(f"{APP_NAME}:{constants.CERTIFICATES_RELATION}", CA_APP)
    juju.wait(
        lambda status: (
            jubilant.all_blocked(status, APP_NAME)
            and status.apps[APP_NAME].units[UNIT].workload_status.message
            == constants.MSG_TLS_CANNOT_DISABLE
        ),
        delay=15,
        timeout=600,
    )
    status, body = nifi.get("/flow/current-user")
    assert status == 200, body
