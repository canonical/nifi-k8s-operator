# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Integration tests for serving NiFi over HTTPS with the `certificates` relation."""

import dataclasses
import datetime
import json
import socket
import ssl
import time
import urllib.request

import jubilant
import lightkube
import pytest
from conftest import APP_NAME, UNIT, temp_model_juju
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from helpers import replace_pod
from tls_helpers import CA_APP, CA_CHANNEL, Nifi, deploy_nifi_with_tls, unit_fqdn, wait_for_https

import constants

TRAEFIK = "traefik-k8s"
TRAEFIK_CHANNEL = "latest/stable"
# A second CA, for Traefik's own certificate.
TRAEFIK_CA = "traefik-ca"
# Traefik publishes its URL before the route itself is live.
ROUTE_READY_TIMEOUT = 300

GIT_INTEGRATOR = "git-integrator"
GIT_INTEGRATOR_CHANNEL = "1.0/edge"
# Creating the registry client only needs a readable repository.
GIT_REPOSITORY = {
    "repository_url": "https://github.com/canonical/charmed-nifi-uats.git",
    "tracking_ref": "track/2.10",
}


@pytest.fixture(scope="module")
def juju(request: pytest.FixtureRequest):
    """Own model for this module, like test_ingress.py: it deploys the same application."""
    yield from temp_model_juju(request)


@pytest.fixture(scope="module")
def nifi(juju: jubilant.Juju, nifi_charm, tmp_path_factory) -> Nifi:
    return deploy_nifi_with_tls(juju, nifi_charm, tmp_path_factory.mktemp("tls"))


def _wait_active_idle(juju: jubilant.Juju) -> None:
    juju.wait(
        lambda status: jubilant.all_active(status) and jubilant.all_agents_idle(status),
        delay=15,
        timeout=900,
    )


def _get_through_ingress(url: str, context: ssl.SSLContext | None = None) -> str:
    """GET a URL through Traefik, retrying while the route comes up."""
    deadline = time.monotonic() + ROUTE_READY_TIMEOUT
    while True:
        try:
            with urllib.request.urlopen(url, timeout=30, context=context) as resp:  # noqa: S310 (ingress URL)
                return resp.read().decode()
        except OSError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(5)


def _proxied_url(juju: jubilant.Juju) -> str:
    task = juju.run(f"{TRAEFIK}/0", "show-proxied-endpoints")
    return json.loads(task.results["proxied-endpoints"])[APP_NAME]["url"].rstrip("/")


def test_charm_calls_nifi_as_its_admin(nifi: Nifi):
    """NiFi verifies with the CA, and maps the charm's certificate to the seeded admin."""
    status, body = nifi.get("/flow/current-user")
    assert status == 200, body
    assert json.loads(body)["identity"] == nifi.charm_identity


def test_anonymous_has_no_access(nifi: Nifi):
    """Without a client certificate NiFi treats the caller as anonymous and refuses it."""
    status, _ = nifi.get("/controller/registry-clients", as_charm=False)
    assert status == 401


def test_untrusted_client_certificate_is_refused(nifi: Nifi, tmp_path):
    """A certificate from another CA fails the TLS handshake, even under the charm's name."""
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, nifi.charm_identity[3:])])
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now)
        .not_valid_after(now + datetime.timedelta(days=1))
        .sign(key, hashes.SHA256())
    )
    cert_path, key_path = tmp_path / "cert.pem", tmp_path / "key.pem"
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    context = ssl.create_default_context(cafile=nifi.ca_file)
    context.load_cert_chain(cert_path, key_path)
    # NiFi answers the charm's own certificate, so a failure below is the refusal.
    assert nifi.get("/flow/current-user")[0] == 200
    with pytest.raises(OSError):
        nifi.request("GET", "/flow/current-user", context=context)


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
    _wait_active_idle(juju)

    body = _get_through_ingress(f"{_proxied_url(juju)}/nifi-api/flow/current-user")
    assert json.loads(body)["identity"] == "anonymous"


def test_traefik_with_its_own_ca(juju: jubilant.Juju, nifi: Nifi, tmp_path):
    """Traefik's public certificate can come from another CA than NiFi's."""
    juju.deploy(CA_APP, app=TRAEFIK_CA, channel=CA_CHANNEL)
    juju.integrate(f"{TRAEFIK}:certificates", f"{TRAEFIK_CA}:certificates")
    _wait_active_idle(juju)

    ca = juju.run(f"{TRAEFIK_CA}/0", "get-ca-certificate").results["ca-certificate"]
    (tmp_path / "traefik-ca.pem").write_text(ca)
    context = ssl.create_default_context(cafile=str(tmp_path / "traefik-ca.pem"))
    # Traefik's certificate names its external host; this test only checks who signed it.
    context.check_hostname = False
    url = _proxied_url(juju).replace("http://", "https://", 1)

    body = _get_through_ingress(f"{url}/nifi-api/flow/current-user", context)
    assert json.loads(body)["identity"] == "anonymous"


def test_charm_creates_the_git_registry_client_over_https(juju: jubilant.Juju, nifi: Nifi):
    juju.deploy(GIT_INTEGRATOR, channel=GIT_INTEGRATOR_CHANNEL, config=GIT_REPOSITORY)
    juju.integrate(f"{APP_NAME}:{constants.GIT_REGISTRY_RELATION}", f"{GIT_INTEGRATOR}:git")
    _wait_active_idle(juju)

    status, body = nifi.get("/controller/registry-clients")
    assert status == 200, body
    names = {c["component"]["name"] for c in json.loads(body)["registries"]}
    assert constants.FLOW_REGISTRY_CLIENT_NAME in names

    # The later tests don't need an external repository.
    juju.remove_relation(f"{APP_NAME}:{constants.GIT_REGISTRY_RELATION}", GIT_INTEGRATOR)
    _wait_active_idle(juju)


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
    nifi.address = wait_for_https(juju)
    status, body = nifi.get("/tenants/users")
    assert status == 200, body
    identities = {u["component"]["identity"] for u in json.loads(body)["users"]}
    assert {nifi.charm_identity, "CN=survives-pod-replacement"} <= identities


def test_second_unit_comes_up_on_https(juju: jubilant.Juju, nifi: Nifi):
    """A unit added after the switch reads the marker and starts on HTTPS."""
    juju.add_unit(APP_NAME)
    unit = f"{APP_NAME}/1"
    address = wait_for_https(juju, unit)
    second = dataclasses.replace(nifi, address=address, fqdn=unit_fqdn(juju.model, 1))

    # Both units seed the same charm identity, so the charm's certificate works on either.
    status, body = second.get("/flow/current-user")
    assert status == 200, body
    assert json.loads(body)["identity"] == nifi.charm_identity
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection((address, constants.NIFI_PORT), timeout=5).close()

    juju.remove_unit(APP_NAME, num_units=1)
    juju.wait(lambda status: len(status.apps[APP_NAME].units) == 1, delay=15, timeout=600)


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
