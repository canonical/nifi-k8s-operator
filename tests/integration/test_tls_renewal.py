# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Integration test for renewing NiFi's certificates, with short-lived certificates."""

import json
import time

import jubilant
import pytest
from conftest import UNIT, temp_model_juju
from tls_helpers import Nifi, charm_context, deploy_nifi_with_tls

import constants

# The charm asks for a new certificate when 90% of its validity has passed.
CA_CONFIG = {"certificate-validity": "5m"}
RENEWAL_TIMEOUT = 10 * 60


@pytest.fixture(scope="module")
def juju(request: pytest.FixtureRequest):
    """Own model for this module, like test_tls.py."""
    yield from temp_model_juju(request)


@pytest.fixture(scope="module")
def nifi(juju: jubilant.Juju, nifi_charm, tmp_path_factory) -> Nifi:
    return deploy_nifi_with_tls(
        juju, nifi_charm, tmp_path_factory.mktemp("tls"), ca_config=CA_CONFIG
    )


def _https_starts(juju: jubilant.Juju) -> int:
    """How many times NiFi has started on HTTPS, from its logs (they roll over hourly)."""
    out = juju.ssh(
        UNIT,
        f"cat {constants.NIFI_LOG_DIR}/nifi-app*.log | grep -c 'Started Server on https'",
        container=constants.CONTAINER_NAME,
    )
    return int(out.strip())


def test_renewal_without_restart(juju: jubilant.Juju, nifi: Nifi, tmp_path):
    """NiFi serves its renewed certificate without a restart, and the charm still gets in."""
    served = nifi.served_certificate()
    starts = _https_starts(juju)

    deadline = time.monotonic() + RENEWAL_TIMEOUT
    while nifi.served_certificate() == served:
        assert time.monotonic() < deadline, "NiFi still serves its first certificate"
        time.sleep(15)

    assert _https_starts(juju) == starts
    juju.wait(
        lambda status: jubilant.all_active(status) and jubilant.all_agents_idle(status),
        delay=15,
        timeout=600,
    )
    # The charm's own certificate is renewed too, and NiFi still sees it as the admin.
    nifi.charm_context = charm_context(juju, nifi.ca_file, tmp_path)
    status, body = nifi.get("/flow/current-user")
    assert status == 200, body
    assert json.loads(body)["identity"] == nifi.charm_identity
