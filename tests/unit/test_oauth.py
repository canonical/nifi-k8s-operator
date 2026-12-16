# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Unit tests for the oauth relation: client registration and statuses."""

from unittest.mock import patch

import ops
import ops.testing
import pytest
from charmlibs.interfaces.tls_certificates import TLSCertificatesRequiresV4
from conftest import _SENSITIVE_KEY_SECRET, make_ingress_relation
from test_tls import CHARM_IDENTITY_CN, MODEL, POD_FQDN, _assigned

import constants

INGRESS_URL = "https://nifi.example.com/test-model-nifi-k8s"
REDIRECT_URI = "https://nifi.example.com:443/test-model-nifi-k8s/nifi-api/access/oidc/callback"
ISSUER = "https://idp.example.com"


def _client_secret(content="s3cret", latest=None) -> ops.testing.Secret:
    return ops.testing.Secret(
        tracked_content={"secret": content}, latest_content={"secret": latest or content}
    )


def _provider_data(secret: ops.testing.Secret | None = None, **extra) -> dict[str, str]:
    """Hydra's data, without `groups` as on latest/stable; with a client once registered."""
    data = {
        "issuer_url": ISSUER,
        "authorization_endpoint": f"{ISSUER}/oauth2/auth",
        "token_endpoint": f"{ISSUER}/oauth2/token",
        "introspection_endpoint": f"{ISSUER}/admin/oauth2/introspect",
        "userinfo_endpoint": f"{ISSUER}/userinfo",
        "jwks_endpoint": f"{ISSUER}/.well-known/jwks.json",
        "scope": "openid profile email phone",
    }
    if secret:
        data |= {"client_id": "nifi-client", "client_secret_id": secret.id}
    return data | extra


def _state(
    container,
    *,
    oauth: ops.testing.Relation | None = None,
    secret: ops.testing.Secret | None = None,
    ingress_url: str | None = INGRESS_URL,
    ingress=True,
    tls=True,
    leader=True,
) -> ops.testing.State:
    """NiFi with TLS issued, an ingress URL and an oauth relation with a registered client.

    `ingress_url=None` relates ingress without a URL yet; `ingress=False` leaves it unrelated.
    """
    secret = secret or _client_secret()
    oauth = oauth or ops.testing.Relation(
        constants.OAUTH_RELATION, remote_app_data=_provider_data(secret)
    )
    relations = {oauth}
    if tls:
        relations.add(ops.testing.Relation(constants.CERTIFICATES_RELATION))
    if ingress:
        relations.add(make_ingress_relation(ingress_url))
    return ops.testing.State(
        containers=[container],
        relations=relations,
        secrets={_SENSITIVE_KEY_SECRET, secret},
        config={constants.SENSITIVE_PROPS_KEY_CONFIG: _SENSITIVE_KEY_SECRET.id},
        model=ops.testing.Model(name=MODEL),
        leader=leader,
    )


def _oauth_relation(state: ops.testing.State) -> ops.testing.RelationBase:
    return next(r for r in state.relations if r.endpoint == constants.OAUTH_RELATION)


@pytest.fixture(autouse=True)
def _environment(tmp_path):
    """TLS issued, the pod's name, NiFi seeing the charm as admin, and a client dir."""
    with (
        patch("charm.socket.getfqdn", return_value=POD_FQDN),
        patch(
            "nifi_rest_client.NifiRestClient.current_identity",
            return_value=f"CN={CHARM_IDENTITY_CN}",
        ),
        patch.object(
            TLSCertificatesRequiresV4,
            "get_assigned_certificate",
            _assigned({POD_FQDN, CHARM_IDENTITY_CN}),
        ),
        patch(
            "charm.NifiK8SOperatorCharm._client_tls_dir",
            return_value=tmp_path / constants.CLIENT_TLS_DIR_NAME,
        ),
    ):
        yield


class TestRegistration:
    @pytest.mark.parametrize(
        "ingress_url, redirect_uri",
        [
            (INGRESS_URL, REDIRECT_URI),
            # Hydra compares byte for byte, and NiFi always sends the port.
            (
                "https://nifi.example.com:8443/",
                "https://nifi.example.com:8443/nifi-api/access/oidc/callback",
            ),
        ],
        ids=["default-port", "explicit-port"],
    )
    def test_leader_registers_the_client(self, context, container, ingress_url, redirect_uri):
        out = context.run(context.on.update_status(), _state(container, ingress_url=ingress_url))
        # A plain string, never a JSON list: providers before oauth 1.2 reject a list.
        assert _oauth_relation(out).local_app_data == {
            "redirect_uri": redirect_uri,
            "scope": "openid email offline_access",
            "grant_types": '["authorization_code", "refresh_token"]',
            "token_endpoint_auth_method": "client_secret_basic",
            "audience": "[]",
        }
        assert out.unit_status == ops.ActiveStatus()

    def test_non_leader_publishes_nothing(self, context, container):
        out = context.run(context.on.update_status(), _state(container, leader=False))
        assert _oauth_relation(out).local_app_data == {}
        assert out.unit_status == ops.ActiveStatus()

    @pytest.mark.parametrize(
        "event",
        ["relation_created", "relation_changed", "relation_broken"],
    )
    def test_oauth_events_reconcile(self, context, container, event):
        """relation-changed and -broken reach reconcile via the library's events."""
        state = _state(container)
        relation = _oauth_relation(state)
        kwargs = {"remote_unit": 0} if event == "relation_changed" else {}
        out = context.run(getattr(context.on, event)(relation, **kwargs), state)
        assert out.unit_status == ops.ActiveStatus()


class TestStatuses:
    @pytest.mark.parametrize(
        "kwargs, status",
        [
            ({"tls": False}, ops.BlockedStatus(constants.MSG_OAUTH_REQUIRES_TLS)),
            ({"ingress": False}, ops.BlockedStatus(constants.MSG_OAUTH_REQUIRES_INGRESS)),
            ({"ingress_url": None}, ops.WaitingStatus(constants.MSG_INGRESS_NOT_READY)),
            (
                {"ingress_url": "http://nifi.example.com/nifi"},
                ops.BlockedStatus(constants.MSG_OAUTH_REQUIRES_HTTPS_INGRESS),
            ),
            (
                # The library's URL check needs a dotted host name or an IP address.
                {"ingress_url": "https://nifi/model-nifi"},
                ops.BlockedStatus(constants.MSG_OAUTH_INVALID_CLIENT_CONFIG),
            ),
        ],
        ids=["no-tls", "no-ingress", "ingress-url-pending", "http-ingress", "invalid-config"],
    )
    def test_gates_register_nothing(self, context, container, kwargs, status):
        out = context.run(context.on.update_status(), _state(container, **kwargs))
        assert out.unit_status == status
        assert _oauth_relation(out).local_app_data == {}

    def test_waiting_for_registration(self, context, container):
        oauth = ops.testing.Relation(constants.OAUTH_RELATION, remote_app_data=_provider_data())
        out = context.run(context.on.update_status(), _state(container, oauth=oauth))
        assert out.unit_status == ops.WaitingStatus(constants.MSG_OAUTH_WAITING_CLIENT)
        assert _oauth_relation(out).local_app_data["redirect_uri"] == REDIRECT_URI

    @pytest.mark.parametrize(
        "change",
        [{"issuer_url": None}, {"client_secret_id": "secret:missing"}],
        ids=["invalid-databag", "missing-secret"],
    )
    def test_unreadable_provider_data_goes_blocked(self, context, container, change):
        secret = _client_secret()
        data = {k: v for k, v in (_provider_data(secret) | change).items() if v is not None}
        oauth = ops.testing.Relation(constants.OAUTH_RELATION, remote_app_data=data)
        out = context.run(
            context.on.update_status(), _state(container, oauth=oauth, secret=secret)
        )
        assert out.unit_status == ops.BlockedStatus(constants.MSG_OAUTH_INVALID_PROVIDER_DATA)

    def test_rotated_secret_is_read(self, context, container):
        secret = _client_secret("old", latest="new")
        out = context.run(context.on.update_status(), _state(container, secret=secret))
        assert out.get_secret(id=secret.id).tracked_content == {"secret": "new"}
