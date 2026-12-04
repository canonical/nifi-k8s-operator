# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Unit tests for the certificates relation: requests, files and statuses."""

import dataclasses
import datetime
import json
import pathlib
import re
import shutil
import ssl
import stat
import time
import xml.etree.ElementTree as ET
from unittest.mock import patch

import ops
import ops.testing
import pytest
from charmlibs.interfaces.tls_certificates import (
    Certificate,
    CertificateError,
    CertificateRequestAttributes,
    ProviderCertificate,
    ProviderCertificateError,
    RequirerCertificateRequest,
    TLSCertificatesRequiresV4,
    generate_ca,
    generate_certificate,
    generate_private_key,
)
from conftest import (
    _SENSITIVE_KEY_SECRET,
    SENSITIVE_KEY_VALUE,
    java_properties,
    make_ingress_relation,
)
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization

import constants
from charm import NifiK8SOperatorCharm
from nifi_rest_client import ClientTls, NifiAuthError, NifiClientError, NifiConnectionError
from properties_manager import NifiPropertiesManager

MODEL = "test-model"
APP = "nifi-k8s"
POD_FQDN = f"{APP}-0.{APP}-endpoints.{MODEL}.svc.cluster.local"
SERVICE_FQDN = f"{APP}.{MODEL}.svc.cluster.local"
CHARM_IDENTITY_CN = f"charm.{APP}.{MODEL}.svc.cluster.local"

_CA_KEY = generate_private_key()
_CA = generate_ca(_CA_KEY, datetime.timedelta(days=30), "test-ca")
_UNIT_KEY = generate_private_key()


_ISSUED: dict[tuple, ProviderCertificate] = {}


def _issue(request: CertificateRequestAttributes) -> ProviderCertificate:
    """Sign a request with the test CA, the way a provider would (one per distinct request)."""
    cache_key = (
        request.common_name,
        frozenset(request.sans_dns or ()),
        frozenset(request.sans_ip or ()),
    )
    if cache_key in _ISSUED:
        return _ISSUED[cache_key]
    csr = request.generate_csr(_UNIT_KEY)
    cert = generate_certificate(csr, _CA, _CA_KEY, datetime.timedelta(days=1))
    issued = ProviderCertificate(
        relation_id=1,
        certificate=cert,
        certificate_signing_request=csr,
        ca=_CA,
        chain=[cert, _CA],
    )
    _ISSUED[cache_key] = issued
    return issued


def _assigned(issued: set[str]):
    """Fake get_assigned_certificate: issue only the requests whose CN is in `issued`."""

    def _get(_self, request):
        if request.common_name in issued:
            return _issue(request), _UNIT_KEY
        return None, None

    return _get


def _state(container, *, tls_relation=True, relations=(), model=None, leader=False, secrets=()):
    """State with a certificates relation; pass a Relation to reuse it across runs."""
    rels = set(relations)
    if isinstance(tls_relation, ops.testing.Relation):
        rels.add(tls_relation)
    elif tls_relation:
        rels.add(ops.testing.Relation(constants.CERTIFICATES_RELATION))
    return ops.testing.State(
        containers=[container],
        relations=rels,
        secrets={_SENSITIVE_KEY_SECRET, *secrets},
        config={constants.SENSITIVE_PROPS_KEY_CONFIG: _SENSITIVE_KEY_SECRET.id},
        model=model or ops.testing.Model(name=MODEL),
        leader=leader,
    )


# The marker the leader creates once NiFi is switched to HTTPS.
_TLS_ENABLED = ops.testing.Secret(
    tracked_content={"enabled": "true"}, label=constants.TLS_ENABLED_SECRET_LABEL, owner="app"
)


def _workload_file(out, context, path: str) -> pathlib.Path:
    root = out.get_container(constants.CONTAINER_NAME).get_filesystem(context)
    return root / path.lstrip("/")


@pytest.fixture(autouse=True)
def _pod_fqdn():
    with patch("charm.socket.getfqdn", return_value=POD_FQDN):
        yield


@pytest.fixture(autouse=True)
def _nifi_sees_the_charm():
    """NiFi, over HTTPS, gives the charm's certificate the seeded admin's identity."""
    with patch(
        "nifi_rest_client.NifiRestClient.current_identity", return_value=f"CN={CHARM_IDENTITY_CN}"
    ) as current_identity:
        yield current_identity


@pytest.fixture()
def client_dir(tmp_path):
    """Keep the charm's client certificate files in a temp dir during tests."""
    directory = tmp_path / constants.CLIENT_TLS_DIR_NAME
    with patch("charm.NifiK8SOperatorCharm._client_tls_dir", return_value=directory):
        yield directory


def _run_with_requests(context, state):
    """Run update-status and return the requests the charm built."""
    with context(context.on.update_status(), state) as mgr:
        server = mgr.charm._server_certificate_request()
        identity = mgr.charm._charm_identity_request()
        mgr.run()
    return server, identity


class TestCertificateRequests:
    def test_server_request_names(self, context, container):
        server, _ = _run_with_requests(context, _state(container, tls_relation=False))
        assert server.common_name == POD_FQDN
        assert server.sans_dns == {POD_FQDN, SERVICE_FQDN}
        assert server.sans_ip is None

    def test_random_id_is_kept(self, context, container):
        server, identity = _run_with_requests(context, _state(container, tls_relation=False))
        assert server.add_unique_id_to_subject_name is True
        assert identity.add_unique_id_to_subject_name is True

    def test_charm_identity_request_name(self, context, container):
        _, identity = _run_with_requests(context, _state(container, tls_relation=False))
        assert identity.common_name == CHARM_IDENTITY_CN

    def test_ingress_hostname_added_as_dns_san(self, context, container):
        ingress = make_ingress_relation("http://nifi.example.com/nifi-test")
        state = _state(container, tls_relation=False, relations=[ingress])
        server, _ = _run_with_requests(context, state)
        assert server.sans_dns == {POD_FQDN, SERVICE_FQDN, "nifi.example.com"}
        assert server.sans_ip is None

    def test_ingress_ip_added_as_ip_san(self, context, container):
        ingress = make_ingress_relation("http://10.2.0.6/nifi-test")
        state = _state(container, tls_relation=False, relations=[ingress])
        server, _ = _run_with_requests(context, state)
        assert server.sans_dns == {POD_FQDN, SERVICE_FQDN}
        assert server.sans_ip == {"10.2.0.6"}


class TestLongNames:
    LONG_MODEL = "nifi-production-env"  # pod FQDN: 67 characters
    UUID = "3f2a9c1b-0000-4000-8000-000000000000"

    def _long_state(self, container, **kwargs):
        model = ops.testing.Model(name=self.LONG_MODEL, uuid=self.UUID)
        return _state(container, model=model, **kwargs)

    def test_falls_back_to_short_names(self, context, container):
        long_pod_fqdn = f"{APP}-0.{APP}-endpoints.{self.LONG_MODEL}.svc.cluster.local"
        with patch("charm.socket.getfqdn", return_value=long_pod_fqdn):
            server, identity = _run_with_requests(
                context, self._long_state(container, tls_relation=False)
            )
        assert server.common_name == f"{APP}-0.3f2a9c1b.svc.cluster.local"
        # Each name falls back on its own; this identity still fits (52 characters).
        assert identity.common_name == f"charm.{APP}.{self.LONG_MODEL}.svc.cluster.local"
        # The full names still go in the SANs.
        assert long_pod_fqdn in server.sans_dns
        assert f"{APP}.{self.LONG_MODEL}.svc.cluster.local" in server.sans_dns

    def test_identity_falls_back_when_too_long(self, context, container):
        model = ops.testing.Model(name="x" * 32, uuid=self.UUID)  # identity: 65 characters
        server, identity = _run_with_requests(
            context, _state(container, tls_relation=False, model=model)
        )
        assert identity.common_name == f"charm.{APP}.3f2a9c1b.svc.cluster.local"

    def test_app_name_too_long_goes_blocked(self, container, client_dir):
        app = "nifi-" + "x" * 40
        context = ops.testing.Context(NifiK8SOperatorCharm, app_name=app)
        long_pod_fqdn = f"{app}-0.{app}-endpoints.{MODEL}.svc.cluster.local"
        with patch("charm.socket.getfqdn", return_value=long_pod_fqdn):
            with context(context.on.update_status(), _state(container)) as mgr:
                assert mgr.charm._certificate_requests() == []
                out = mgr.run()
        assert out.unit_status == ops.BlockedStatus(constants.MSG_TLS_NAME_TOO_LONG)

    def test_only_identity_too_long_sends_no_requests(self, container, client_dir):
        # A 32-character app: the server's short name fits (61 characters), but the
        # identity doesn't (67 full, 65 short), so neither request is sent.
        app = "nifi-" + "x" * 27
        context = ops.testing.Context(NifiK8SOperatorCharm, app_name=app)
        long_pod_fqdn = f"{app}-0.{app}-endpoints.{MODEL}.svc.cluster.local"
        with patch("charm.socket.getfqdn", return_value=long_pod_fqdn):
            with context(context.on.update_status(), _state(container)) as mgr:
                assert mgr.charm._server_certificate_request() is not None
                assert mgr.charm._charm_identity_request() is None
                assert mgr.charm._certificate_requests() == []
                out = mgr.run()
        assert out.unit_status == ops.BlockedStatus(constants.MSG_TLS_NAME_TOO_LONG)


class TestStatuses:
    def test_no_relation_stays_active(self, context, container, client_dir):
        out = context.run(context.on.update_status(), _state(container, tls_relation=False))
        assert out.unit_status == ops.ActiveStatus()
        assert not _workload_file(out, context, constants.TLS_CERT_PATH).exists()
        assert not client_dir.exists()

    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _assigned(set()))
    def test_waiting_while_pending_and_nifi_still_configured(self, context, container, client_dir):
        out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.WaitingStatus(constants.MSG_TLS_WAITING)
        # NiFi is still configured and running on HTTP.
        assert _workload_file(out, context, constants.NIFI_PROPERTIES_PATH).exists()
        assert constants.SERVICE_NAME in out.get_container(constants.CONTAINER_NAME).plan.services

    @pytest.mark.parametrize("event", ["relation_created", "relation_changed"])
    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _assigned(set()))
    def test_waiting_right_after_integrate(self, context, container, client_dir, event):
        relation = ops.testing.Relation(constants.CERTIFICATES_RELATION)
        state = _state(container, tls_relation=relation)
        out = context.run(getattr(context.on, event)(relation), state)
        assert out.unit_status == ops.WaitingStatus(constants.MSG_TLS_WAITING)

    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _assigned({POD_FQDN}))
    def test_waiting_until_charm_identity_issued(self, context, container, client_dir):
        out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.WaitingStatus(constants.MSG_TLS_WAITING)
        assert _workload_file(out, context, constants.TLS_CERT_PATH).exists()

    @patch.object(
        TLSCertificatesRequiresV4,
        "get_assigned_certificate",
        _assigned({POD_FQDN, CHARM_IDENTITY_CN}),
    )
    def test_active_once_both_issued(self, context, container, client_dir):
        out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.ActiveStatus()

    def test_denied_request_goes_blocked_with_reason(self, context, container, client_dir):
        with context(context.on.update_status(), _state(container)) as mgr:
            server = mgr.charm._server_certificate_request()
            csr = server.generate_csr(_UNIT_KEY)
            requirer_csr = RequirerCertificateRequest(
                relation_id=1, certificate_signing_request=csr, is_ca=False
            )
            error = ProviderCertificateError(
                relation_id=1,
                certificate_signing_request=csr,
                error=CertificateError(code=1, name="denied", message="domain not allowed"),
            )
            with (
                patch.object(
                    TLSCertificatesRequiresV4,
                    "get_csrs_from_requirer_relation_data",
                    return_value=[requirer_csr],
                ),
                patch.object(TLSCertificatesRequiresV4, "get_request_error", return_value=error),
            ):
                out = mgr.run()
        assert out.unit_status == ops.BlockedStatus(
            constants.MSG_TLS_DENIED.format(reason="domain not allowed")
        )
        # A TLS problem doesn't hold back NiFi on HTTP.
        properties = _workload_file(out, context, constants.NIFI_PROPERTIES_PATH).read_text()
        assert f"nifi.web.http.port={constants.NIFI_PORT}" in properties
        assert constants.SERVICE_NAME in out.get_container(constants.CONTAINER_NAME).plan.services


@patch.object(
    TLSCertificatesRequiresV4,
    "get_assigned_certificate",
    _assigned({POD_FQDN, CHARM_IDENTITY_CN}),
)
class TestWriteFailures:
    def test_workload_push_failure_goes_blocked(self, context, container, client_dir):
        def _push(self, path, *args, **kwargs):
            if path.startswith(constants.TLS_DIR):
                raise ops.pebble.APIError({}, 500, "error", "push failed")

        with patch.object(ops.Container, "push", autospec=True, side_effect=_push):
            out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.BlockedStatus(constants.MSG_TLS_WRITE_FAILED)

    def test_client_file_failure_goes_blocked(self, context, container, tmp_path):
        # A plain file where the directory should be makes mkdir fail with an OSError.
        not_a_dir = tmp_path / constants.CLIENT_TLS_DIR_NAME
        not_a_dir.write_text("")
        with patch("charm.NifiK8SOperatorCharm._client_tls_dir", return_value=not_a_dir):
            out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.BlockedStatus(constants.MSG_TLS_WRITE_FAILED)


@patch.object(
    TLSCertificatesRequiresV4,
    "get_assigned_certificate",
    _assigned({POD_FQDN, CHARM_IDENTITY_CN}),
)
class TestFiles:
    def test_workload_files(self, context, container, client_dir):
        out = context.run(context.on.update_status(), _state(container))
        cert = _workload_file(out, context, constants.TLS_CERT_PATH).read_text()
        key = _workload_file(out, context, constants.TLS_KEY_PATH).read_text()
        ca = _workload_file(out, context, constants.TLS_CA_PATH).read_text()
        # The leaf (no intermediates here), the unit key and the provider CA.
        assert cert.count("BEGIN CERTIFICATE") == 1
        assert str(_CA) not in cert
        assert key == f"{_UNIT_KEY}\n"
        assert ca == f"{_CA}\n"

    def test_workload_files_owner_and_mode(self, context, container, client_dir):
        with patch.object(ops.Container, "push", autospec=True) as push:
            context.run(context.on.update_status(), _state(container))
        pushed = {c.args[1]: c.kwargs for c in push.call_args_list}
        assert pushed[constants.TLS_KEY_PATH]["permissions"] == 0o600
        assert pushed[constants.TLS_CERT_PATH]["permissions"] == 0o644
        assert pushed[constants.TLS_CA_PATH]["permissions"] == 0o644
        for path in (constants.TLS_KEY_PATH, constants.TLS_CERT_PATH, constants.TLS_CA_PATH):
            assert pushed[path]["user"] == constants.WORKLOAD_USER
            assert pushed[path]["group"] == constants.WORKLOAD_GROUP

    def test_client_files_only_in_charm_container(self, context, container, client_dir):
        context.run(context.on.update_status(), _state(container))
        assert stat.S_IMODE(client_dir.stat().st_mode) == 0o700
        assert stat.S_IMODE((client_dir / "key.pem").stat().st_mode) == 0o600
        cert = (client_dir / "cert.pem").read_text()
        assert CHARM_IDENTITY_CN in _issue_subject(cert)

    def test_unchanged_files_not_pushed_again(self, context, container, client_dir, tmp_path):
        relation = ops.testing.Relation(constants.CERTIFICATES_RELATION)
        mounted = _container_with_written_tls(context, container, tmp_path, relation)
        with patch.object(ops.Container, "push", autospec=True) as push:
            out = context.run(context.on.update_status(), _state(mounted, tls_relation=relation))
        tls_pushes = [c for c in push.call_args_list if c.args[1].startswith(constants.TLS_DIR)]
        assert tls_pushes == []
        assert out.unit_status == ops.ActiveStatus()


def _container_with_written_tls(
    context, container, tmp_path, relation: ops.testing.Relation
) -> ops.testing.Container:
    """Issue both certificates once, then return a container with those files mounted."""
    with patch.object(
        TLSCertificatesRequiresV4,
        "get_assigned_certificate",
        _assigned({POD_FQDN, CHARM_IDENTITY_CN}),
    ):
        out = context.run(context.on.update_status(), _state(container, tls_relation=relation))
    # The run's filesystem is temporary, so copy the files out of it.
    tls_dir = tmp_path / "tls"
    shutil.copytree(_workload_file(out, context, constants.TLS_DIR), tls_dir)
    return ops.testing.Container(
        name=container.name,
        can_connect=True,
        layers=container.layers,
        check_infos=container.check_infos,
        mounts={"tls": ops.testing.Mount(location=constants.TLS_DIR, source=tls_dir)},
    )


def _issue_subject(pem: str) -> str:
    return x509.load_pem_x509_certificate(pem.encode()).subject.rfc4514_string()


class TestKeepFiles:
    def test_renewal_pending_keeps_files_and_stays_active(
        self, context, container, client_dir, tmp_path
    ):
        relation = ops.testing.Relation(constants.CERTIFICATES_RELATION)
        mounted = _container_with_written_tls(context, container, tmp_path, relation)
        before = (tmp_path / "tls" / "cert.pem").read_text()
        with patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _assigned(set())):
            out = context.run(context.on.update_status(), _state(mounted, tls_relation=relation))
        assert out.unit_status == ops.ActiveStatus()
        assert (tmp_path / "tls" / "cert.pem").read_text() == before

    def test_relation_added_again_waits_for_new_certificates(
        self, context, container, client_dir, tmp_path
    ):
        old = ops.testing.Relation(constants.CERTIFICATES_RELATION)
        mounted = _container_with_written_tls(context, container, tmp_path, old)
        new = ops.testing.Relation(constants.CERTIFICATES_RELATION)
        assert new.id != old.id
        # The new relation's provider hasn't issued yet: old files kept, unit waits.
        with patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _assigned(set())):
            out = context.run(context.on.update_status(), _state(mounted, tls_relation=new))
        assert out.unit_status == ops.WaitingStatus(constants.MSG_TLS_WAITING)
        assert (tmp_path / "tls" / "cert.pem").exists()
        # Once both are issued on the new relation, the unit is active again.
        with patch.object(
            TLSCertificatesRequiresV4,
            "get_assigned_certificate",
            _assigned({POD_FQDN, CHARM_IDENTITY_CN}),
        ):
            out = context.run(context.on.update_status(), _state(mounted, tls_relation=new))
        assert out.unit_status == ops.ActiveStatus()

    @pytest.mark.parametrize("missing", ["workload key.pem", "workload ca.pem", "charm ca.pem"])
    def test_missing_file_while_renewal_pending_waits(
        self, context, container, client_dir, tmp_path, missing
    ):
        relation = ops.testing.Relation(constants.CERTIFICATES_RELATION)
        mounted = _container_with_written_tls(context, container, tmp_path, relation)
        where, name = missing.split()
        (tmp_path / "tls" if where == "workload" else client_dir).joinpath(name).unlink()
        with patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _assigned(set())):
            out = context.run(context.on.update_status(), _state(mounted, tls_relation=relation))
        assert out.unit_status == ops.WaitingStatus(constants.MSG_TLS_WAITING)

    def test_relation_removed_keeps_files(self, context, container, client_dir, tmp_path):
        relation = ops.testing.Relation(constants.CERTIFICATES_RELATION)
        mounted = _container_with_written_tls(context, container, tmp_path, relation)
        out = context.run(context.on.update_status(), _state(mounted, tls_relation=False))
        assert out.unit_status == ops.ActiveStatus()
        assert (tmp_path / "tls" / "cert.pem").exists()
        assert (client_dir / "cert.pem").exists()


class TestInvalidProviderCertificate:
    def test_unreadable_certificate_goes_blocked(self, context, container, client_dir):
        relation = ops.testing.Relation(constants.CERTIFICATES_RELATION)
        # The first relation hook sends this unit's requests.
        out = context.run(
            context.on.relation_changed(relation, remote_unit=0),
            _state(container, tls_relation=relation),
        )
        sent = out.get_relation(relation.id)
        requests = json.loads(sent.local_unit_data["certificate_signing_requests"])
        garbled = [
            {
                "certificate": "not a certificate",
                "certificate_signing_request": r["certificate_signing_request"],
                "ca": "not a certificate",
                "chain": ["not a certificate"],
            }
            for r in requests
        ]
        answered = dataclasses.replace(sent, remote_app_data={"certificates": json.dumps(garbled)})
        out = context.run(
            context.on.update_status(), dataclasses.replace(out, relations={answered})
        )
        assert out.unit_status == ops.BlockedStatus(constants.MSG_TLS_INVALID_CERTIFICATE)


_INTERMEDIATE_KEY = generate_private_key()
_INTERMEDIATE = generate_certificate(
    CertificateRequestAttributes(common_name="test-intermediate").generate_csr(_INTERMEDIATE_KEY),
    _CA,
    _CA_KEY,
    datetime.timedelta(days=30),
    is_ca=True,
)


def _assigned_via_intermediate(_self, request):
    """Fake get_assigned_certificate: sign through root -> intermediate -> leaf."""
    csr = request.generate_csr(_UNIT_KEY)
    cert = generate_certificate(csr, _INTERMEDIATE, _INTERMEDIATE_KEY, datetime.timedelta(days=1))
    issued = ProviderCertificate(
        relation_id=1,
        certificate=cert,
        certificate_signing_request=csr,
        ca=_CA,
        chain=[cert, _INTERMEDIATE, _CA],
    )
    return issued, _UNIT_KEY


@patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _assigned_via_intermediate)
class TestIntermediateChain:
    """ca.pem holds only the root, so both cert.pem files must carry the intermediate."""

    def test_server_cert_includes_intermediate(self, context, container, client_dir):
        out = context.run(context.on.update_status(), _state(container))
        cert = _workload_file(out, context, constants.TLS_CERT_PATH).read_text()
        assert cert.count("BEGIN CERTIFICATE") == 2
        assert cert.rstrip("\n").endswith(str(_INTERMEDIATE))
        assert str(_CA) not in cert

    def test_client_cert_includes_intermediate(self, context, container, client_dir):
        context.run(context.on.update_status(), _state(container))
        cert = (client_dir / "cert.pem").read_text()
        assert cert.count("BEGIN CERTIFICATE") == 2
        assert cert.rstrip("\n").endswith(str(_INTERMEDIATE))
        assert str(_CA) not in cert
        assert CHARM_IDENTITY_CN in _issue_subject(cert)


def _authorizer_seeds(out, context) -> dict[str, str]:
    """The identities seeded in the written authorizers.xml."""
    root = ET.fromstring(_workload_file(out, context, constants.AUTHORIZERS_XML_PATH).read_text())
    return {p.get("name"): p.text for p in root.iter("property") if "Identity" in p.get("name")}


@patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _assigned(set()))
class TestAuthorizer:
    def test_seeded_identity_is_the_charm_certificate_name(self, context, container, client_dir):
        """The seed must match the identity certificate, or the charm is locked out of NiFi."""
        out = context.run(context.on.update_status(), _state(container))
        assert _authorizer_seeds(out, context) == {
            "Initial User Identity 1": f"CN={CHARM_IDENTITY_CN}",
            "Initial Admin Identity": f"CN={CHARM_IDENTITY_CN}",
        }

    def test_short_identity_is_seeded(self, context, container, client_dir):
        model = ops.testing.Model(name="x" * 32, uuid="3f2a9c1b-0000-4000-8000-000000000000")
        out = context.run(context.on.update_status(), _state(container, model=model))
        seeds = _authorizer_seeds(out, context)
        assert seeds["Initial Admin Identity"] == f"CN=charm.{APP}.3f2a9c1b.svc.cluster.local"

    def test_written_with_the_relation_before_certificates(self, context, container, client_dir):
        """It must be on disk before NiFi's first HTTPS start, when the seeds are read."""
        out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.WaitingStatus(constants.MSG_TLS_WAITING)
        assert _workload_file(out, context, constants.AUTHORIZERS_XML_PATH).exists()

    def test_nothing_without_the_relation(self, context, container, client_dir):
        out = context.run(context.on.update_status(), _state(container, tls_relation=False))
        assert out.unit_status == ops.ActiveStatus()
        assert not _workload_file(out, context, constants.AUTHORIZERS_XML_PATH).exists()

    def test_nothing_when_the_name_does_not_fit(self, container, client_dir):
        app = "nifi-" + "x" * 27  # the identity can't fit (see TestLongNames)
        context = ops.testing.Context(NifiK8SOperatorCharm, app_name=app)
        with patch("charm.socket.getfqdn", return_value=f"{app}-0.{app}-endpoints.{MODEL}"):
            out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.BlockedStatus(constants.MSG_TLS_NAME_TOO_LONG)
        assert not _workload_file(out, context, constants.AUTHORIZERS_XML_PATH).exists()

    def test_nothing_when_only_the_server_name_does_not_fit(self, container, client_dir):
        app = "nifi-" + "x" * 31  # server name too long; identity fits with model "m"
        context = ops.testing.Context(NifiK8SOperatorCharm, app_name=app)
        model = ops.testing.Model(name="m")
        with patch("charm.socket.getfqdn", return_value=f"{app}-0.{app}-endpoints.m"):
            with context(context.on.update_status(), _state(container, model=model)) as mgr:
                assert mgr.charm._server_certificate_request() is None
                assert mgr.charm._charm_identity_request() is not None
                out = mgr.run()
        assert out.unit_status == ops.BlockedStatus(constants.MSG_TLS_NAME_TOO_LONG)
        assert not _workload_file(out, context, constants.AUTHORIZERS_XML_PATH).exists()

    def test_owner_and_mode(self, context, container, client_dir):
        with patch.object(ops.Container, "push", autospec=True) as push:
            context.run(context.on.update_status(), _state(container))
        pushed = {c.args[1]: c.kwargs for c in push.call_args_list}
        assert pushed[constants.AUTHORIZERS_XML_PATH]["permissions"] == 0o644
        assert pushed[constants.AUTHORIZERS_XML_PATH]["user"] == constants.WORKLOAD_USER
        assert pushed[constants.AUTHORIZERS_XML_PATH]["group"] == constants.WORKLOAD_GROUP

    def test_push_failure_goes_blocked(self, context, container, client_dir):
        def _push(self, path, *args, **kwargs):
            if path == constants.AUTHORIZERS_XML_PATH:
                raise ops.pebble.APIError({}, 500, "error", "push failed")

        with patch.object(ops.Container, "push", autospec=True, side_effect=_push):
            out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.BlockedStatus(constants.MSG_CONFIG_WRITE_FAILED)

    def test_relation_removed_leaves_the_file(self, context, container, client_dir, tmp_path):
        """NiFi ignores the file over HTTP, and the users it seeded stay on the volume."""
        out = context.run(context.on.update_status(), _state(container))
        conf = tmp_path / "conf"
        shutil.copytree(_workload_file(out, context, f"{constants.NIFI_HOME}/conf"), conf)
        mounted = ops.testing.Container(
            name=container.name,
            can_connect=True,
            layers=container.layers,
            check_infos=container.check_infos,
            mounts={
                "conf": ops.testing.Mount(location=f"{constants.NIFI_HOME}/conf", source=conf)
            },
        )
        out = context.run(context.on.update_status(), _state(mounted, tls_relation=False))
        assert out.unit_status == ops.ActiveStatus()
        assert (conf / "authorizers.xml").exists()


class TestNifiPropertiesMode:
    @pytest.mark.parametrize("tls_relation", [False, True], ids=["http", "certificates"])
    def test_pushed_0600(self, context, container, client_dir, tls_relation):
        """It holds the sensitive properties key."""
        out = context.run(context.on.update_status(), _state(container, tls_relation=tls_relation))
        mode = _workload_file(out, context, constants.NIFI_PROPERTIES_PATH).stat().st_mode
        assert stat.S_IMODE(mode) == 0o600

    def test_readable_file_with_same_content_is_fixed_without_restart(
        self, context, container, tmp_path
    ):
        """An upgrade from a 0644 file fixes the mode but doesn't restart NiFi."""
        out = context.run(context.on.update_status(), _state(container, tls_relation=False))
        conf = tmp_path / "conf"
        shutil.copytree(_workload_file(out, context, f"{constants.NIFI_HOME}/conf"), conf)
        (conf / "nifi.properties").chmod(0o644)
        running = ops.testing.Container(
            name=container.name,
            can_connect=True,
            layers=out.get_container(container.name).layers,
            service_statuses={constants.SERVICE_NAME: ops.pebble.ServiceStatus.ACTIVE},
            check_infos=container.check_infos,
            mounts={
                "conf": ops.testing.Mount(location=f"{constants.NIFI_HOME}/conf", source=conf)
            },
        )
        with patch.object(ops.Container, "restart") as restart:
            out = context.run(context.on.update_status(), _state(running, tls_relation=False))
        restart.assert_not_called()
        assert stat.S_IMODE((conf / "nifi.properties").stat().st_mode) == 0o600
        assert out.unit_status == ops.ActiveStatus()


@patch.object(
    TLSCertificatesRequiresV4,
    "get_assigned_certificate",
    _assigned({POD_FQDN, CHARM_IDENTITY_CN}),
)
class TestHttpsSwitch:
    def test_issued_certificates_switch_nifi_to_https(self, context, container, client_dir):
        out = context.run(context.on.update_status(), _state(container))
        properties = java_properties(
            _workload_file(out, context, constants.NIFI_PROPERTIES_PATH).read_text()
        )
        assert properties["nifi.web.https.host"] == POD_FQDN
        assert properties["nifi.web.http.port"] == ""
        check = out.get_container(constants.CONTAINER_NAME).plan.checks[constants.READY_CHECK_NAME]
        assert check.tcp == {"port": constants.NIFI_HTTPS_PORT, "host": POD_FQDN}
        assert out.opened_ports == {ops.testing.TCPPort(constants.NIFI_HTTPS_PORT)}
        assert out.unit_status == ops.ActiveStatus()

    def test_issued_certificate_maps_to_the_seeded_identity(self, context, container, client_dir):
        """NiFi's name for the charm's real certificate must equal the seeded admin.

        Built like NiFi does: RFC 1779 (RDNs in reverse order, ", " between them),
        then the mapping from the HTTPS nifi.properties as Java's Properties.load reads it.
        """
        with context(context.on.update_status(), _state(container)) as mgr:
            request = mgr.charm._charm_identity_request()
            out = mgr.run()
        subject = x509.load_pem_x509_certificate(_issue(request).certificate.raw.encode()).subject
        names = {
            x509.NameOID.COMMON_NAME: "CN",
            x509.NameOID.X500_UNIQUE_IDENTIFIER: "OID.2.5.4.45",
        }
        java_dn = ", ".join(
            f"{names[a.oid]}={a.value}" for rdn in reversed(subject.rdns) for a in rdn
        )
        rendered = NifiPropertiesManager().render_nifi_properties(
            sensitive_props_key="k" * 32, https_host=POD_FQDN
        )
        props = java_properties(rendered)
        match = re.match(props["nifi.security.identity.mapping.pattern.dn"], java_dn)
        assert match, java_dn
        mapped = match.expand(
            props["nifi.security.identity.mapping.value.dn"].replace("$1", r"\1")
        )
        assert mapped == _authorizer_seeds(out, context)["Initial Admin Identity"]


def _issue_custom(
    request: CertificateRequestAttributes,
    *,
    usages: list[x509.ObjectIdentifier] | None = None,
    extra_names: tuple[x509.NameAttribute, ...] = (),
    keep_unique_id: bool = True,
    unique_id_at: str = "last",
) -> ProviderCertificate:
    """Sign a request the way a misbehaving CA might: limited key usage or a changed subject.

    `unique_id_at` places the library's random ID: "last" (as the library does),
    "first", "with-cn" (in the same RDN as the common name), or "last-with-org"
    (last, in the same RDN as an organisation name).
    """
    csr = request.generate_csr(_UNIT_KEY)
    csr_obj = x509.load_pem_x509_csr(csr.raw.encode())
    cn = x509.NameAttribute(x509.NameOID.COMMON_NAME, request.common_name)
    uid = csr_obj.subject.get_attributes_for_oid(x509.NameOID.X500_UNIQUE_IDENTIFIER)
    rdns = [x509.RelativeDistinguishedName([cn])]
    rdns += [x509.RelativeDistinguishedName([name]) for name in extra_names]
    if keep_unique_id and unique_id_at == "last":
        rdns.append(x509.RelativeDistinguishedName(uid))
    elif keep_unique_id and unique_id_at == "first":
        rdns.insert(0, x509.RelativeDistinguishedName(uid))
    elif keep_unique_id and unique_id_at == "with-cn":
        rdns[0] = x509.RelativeDistinguishedName([cn, *uid])
    elif keep_unique_id and unique_id_at == "last-with-org":
        org = x509.NameAttribute(x509.NameOID.ORGANIZATION_NAME, "Org")
        rdns.append(x509.RelativeDistinguishedName([*uid, org]))
    ca = x509.load_pem_x509_certificate(_CA.raw.encode())
    now = datetime.datetime.now(datetime.timezone.utc)
    builder = (
        x509.CertificateBuilder()
        .subject_name(x509.Name(rdns))
        .issuer_name(ca.subject)
        .public_key(csr_obj.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now)
        .not_valid_after(now + datetime.timedelta(days=1))
    )
    if usages is not None:
        builder = builder.add_extension(x509.ExtendedKeyUsage(usages), critical=False)
    ca_key = serialization.load_pem_private_key(_CA_KEY.raw.encode(), password=None)
    cert = builder.sign(ca_key, hashes.SHA256())  # type: ignore[arg-type]
    issued = Certificate.from_string(cert.public_bytes(serialization.Encoding.PEM).decode())
    return ProviderCertificate(
        relation_id=1,
        certificate=issued,
        certificate_signing_request=csr,
        ca=_CA,
        chain=[issued, _CA],
    )


def _assigned_custom(*, server=None, identity=None):
    """Issue both requests; `server`/`identity` are _issue_custom kwargs for that one."""

    def _get(_self, request):
        custom = server if request.common_name == POD_FQDN else identity
        if custom is None:
            return _issue(request), _UNIT_KEY
        return _issue_custom(request, **custom), _UNIT_KEY

    return _get


_SERVER_AUTH = x509.ExtendedKeyUsageOID.SERVER_AUTH
_CLIENT_AUTH = x509.ExtendedKeyUsageOID.CLIENT_AUTH
_ANY_USAGE = x509.ExtendedKeyUsageOID.ANY_EXTENDED_KEY_USAGE


class TestIssuedCertificateChecks:
    """A certificate NiFi would reject blocks the unit before anything is written."""

    def _run(self, context, container, **custom):
        with patch.object(
            TLSCertificatesRequiresV4, "get_assigned_certificate", _assigned_custom(**custom)
        ):
            return context.run(context.on.update_status(), _state(container))

    @pytest.mark.parametrize(("which", "name"), [("server", "server"), ("identity", "charm")])
    def test_no_client_auth_goes_blocked(self, context, container, client_dir, which, name):
        out = self._run(context, container, **{which: {"usages": [_SERVER_AUTH]}})
        assert out.unit_status == ops.BlockedStatus(
            constants.MSG_TLS_NO_CLIENT_AUTH.format(which=name)
        )
        assert not _workload_file(out, context, constants.TLS_CERT_PATH).exists()
        assert not client_dir.exists()

    @pytest.mark.parametrize(
        "usages",
        [[_SERVER_AUTH, _CLIENT_AUTH], [_CLIENT_AUTH], [_ANY_USAGE], None],
        ids=["both", "client", "any", "none"],
    )
    def test_client_auth_allowed_is_active(self, context, container, client_dir, usages):
        """No extended key usage list, or anyExtendedKeyUsage, allows any usage."""
        out = self._run(context, container, server={"usages": usages}, identity={"usages": usages})
        assert out.unit_status == ops.ActiveStatus()

    def test_extra_name_in_identity_subject_goes_blocked(self, context, container, client_dir):
        """NiFi would see `CN=charm..., O=Org`, not the seeded admin, and refuse every call."""
        org = x509.NameAttribute(x509.NameOID.ORGANIZATION_NAME, "Org")
        out = self._run(context, container, identity={"extra_names": (org,)})
        assert out.unit_status == ops.BlockedStatus(constants.MSG_TLS_SUBJECT_CHANGED)
        assert not client_dir.exists()

    @pytest.mark.parametrize("unique_id_at", ["first", "with-cn", "last-with-org"])
    def test_random_id_where_nifi_does_not_remove_it_goes_blocked(
        self, context, container, client_dir, unique_id_at
    ):
        """NiFi's mapping removes the ID only when it's printed first, i.e. stored last."""
        out = self._run(context, container, identity={"unique_id_at": unique_id_at})
        assert out.unit_status == ops.BlockedStatus(constants.MSG_TLS_SUBJECT_CHANGED)

    def test_identity_without_the_random_id_is_accepted(self, context, container, client_dir):
        """`CN=charm...` alone maps to itself, so it still equals the seed."""
        out = self._run(context, container, identity={"keep_unique_id": False})
        assert out.unit_status == ops.ActiveStatus()

    def test_extra_name_in_server_subject_is_accepted(self, context, container, client_dir):
        """Only the charm's identity is compared with a seed."""
        org = x509.NameAttribute(x509.NameOID.ORGANIZATION_NAME, "Org")
        out = self._run(context, container, server={"extra_names": (org,)})
        assert out.unit_status == ops.ActiveStatus()


_BOTH_ISSUED = _assigned({POD_FQDN, CHARM_IDENTITY_CN})
_NONE_ISSUED = _assigned(set())


def _with_conf_from(out, context, container, tmp_path) -> ops.testing.Container:
    """A container whose NiFi conf dir holds what an earlier run wrote there."""
    conf = tmp_path / "conf"
    shutil.copytree(_workload_file(out, context, f"{constants.NIFI_HOME}/conf"), conf)
    return ops.testing.Container(
        name=container.name,
        can_connect=True,
        layers=container.layers,
        check_infos=container.check_infos,
        mounts={"conf": ops.testing.Mount(location=f"{constants.NIFI_HOME}/conf", source=conf)},
    )


class TestTlsEnabledMarker:
    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED)
    def test_leader_records_the_switch(self, context, container, client_dir):
        out = context.run(context.on.update_status(), _state(container, leader=True))
        assert out.unit_status == ops.ActiveStatus()
        assert out.get_secret(label=constants.TLS_ENABLED_SECRET_LABEL)

    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED)
    def test_non_leader_does_not_record_it(self, context, container, client_dir):
        out = context.run(context.on.update_status(), _state(container))
        assert not [s for s in out.secrets if s.label == constants.TLS_ENABLED_SECRET_LABEL]

    @pytest.mark.parametrize("tls_relation", [False, True])
    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _NONE_ISSUED)
    def test_not_recorded_on_http(self, context, container, client_dir, tls_relation):
        out = context.run(
            context.on.update_status(),
            _state(container, tls_relation=tls_relation, leader=True),
        )
        assert not [s for s in out.secrets if s.label == constants.TLS_ENABLED_SECRET_LABEL]

    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED)
    def test_recorded_only_once(self, context, container, client_dir):
        out = context.run(
            context.on.update_status(), _state(container, leader=True, secrets={_TLS_ENABLED})
        )
        assert out.unit_status == ops.ActiveStatus()
        assert len([s for s in out.secrets if s.label == constants.TLS_ENABLED_SECRET_LABEL]) == 1

    @pytest.mark.parametrize(
        ("error", "identity", "status"),
        [
            (
                NifiAuthError("HTTP 403"),
                None,
                ops.BlockedStatus(constants.MSG_NIFI_API_AUTH_FAILED),
            ),
            (NifiClientError("HTTP 500"), None, ops.BlockedStatus(constants.MSG_NIFI_API_ERROR)),
            (None, "anonymous", ops.BlockedStatus(constants.MSG_NIFI_API_AUTH_FAILED)),
            (
                NifiConnectionError("refused"),
                None,
                ops.MaintenanceStatus(constants.MSG_NIFI_STARTING),
            ),
        ],
    )
    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED)
    def test_recorded_even_when_the_identity_check_fails(
        self, context, container, client_dir, _nifi_sees_the_charm, error, identity, status
    ):
        """nifi.properties is already HTTPS, so a replaced pod must not come back on HTTP."""
        _nifi_sees_the_charm.side_effect = error
        _nifi_sees_the_charm.return_value = identity
        out = context.run(context.on.update_status(), _state(container, leader=True))
        assert out.unit_status == status
        assert out.get_secret(label=constants.TLS_ENABLED_SECRET_LABEL)


class TestHttpsIsSticky:
    @pytest.mark.parametrize("leader", [True, False])
    def test_relation_removed_goes_blocked_and_keeps_nifi(
        self, context, container, client_dir, leader
    ):
        state = _state(container, tls_relation=False, leader=leader, secrets={_TLS_ENABLED})
        out = context.run(context.on.update_status(), state)
        assert out.unit_status == ops.BlockedStatus(constants.MSG_TLS_CANNOT_DISABLE)
        assert not _workload_file(out, context, constants.NIFI_PROPERTIES_PATH).exists()
        assert not out.get_container(constants.CONTAINER_NAME).plan.services

    def test_key_rotation_while_blocked_starts_nifi_again(
        self, context, rotation_container_factory, client_dir
    ):
        """Rotation stops NiFi; reconcile then stops at Blocked, so NiFi must start again."""
        secret = ops.testing.Secret(
            tracked_content={constants.SENSITIVE_PROPS_KEY_FIELD: SENSITIVE_KEY_VALUE},
            latest_content={constants.SENSITIVE_PROPS_KEY_FIELD: "rotated-key-1234567890"},
        )
        state = ops.testing.State(
            containers=[rotation_container_factory(SENSITIVE_KEY_VALUE)],
            secrets={secret, _TLS_ENABLED},
            config={constants.SENSITIVE_PROPS_KEY_CONFIG: secret.id},
        )
        out = context.run(context.on.secret_changed(secret), state)
        assert out.unit_status == ops.BlockedStatus(constants.MSG_TLS_CANNOT_DISABLE)
        services = out.get_container(constants.CONTAINER_NAME).service_statuses
        assert services[constants.SERVICE_NAME] == ops.pebble.ServiceStatus.ACTIVE

    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _NONE_ISSUED)
    def test_key_rotation_on_a_waiting_new_unit_keeps_nifi_stopped(
        self, context, rotation_container_factory, client_dir
    ):
        """NiFi was stopped, waiting for its TLS files; rotation must not start it."""
        container = dataclasses.replace(
            rotation_container_factory(SENSITIVE_KEY_VALUE),
            service_statuses={constants.SERVICE_NAME: ops.pebble.ServiceStatus.INACTIVE},
        )
        secret = ops.testing.Secret(
            tracked_content={constants.SENSITIVE_PROPS_KEY_FIELD: SENSITIVE_KEY_VALUE},
            latest_content={constants.SENSITIVE_PROPS_KEY_FIELD: "rotated-key-1234567890"},
        )
        state = ops.testing.State(
            containers=[container],
            relations={ops.testing.Relation(constants.CERTIFICATES_RELATION)},
            secrets={secret, _TLS_ENABLED},
            config={constants.SENSITIVE_PROPS_KEY_CONFIG: secret.id},
        )
        out = context.run(context.on.secret_changed(secret), state)
        assert out.unit_status == ops.WaitingStatus(constants.MSG_TLS_WAITING)
        services = out.get_container(constants.CONTAINER_NAME).service_statuses
        assert services[constants.SERVICE_NAME] == ops.pebble.ServiceStatus.INACTIVE

    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _NONE_ISSUED)
    def test_key_rotation_before_the_charm_wrote_nifi_properties_is_deferred(
        self, context, rotation_container_factory, client_dir, tmp_path
    ):
        """A new pod still has the rock's nifi.properties, with no key to rotate from."""
        container = dataclasses.replace(
            rotation_container_factory(""),
            service_statuses={constants.SERVICE_NAME: ops.pebble.ServiceStatus.INACTIVE},
        )
        secret = ops.testing.Secret(
            tracked_content={constants.SENSITIVE_PROPS_KEY_FIELD: SENSITIVE_KEY_VALUE},
            latest_content={constants.SENSITIVE_PROPS_KEY_FIELD: "rotated-key-1234567890"},
        )
        state = ops.testing.State(
            containers=[container],
            relations={ops.testing.Relation(constants.CERTIFICATES_RELATION)},
            secrets={secret, _TLS_ENABLED},
            config={constants.SENSITIVE_PROPS_KEY_CONFIG: secret.id},
        )
        out = context.run(context.on.secret_changed(secret), state)
        assert out.unit_status == ops.WaitingStatus(constants.MSG_TLS_WAITING)
        assert [e.name for e in out.deferred] == ["secret_changed"]
        assert out.get_secret(id=secret.id).tracked_content == secret.tracked_content
        assert not context.exec_history
        properties = (tmp_path / "conf" / "nifi.properties").read_text()
        assert "rotated-key" not in properties

    def test_https_is_permanent_before_the_marker_exists(
        self, context, container, client_dir, tmp_path, _nifi_sees_the_charm
    ):
        """A non-leader can't record the marker; its nifi.properties keeps HTTPS."""
        _nifi_sees_the_charm.side_effect = NifiConnectionError("still starting")
        with patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED):
            first = context.run(context.on.update_status(), _state(container))
        assert not [s for s in first.secrets if s.label == constants.TLS_ENABLED_SECRET_LABEL]
        on_https = _with_conf_from(first, context, container, tmp_path)

        removed = context.run(context.on.update_status(), _state(on_https, tls_relation=False))
        assert removed.unit_status == ops.BlockedStatus(constants.MSG_TLS_CANNOT_DISABLE)
        with patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _NONE_ISSUED):
            re_added = context.run(context.on.update_status(), _state(on_https))
        assert re_added.unit_status == ops.WaitingStatus(constants.MSG_TLS_WAITING)
        properties = (tmp_path / "conf" / "nifi.properties").read_text()
        assert f"nifi.web.https.port={constants.NIFI_HTTPS_PORT}" in properties

    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _NONE_ISSUED)
    def test_new_unit_waits_for_its_files_with_nifi_stopped(self, context, container, client_dir):
        state = _state(container, secrets={_TLS_ENABLED})
        out = context.run(context.on.update_status(), state)
        assert out.unit_status == ops.WaitingStatus(constants.MSG_TLS_WAITING)
        assert not _workload_file(out, context, constants.NIFI_PROPERTIES_PATH).exists()
        assert not out.get_container(constants.CONTAINER_NAME).plan.services

    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _NONE_ISSUED)
    def test_without_the_marker_pending_certificates_keep_http(
        self, context, container, client_dir
    ):
        out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.WaitingStatus(constants.MSG_TLS_WAITING)
        properties = _workload_file(out, context, constants.NIFI_PROPERTIES_PATH).read_text()
        assert f"nifi.web.http.port={constants.NIFI_PORT}" in properties


class TestRenewalNotHeldBack:
    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED)
    def test_tls_files_written_while_git_registry_waits(
        self, context, container, client_dir, git_registry_relation_empty
    ):
        out = context.run(
            context.on.update_status(),
            _state(container, relations={git_registry_relation_empty}, secrets={_TLS_ENABLED}),
        )
        assert out.unit_status == ops.WaitingStatus(constants.MSG_GIT_REGISTRY_NOT_READY)
        assert (client_dir / "cert.pem").exists()


def _running_with_conf_from(out, context, container, tmp_path) -> ops.testing.Container:
    """A running NiFi whose conf dir and plan are what an earlier run left."""
    return dataclasses.replace(
        _with_conf_from(out, context, container, tmp_path),
        layers=out.get_container(constants.CONTAINER_NAME).layers,
        service_statuses={constants.SERVICE_NAME: ops.pebble.ServiceStatus.ACTIVE},
    )


def _renewed(_self, request):
    """Fake get_assigned_certificate: a new certificate for every request, like a renewal."""
    csr = request.generate_csr(_UNIT_KEY)
    cert = generate_certificate(csr, _CA, _CA_KEY, datetime.timedelta(days=2))
    issued = ProviderCertificate(
        relation_id=1, certificate=cert, certificate_signing_request=csr, ca=_CA, chain=[cert, _CA]
    )
    return issued, _UNIT_KEY


class TestRestarts:
    def test_switch_restarts_nifi_once(self, context, container, client_dir, tmp_path):
        relation = ops.testing.Relation(constants.CERTIFICATES_RELATION)
        with patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _NONE_ISSUED):
            first = context.run(
                context.on.update_status(), _state(container, tls_relation=relation)
            )
        running = _running_with_conf_from(first, context, container, tmp_path)
        with (
            patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED),
            patch.object(ops.Container, "restart") as restart,
        ):
            out = context.run(context.on.update_status(), _state(running, tls_relation=relation))
        assert out.unit_status == ops.ActiveStatus()
        assert restart.call_count == 1

    def test_renewal_does_not_restart_nifi(self, context, container, client_dir, tmp_path):
        """NiFi reloads renewed certificate files by itself."""
        relation = ops.testing.Relation(constants.CERTIFICATES_RELATION)
        with patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED):
            first = context.run(
                context.on.update_status(), _state(container, tls_relation=relation)
            )
        running = _running_with_conf_from(first, context, container, tmp_path)
        cert = tmp_path / "conf" / "tls" / "cert.pem"
        before = cert.read_text()
        with (
            patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _renewed),
            patch.object(ops.Container, "restart") as restart,
        ):
            out = context.run(context.on.update_status(), _state(running, tls_relation=relation))
        assert out.unit_status == ops.ActiveStatus()
        assert cert.read_text() != before
        restart.assert_not_called()

    @pytest.mark.parametrize(
        ("issued", "restarts"),
        [(_BOTH_ISSUED, True), (_NONE_ISSUED, False)],
        ids=["https", "http"],
    )
    def test_authorizers_change(self, context, container, client_dir, tmp_path, issued, restarts):
        """NiFi reads authorizers.xml only over HTTPS, so only then does a change restart it."""
        relation = ops.testing.Relation(constants.CERTIFICATES_RELATION)
        with patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", issued):
            first = context.run(
                context.on.update_status(), _state(container, tls_relation=relation)
            )
        running = _running_with_conf_from(first, context, container, tmp_path)
        (tmp_path / "conf" / "authorizers.xml").write_text("<authorizers/>")
        with (
            patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", issued),
            patch.object(ops.Container, "restart") as restart,
        ):
            context.run(context.on.update_status(), _state(running, tls_relation=relation))
        assert restart.called is restarts

    def test_trailing_newline_from_nifi_sh_does_not_restart_nifi(
        self, context, container, client_dir, tmp_path
    ):
        """nifi.sh rewrites nifi.properties with a final newline when it rotates the key."""
        first = context.run(context.on.update_status(), _state(container, tls_relation=False))
        running = _running_with_conf_from(first, context, container, tmp_path)
        properties = tmp_path / "conf" / "nifi.properties"
        properties.write_text(properties.read_text() + "\n")
        with patch.object(ops.Container, "restart") as restart:
            out = context.run(context.on.update_status(), _state(running, tls_relation=False))
        assert out.unit_status == ops.ActiveStatus()
        restart.assert_not_called()

    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED)
    def test_switch_restarts_nifi_even_if_recording_it_fails(self, context, container, client_dir):
        with (
            patch.object(NifiK8SOperatorCharm, "_service_is_running", return_value=True),
            patch.object(ops.Application, "add_secret", side_effect=ops.ModelError("failed")),
            patch.object(ops.Container, "restart") as restart,
            pytest.raises(Exception, match="failed"),
        ):
            context.run(context.on.update_status(), _state(container, leader=True))
        assert restart.called


@patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED)
class TestServedCertificate:
    """NiFi misses a certificate change made while it starts; the charm restarts it then."""

    def test_restarts_nifi_still_serving_an_older_certificate(
        self, context, container, client_dir
    ):
        """The file changed long ago, so NiFi missed it: restart without waiting."""
        later = time.time() + constants.TLS_RELOAD_WAIT + 60
        with (
            patch("charm.serves_certificate", return_value=False),
            patch("charm.time.time", return_value=later),
            patch("charm.time.sleep") as sleep,
            patch.object(ops.Container, "restart") as restart,
        ):
            out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.MaintenanceStatus(constants.MSG_NIFI_STARTING)
        restart.assert_called_once_with(constants.SERVICE_NAME)
        sleep.assert_not_called()

    def test_compares_the_leaf_certificate(self, context, container, client_dir):
        """cert.pem also holds the intermediate; NiFi serves the leaf."""
        with (
            patch.object(
                TLSCertificatesRequiresV4, "get_assigned_certificate", _assigned_via_intermediate
            ),
            patch("charm.serves_certificate", return_value=True) as serves,
        ):
            out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.ActiveStatus()
        pem = _workload_file(out, context, constants.TLS_CERT_PATH).read_bytes()
        chain = x509.load_pem_x509_certificates(pem)
        assert len(chain) == 2
        (leaf,) = [c for c in chain if POD_FQDN in c.subject.rfc4514_string()]
        der = leaf.public_bytes(serialization.Encoding.DER)
        serves.assert_called_with(POD_FQDN, constants.NIFI_HTTPS_PORT, der)

    def test_unreadable_certificate_is_maintenance(self, context, container, client_dir):
        real_pull = ops.Container.pull

        def _pull(self, path, *args, **kwargs):
            if path == constants.TLS_CERT_PATH:
                raise ops.pebble.APIError({}, 500, "error", "pull failed")
            return real_pull(self, path, *args, **kwargs)

        with (
            patch.object(ops.Container, "pull", autospec=True, side_effect=_pull),
            patch.object(ops.Container, "restart") as restart,
        ):
            out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.MaintenanceStatus(constants.MSG_TLS_READ_FAILED)
        restart.assert_not_called()

    def test_waits_for_nifi_to_reload_a_new_certificate(self, context, container, client_dir):
        with (
            patch("charm.serves_certificate", side_effect=[False, False, True]),
            patch("charm.time.sleep") as sleep,
            patch.object(ops.Container, "restart") as restart,
        ):
            out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.ActiveStatus()
        assert sleep.call_count == 2
        restart.assert_not_called()

    def test_nifi_not_answering_is_maintenance_without_waiting(
        self, context, container, client_dir
    ):
        """Right after a restart NiFi isn't listening yet; that isn't a reload to wait for."""
        refused = NifiConnectionError("refused")
        refused.__cause__ = ConnectionRefusedError()
        with (
            patch("charm.serves_certificate", side_effect=refused),
            patch("charm.time.sleep") as sleep,
        ):
            out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.MaintenanceStatus(constants.MSG_NIFI_STARTING)
        sleep.assert_not_called()

    def test_checked_as_soon_as_nifi_comes_up(self, context, container, client_dir):
        """The ready check recovering runs reconcile, which catches a stale certificate."""
        check = next(iter(container.check_infos))
        with (
            patch("charm.serves_certificate", return_value=False),
            patch.object(constants, "TLS_RELOAD_WAIT", 0),
            patch.object(ops.Container, "restart") as restart,
        ):
            context.run(context.on.pebble_check_recovered(container, check), _state(container))
        restart.assert_called_once_with(constants.SERVICE_NAME)

    def test_handshake_failing_while_nifi_reloads_is_retried(self, context, container, client_dir):
        failed = NifiConnectionError("handshake failed")
        failed.__cause__ = ssl.SSLError()
        with (
            patch("charm.serves_certificate", side_effect=[failed, True]),
            patch("charm.time.sleep"),
        ):
            out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.ActiveStatus()

    def test_handshake_still_failing_after_the_wait_does_not_restart_nifi(
        self, context, container, client_dir
    ):
        """Restarting wouldn't fix a handshake that keeps failing, so don't loop on it."""
        failed = NifiConnectionError("handshake failed")
        failed.__cause__ = ssl.SSLError()
        later = time.time() + constants.TLS_RELOAD_WAIT + 60
        with (
            patch("charm.serves_certificate", side_effect=failed),
            patch("charm.time.time", return_value=later),
            patch.object(ops.Container, "restart") as restart,
        ):
            out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.MaintenanceStatus(constants.MSG_NIFI_STARTING)
        restart.assert_not_called()

    def test_failed_restart_goes_blocked(self, context, container, client_dir):
        later = time.time() + constants.TLS_RELOAD_WAIT + 60
        with (
            patch("charm.serves_certificate", return_value=False),
            patch("charm.time.time", return_value=later),
            patch.object(
                ops.Container,
                "restart",
                side_effect=ops.pebble.APIError({}, 500, "error", "restart failed"),
            ),
        ):
            out = context.run(context.on.update_status(), _state(container))
        assert out.unit_status == ops.BlockedStatus(constants.MSG_SERVICE_START_FAILED)


@patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED)
class TestHttpsApiClient:
    def test_calls_the_pod_fqdn_with_the_charm_certificate(self, context, container, client_dir):
        with context(context.on.update_status(), _state(container)) as mgr:
            client = mgr.charm._nifi_api_client(https=True)
        assert client._api_url == f"https://{POD_FQDN}:{constants.NIFI_HTTPS_PORT}/nifi-api"
        assert client._tls == ClientTls(
            ca=client_dir / "ca.pem", cert=client_dir / "cert.pem", key=client_dir / "key.pem"
        )

    def test_http_stays_on_localhost(self, context, container, client_dir):
        with context(context.on.update_status(), _state(container)) as mgr:
            client = mgr.charm._nifi_api_client(https=False)
        assert client._api_url == f"http://localhost:{constants.NIFI_PORT}/nifi-api"
        assert client._tls is None


class TestIngressFollowsWhatNifiServes:
    @staticmethod
    def _ingress(out, relation) -> dict:
        data = out.get_relation(relation.id).local_app_data
        return {"port": int(data["port"]), "scheme": json.loads(data.get("scheme", '"http"'))}

    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED)
    def test_switches_to_https_with_nifi(self, context, container, client_dir):
        ingress = make_ingress_relation("http://10.0.0.1/m-nifi")
        out = context.run(
            context.on.update_status(), _state(container, relations={ingress}, leader=True)
        )
        assert out.unit_status == ops.ActiveStatus()
        assert self._ingress(out, ingress) == {"port": 8443, "scheme": "https"}

    def test_stays_http_until_nifi_has_switched(self, context, container, client_dir, tmp_path):
        """Reconcile stops (no ingress URL yet) before nifi.properties switches to HTTPS."""
        with patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _NONE_ISSUED):
            first = context.run(context.on.update_status(), _state(container))
        on_http = _with_conf_from(first, context, container, tmp_path)
        ingress = make_ingress_relation()
        with patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED):
            out = context.run(
                context.on.update_status(), _state(on_http, relations={ingress}, leader=True)
            )
        assert out.unit_status == ops.WaitingStatus(constants.MSG_INGRESS_NOT_READY)
        assert self._ingress(out, ingress) == {"port": 8080, "scheme": "http"}

    def test_stays_https_when_reconcile_stops_early(
        self, context, container, client_dir, tmp_path
    ):
        with patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED):
            first = context.run(context.on.update_status(), _state(container))
        on_https = _with_conf_from(first, context, container, tmp_path)
        ingress = make_ingress_relation()
        out = context.run(
            context.on.update_status(),
            _state(on_https, relations={ingress}, leader=True, secrets={_TLS_ENABLED}),
        )
        assert out.unit_status == ops.WaitingStatus(constants.MSG_TLS_WAITING)
        assert self._ingress(out, ingress) == {"port": 8443, "scheme": "https"}

    def test_follows_nifi_properties_before_the_marker_exists(
        self, context, container, client_dir, tmp_path
    ):
        """With nifi.properties on HTTPS and no marker, ingress follows nifi.properties."""
        with patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _BOTH_ISSUED):
            first = context.run(context.on.update_status(), _state(container))
        on_https = _with_conf_from(first, context, container, tmp_path)
        ingress = make_ingress_relation()
        out = context.run(
            context.on.update_status(), _state(on_https, relations={ingress}, leader=True)
        )
        assert out.unit_status == ops.WaitingStatus(constants.MSG_TLS_WAITING)
        assert self._ingress(out, ingress) == {"port": 8443, "scheme": "https"}

    @pytest.mark.parametrize(("secrets", "expected"), [((), 8080), ({_TLS_ENABLED}, 8443)])
    def test_unreadable_nifi_properties_uses_the_marker(
        self, context, container, client_dir, secrets, expected
    ):
        read = NifiPropertiesManager.get_nifi_property

        def failing_https_port(container, name):
            if name == "nifi.web.https.port":
                raise ops.pebble.PathError("generic-file-error", "unreadable")
            return read(container, name)

        ingress = make_ingress_relation()
        with patch("charm.NifiPropertiesManager.get_nifi_property", failing_https_port):
            out = context.run(
                context.on.update_status(),
                _state(
                    container,
                    tls_relation=False,
                    relations={ingress},
                    leader=True,
                    secrets=secrets,
                ),
            )
        assert self._ingress(out, ingress)["port"] == expected

    @patch.object(TLSCertificatesRequiresV4, "get_assigned_certificate", _NONE_ISSUED)
    def test_new_pod_with_the_rocks_nifi_properties_uses_the_marker(
        self, context, container, client_dir, tmp_path
    ):
        """The rock ships an HTTP nifi.properties; the charm hasn't written its own yet."""
        conf = tmp_path / "conf"
        conf.mkdir()
        (conf / "nifi.properties").write_text(
            "nifi.web.http.port=8080\nnifi.web.https.host=\nnifi.web.https.port=\n"
        )
        new_pod = dataclasses.replace(
            container,
            mounts={
                "conf": ops.testing.Mount(location=f"{constants.NIFI_HOME}/conf", source=conf)
            },
        )
        ingress = make_ingress_relation()
        out = context.run(
            context.on.update_status(),
            _state(new_pod, relations={ingress}, leader=True, secrets={_TLS_ENABLED}),
        )
        assert out.unit_status == ops.WaitingStatus(constants.MSG_TLS_WAITING)
        assert self._ingress(out, ingress) == {"port": 8443, "scheme": "https"}
        assert "nifi.web.https.port=\n" in (conf / "nifi.properties").read_text()

    def test_new_pod_uses_the_marker(self, context, container, client_dir):
        """Before the workload can be read, HTTPS if NiFi was switched before."""
        offline = dataclasses.replace(container, can_connect=False)
        ingress = make_ingress_relation()
        out = context.run(
            context.on.update_status(),
            _state(offline, relations={ingress}, leader=True, secrets={_TLS_ENABLED}),
        )
        assert self._ingress(out, ingress) == {"port": 8443, "scheme": "https"}
