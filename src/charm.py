#!/usr/bin/env python3
# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Charm the Apache NiFi service."""

import ipaddress
import logging
import os
import socket
import ssl
import time
from pathlib import Path
from urllib.parse import urlparse

import charms.git_integrator.v0.git as git
import ops
from charmlibs.interfaces.oauth import (
    ClientConfig,
    ClientConfigError,
    DataValidationError,
    OAuthRequirer,
)
from charmlibs.interfaces.tls_certificates import (
    Certificate,
    CertificateRequestAttributes,
    Mode,
    PrivateKey,
    ProviderCertificate,
    TLSCertificatesError,
    TLSCertificatesRequiresV4,
)
from charms.traefik_k8s.v2.ingress import IngressPerAppRequirer
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

import constants
from nifi_rest_client import (
    ClientTls,
    NifiAuthError,
    NifiClientError,
    NifiConnectionError,
    NifiRestClient,
    serves_certificate,
)
from properties_manager import NifiPropertiesManager

logger = logging.getLogger(__name__)


def _allows_client_auth(certificate: Certificate) -> bool:
    """Whether the certificate may be used as a TLS client.

    A certificate without an extended key usage list, or with anyExtendedKeyUsage
    in it, may be used for anything.
    """
    cert = x509.load_pem_x509_certificate(str(certificate).encode())
    try:
        usages = cert.extensions.get_extension_for_class(x509.ExtendedKeyUsage).value
    except x509.ExtensionNotFound:
        return True
    return bool(
        {ExtendedKeyUsageOID.CLIENT_AUTH, ExtendedKeyUsageOID.ANY_EXTENDED_KEY_USAGE} & set(usages)
    )


def _subject_is_common_name(certificate: Certificate, common_name: str) -> bool:
    """Whether the subject is just `CN=<common_name>`, plus the library's random ID.

    The library puts the random ID (2.5.4.45) last. NiFi prints the subject in
    reverse, so the ID comes first, and the identity mapping removes it. Any
    other name a provider adds would stay in NiFi's view of the identity.
    """
    cert = x509.load_pem_x509_certificate(str(certificate).encode())
    rdns = [list(rdn) for rdn in cert.subject.rdns]
    if rdns and [a.oid for a in rdns[-1]] == [NameOID.X500_UNIQUE_IDENTIFIER]:
        rdns.pop()
    return [[(a.oid, a.value) for a in rdn] for rdn in rdns] == [
        [(NameOID.COMMON_NAME, common_name)]
    ]


class ExitWithStatusError(Exception):
    """Exception raised to exit reconcile with a specific unit status."""

    def __init__(self, msg: str, status_type):
        super().__init__(str(msg))
        self.msg = str(msg)
        self.status_type = status_type

    @property
    def status(self):
        """Return the Juju unit status represented by this exception."""
        return self.status_type(self.msg)


class NifiK8SOperatorCharm(ops.CharmBase):
    """Charm the Apache NiFi service."""

    def __init__(self, framework: ops.Framework):
        super().__init__(framework)
        self._container = self.unit.get_container(constants.CONTAINER_NAME)
        self._renderer = NifiPropertiesManager()
        self.git_registry = git.GitRequires(
            self,
            constants.GIT_REGISTRY_RELATION,
            callback=self._reconcile,
        )

        # No port here: given one, the library publishes it on every relation
        # event. Reconcile publishes the port and scheme instead, so they can
        # follow a switch to HTTPS.
        self.ingress = IngressPerAppRequirer(
            self,
            relation_name=constants.INGRESS_RELATION,
            strip_prefix=True,
        )

        # Setup after the ingress requirer: the server certificate includes the
        # ingress host, so ingress changes must refresh the requests.
        self.certificates = TLSCertificatesRequiresV4(
            self,
            constants.CERTIFICATES_RELATION,
            certificate_requests=lambda _capabilities=None: self._certificate_requests(),
            mode=Mode.UNIT,
            refresh_events=[self.on.upgrade_charm, self.ingress.on.ready, self.ingress.on.revoked],
        )

        # Reconcile publishes the client config, once the callback URL is known.
        self.oauth = OAuthRequirer(self, relation_name=constants.OAUTH_RELATION)

        for event in [
            self.on[constants.CONTAINER_NAME].pebble_ready,
            # NiFi's ready check fails while NiFi starts and recovers once it's up,
            # so the steps that wait for it run straight away instead of on the
            # next update-status.
            self.on[constants.CONTAINER_NAME].pebble_check_recovered,
            self.on.start,
            self.on.config_changed,
            self.on.update_status,
            self.on.secret_changed,
            self.on[constants.GIT_REGISTRY_RELATION].relation_broken,
            # Reconcile publishes the ingress requirements, on the events the
            # library would publish them on.
            self.on.leader_elected,
            self.on.upgrade_charm,
            # Also needed before the provider sends a URL. When it does, reconcile
            # runs again from `ingress.on.ready`, with the same result.
            self.on[constants.INGRESS_RELATION].relation_changed,
            self.ingress.on.ready,
            self.ingress.on.revoked,
            self.certificates.on.certificate_available,
            self.certificates.on.certificate_denied,
            # Registered after the library's own handlers, so the requests are
            # already sent; reconciling here shows Waiting straight away.
            self.on[constants.CERTIFICATES_RELATION].relation_created,
            self.on[constants.CERTIFICATES_RELATION].relation_changed,
            self.on[constants.CERTIFICATES_RELATION].relation_broken,
            # The library publishes nothing on relation-created, since the client
            # config needs the ingress URL; reconcile publishes it.
            self.on[constants.OAUTH_RELATION].relation_created,
            self.oauth.on.oauth_info_changed,
            self.oauth.on.oauth_info_removed,
        ]:
            self.framework.observe(event, self._reconcile)

    def _configure_git_registry_client(self, client: NifiRestClient) -> None:
        """Configure NiFi flow registry client via REST API using git-registry relation data.

        Raises:
            NifiClientError: If REST API call fails.
            ValueError: If repository URL is invalid.
            ExitWithStatusError(BlockedStatus): If git-integrator uses SSH auth
                (NiFi flow registry clients only support token-based auth)
        """
        connection_info_dict = self.git_registry.get_git_connection_information()
        if not connection_info_dict:
            return

        info = next(iter(connection_info_dict.values()))

        auth_method = getattr(info, "authentication_method", None)
        if auth_method and str(auth_method).lower() == "ssh":
            raise ExitWithStatusError(
                constants.MSG_GIT_REGISTRY_SSH_UNSUPPORTED, ops.BlockedStatus
            )

        client.create_or_update_registry_client(
            name=constants.FLOW_REGISTRY_CLIENT_NAME,
            repository_url=info.repository_url,
            branch=info.tracking_ref or "main",
            token=getattr(info, "credentials_personal_access_token", None),
        )

    def _delete_git_registry_client(self, client: NifiRestClient) -> None:
        """Delete NiFi flow registry client via REST API.

        Best-effort, except when NiFi rejects the charm's identity: that needs the
        operator, so it raises ExitWithStatusError(BlockedStatus).
        """
        try:
            client.delete_registry_client(constants.FLOW_REGISTRY_CLIENT_NAME)
        except NifiAuthError as e:
            logger.error("NiFi API rejected the charm's identity: %s", e)
            raise ExitWithStatusError(constants.MSG_NIFI_API_AUTH_FAILED, ops.BlockedStatus)
        except NifiClientError as e:
            logger.warning("Failed to delete flow registry client (best-effort): %s", e)

    def _reconcile_git_registry(self, client: NifiRestClient) -> None:
        """Reconcile git-registry: configure registry client if relation is ready, else clean up.

        Raises:
            ExitWithStatusError(BlockedStatus): If SSH auth is configured, the API call
                fails, or NiFi doesn't accept the charm's identity.
            ExitWithStatusError(MaintenanceStatus): If NiFi API is not yet reachable.
        """
        if not self.git_registry.relations:
            self._delete_git_registry_client(client)
            return

        try:
            self._configure_git_registry_client(client)
        except NifiConnectionError as e:
            logger.warning("NiFi API not reachable yet, Juju will retry on next hook: %s", e)
            raise ExitWithStatusError(constants.MSG_NIFI_STARTING, ops.MaintenanceStatus)
        except NifiAuthError as e:
            logger.error("NiFi API rejected the charm's identity: %s", e)
            raise ExitWithStatusError(constants.MSG_NIFI_API_AUTH_FAILED, ops.BlockedStatus)
        except NifiClientError as e:
            logger.exception("Failed to configure flow registry client: %s", e)
            raise ExitWithStatusError(constants.MSG_GIT_REGISTRY_API_ERROR, ops.BlockedStatus)
        except ValueError as e:
            logger.exception("Failed to configure flow registry client: %s", e)
            raise ExitWithStatusError(str(e), ops.BlockedStatus)

    def _check_git_registry(self) -> None:
        """If a git-registry relation exists but is not yet ready, raise."""
        if self.git_registry.relations and not self.git_registry.is_ready():
            raise ExitWithStatusError(constants.MSG_GIT_REGISTRY_NOT_READY, ops.WaitingStatus)

    def _open_port_and_publish_ingress(self, https: bool) -> None:
        """Open NiFi's web port and send it, with the scheme, to the ingress provider.

        `https` must be what NiFi serves now, so the ingress provider never calls
        HTTPS before NiFi is switched.

        The port is opened first: the library tells the provider whether it is open.
        Only the leader writes the port and scheme; every unit writes its address.
        In early hooks Juju may not have an address for the unit yet; a later
        hook publishes then.
        """
        port = constants.NIFI_HTTPS_PORT if https else constants.NIFI_PORT
        self.unit.set_ports(port)
        binding = self.model.get_binding(constants.INGRESS_RELATION)
        if binding is None or binding.network.bind_address is None:
            return
        self.ingress.provide_ingress_requirements(scheme="https" if https else "http", port=port)

    def _serving_https(self) -> bool:
        """Whether NiFi serves HTTPS, or will once this unit's files are written.

        True if nifi.properties has the HTTPS port, or if HTTPS was enabled before:
        a new pod starts with the rock's HTTP nifi.properties until the charm
        writes its own.
        """
        try:
            if self._container.can_connect() and NifiPropertiesManager.get_nifi_property(
                self._container, "nifi.web.https.port"
            ):
                return True
        except ops.pebble.Error as e:
            logger.warning("Cannot read nifi.properties; using the TLS marker: %s", e)
        return self._tls_enabled()

    def _check_ingress(self) -> None:
        """If an ingress relation exists but no URL has been published yet, raise.

        On revoke the relation is already excluded from the model, so this does
        not stall the reconcile that clears the proxy properties.
        """
        if self.model.get_relation(constants.INGRESS_RELATION) and not self.ingress.url:
            raise ExitWithStatusError(constants.MSG_INGRESS_NOT_READY, ops.WaitingStatus)

    def _ingress_proxy_settings(self) -> tuple[str, str]:
        """Derive (nifi.web.proxy.host, nifi.web.proxy.context.path) from the ingress URL.

        Both are empty when there is no ingress.
        """
        url = self.ingress.url
        if not url:
            return "", ""

        parsed = urlparse(url)
        if not parsed.hostname:
            return "", ""

        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        return f"{parsed.hostname}:{port}", parsed.path.rstrip("/")

    def _oidc_redirect_uri(self) -> str:
        """NiFi's OIDC callback URL behind the ingress, with the port written out.

        NiFi sends the URL it builds from the proxy host and context path, always
        with the port, and the provider compares it byte for byte with this one.

        Raises:
            ExitWithStatusError(BlockedStatus): Without ingress, or if the ingress URL
                isn't HTTPS (NiFi's login cookies are HTTPS only). A pending URL is
                reported by `_check_ingress`, which runs first.
        """
        if not self.model.get_relation(constants.INGRESS_RELATION):
            raise ExitWithStatusError(constants.MSG_OAUTH_REQUIRES_INGRESS, ops.BlockedStatus)
        if urlparse(self.ingress.url or "").scheme != "https":
            raise ExitWithStatusError(
                constants.MSG_OAUTH_REQUIRES_HTTPS_INGRESS, ops.BlockedStatus
            )
        proxy_host, proxy_context_path = self._ingress_proxy_settings()
        return f"https://{proxy_host}{proxy_context_path}{constants.OIDC_CALLBACK_PATH}"

    def _register_oauth_client(self, redirect_uri: str) -> None:
        """Publish the OAuth client config, from the leader only.

        It goes in the application databag, which only the leader can write.
        Every unit validates it, so they all report a config the provider can't use.

        Raises:
            ExitWithStatusError(BlockedStatus): If the config is invalid.
        """
        config = ClientConfig(
            # One URI: the library publishes it as a plain string, which providers
            # before oauth 1.2 require.
            redirect_uri=redirect_uri,
            scope=constants.OAUTH_SCOPE,
            grant_types=list(constants.OAUTH_GRANT_TYPES),
            token_endpoint_auth_method=constants.OAUTH_TOKEN_ENDPOINT_AUTH_METHOD,
        )
        try:
            config.validate()
            if self.unit.is_leader():
                self.oauth.update_client_config(config)
        except ClientConfigError as e:
            logger.error("Invalid OAuth client config: %s", e)
            raise ExitWithStatusError(
                constants.MSG_OAUTH_INVALID_CLIENT_CONFIG, ops.BlockedStatus
            ) from e

    def _check_oauth_provider_info(self) -> None:
        """Check the provider has registered the client, reading its data afresh.

        The library reads the client secret with refresh=True, so a rotated secret
        is picked up. A provider that names no groups claim (Hydra before the
        charmlibs oauth library) doesn't hold anything up: NiFi uses `groups`.

        Raises:
            ExitWithStatusError: Waiting until the provider has registered the
                client; Blocked if its data or the client secret can't be read.
        """
        try:
            info = self.oauth.get_provider_info()
        except (DataValidationError, ops.ModelError, KeyError) as e:
            logger.error("Cannot read the OAuth provider data: %s", e)
            raise ExitWithStatusError(
                constants.MSG_OAUTH_INVALID_PROVIDER_DATA, ops.BlockedStatus
            ) from e
        if not info or not info.client_id or not info.client_secret:
            raise ExitWithStatusError(constants.MSG_OAUTH_WAITING_CLIENT, ops.WaitingStatus)

    def _reconcile_oauth(self, https: bool) -> ExitWithStatusError | None:
        """Register the OAuth client, and check the provider has registered it.

        Problems are returned rather than raised, so they don't hold back the
        rest of reconcile.

        Returns:
            The status to report last, or None.
        """
        if not self.model.get_relation(constants.OAUTH_RELATION):
            return None
        # If a prerequisite goes away, the last published client config stays in
        # the databag. Clearing it wouldn't unregister the client (only removing
        # the relation does), and the next registration overwrites it
        try:
            if not self.model.get_relation(constants.CERTIFICATES_RELATION):
                raise ExitWithStatusError(constants.MSG_OAUTH_REQUIRES_TLS, ops.BlockedStatus)
            self._register_oauth_client(self._oidc_redirect_uri())
            if https:
                # Until then, the TLS status says what's missing.
                self._check_oauth_provider_info()
        except ExitWithStatusError as e:
            return e
        return None

    @staticmethod
    def _fit_common_name(full: str, short: str) -> str | None:
        """Return the first name that fits a certificate's common name, or None.

        X.509 limits the common name to 64 characters. The short form swaps the
        model name for the start of the model UUID, so it stays unique, stays
        under svc.cluster.local (which Vault allows), and never changes.

        Limitations:
        - The short form isn't a DNS name. That's fine for TLS, since clients
          check the SANs, which always hold the full names.
        - Don't change this rule once released: the charm's identity is seeded
          in NiFi as its first admin, and a different name would lock the charm out.
        - None means even the short form is too long. The charm's identity is
          len(app) + len(model) + 25 characters in full and len(app) + 33 short,
          so it fails only when the app name is over 31 characters and app plus
          model is over 39. The server name (pod FQDN) is 2 * len(app) + len(model)
          + 32 in full and len(app) + 29 short, so it fails only for app names over
          35. Juju can't rename an application, so the only fix is redeploying with
          a shorter name.
        """
        for name in (full, short):
            if len(name) <= constants.TLS_COMMON_NAME_MAX_LENGTH:
                return name
        return None

    def _server_certificate_request(self) -> CertificateRequestAttributes | None:
        """NiFi's server certificate: the pod FQDN as common name, plus its other names.

        All names stay in the SANs, whatever the common name. The library's random
        ID stays in the subject (the default): without it a renewal sends the same
        request again and the provider never re-issues. None if no name fits.

        Limitation: the ingress host is a SAN, so the provider must allow it too.
        A Vault role needs the public parent domain (and pki_allow_ip_sans for an
        IP host); otherwise it denies the request and the unit goes Blocked.
        """
        pod_fqdn = socket.getfqdn()
        unit_host = self.unit.name.replace("/", "-")
        common_name = self._fit_common_name(
            pod_fqdn, f"{unit_host}.{self.model.uuid[:8]}.svc.cluster.local"
        )
        if not common_name:
            return None
        sans_dns = {pod_fqdn, f"{self.app.name}.{self.model.name}.svc.cluster.local"}
        sans_ip: set[str] = set()

        ingress_host = urlparse(self.ingress.url).hostname if self.ingress.url else None
        if ingress_host:
            try:
                ipaddress.ip_address(ingress_host)
                sans_ip.add(ingress_host)
            except ValueError:
                sans_dns.add(ingress_host)

        return CertificateRequestAttributes(
            common_name=common_name,
            sans_dns=sans_dns,
            sans_ip=sans_ip or None,
        )

    def _charm_identity_request(self) -> CertificateRequestAttributes | None:
        """The charm's client certificate, used later to call NiFi's API over HTTPS.

        The name is under svc.cluster.local. Every unit requests the same name.
        It is seeded as NiFi's first admin, so it depends only on the app and
        model, which never change. None if no name fits.
        """
        common_name = self._fit_common_name(
            f"charm.{self.app.name}.{self.model.name}.svc.cluster.local",
            f"charm.{self.app.name}.{self.model.uuid[:8]}.svc.cluster.local",
        )
        return CertificateRequestAttributes(common_name=common_name) if common_name else None

    def _charm_identity(self) -> str | None:
        """The charm's name in NiFi, seeded as its first admin.

        It's the name NiFi will compare against once it serves HTTPS and its
        identity mapping removes the library's random ID from the certificate
        subject. None without the certificates relation, or if either
        certificate name doesn't fit (the unit is then Blocked and never gets
        the certificate this identity is for).
        """
        if not self.model.get_relation(constants.CERTIFICATES_RELATION):
            return None
        requests = self._certificate_requests()
        if not requests:
            return None
        _, identity = requests
        return f"CN={identity.common_name}"

    def _certificate_requests(self) -> list[CertificateRequestAttributes]:
        """Both requests, or none if either name doesn't fit.

        The unit goes Blocked when one doesn't fit, so sending the other would
        only get a certificate issued for a unit that can't use it.
        """
        server = self._server_certificate_request()
        identity = self._charm_identity_request()
        if server is None or identity is None:
            return []
        return [server, identity]

    def _certificate_request_error(self, request: CertificateRequestAttributes) -> str | None:
        """Return the provider's error for one of this unit's requests, if it was denied.

        The library never re-sends a denied request with the same names. Recovery
        relies on the provider retrying it. A provider that doesn't retry
        needs the relation removed and added again.
        """
        for requirer_csr in self.certificates.get_csrs_from_requirer_relation_data():
            csr = requirer_csr.certificate_signing_request
            if CertificateRequestAttributes.from_csr(csr, requirer_csr.is_ca) != request:
                continue
            error = self.certificates.get_request_error(csr)
            if error:
                return error.error.message
        return None

    def _client_tls_dir(self) -> Path:
        # In the charm container, under the unit's agent directory. It isn't on a
        # volume, so a new pod starts without it; reconcile writes it again from
        # the library's secrets.
        return Path(self.charm_dir).parent / constants.CLIENT_TLS_DIR_NAME

    def _push_if_changed(self, path: str, content: str, permissions: int) -> bool:
        """Push a file to the workload only when its content or mode differs.

        Returns True if the content changed. A mode-only fix returns False, so
        it doesn't restart NiFi.
        """
        exists = self._container.exists(path)
        same_content = exists and self._container.pull(path).read() == content
        if same_content and self._container.list_files(path)[0].permissions == permissions:
            return False
        self._container.push(
            path,
            content,
            user=constants.WORKLOAD_USER,
            group=constants.WORKLOAD_GROUP,
            permissions=permissions,
            make_dirs=True,
        )
        return not same_content

    @staticmethod
    def _cert_with_intermediates(cert: ProviderCertificate) -> str:
        """The leaf followed by any intermediates, without the CA.

        ca.pem may hold only the root, so a peer can only build the chain
        if the intermediates are sent with the leaf.
        """
        leaf, ca = str(cert.certificate), str(cert.ca)
        intermediates = [str(c) for c in cert.chain if str(c) not in (leaf, ca)]
        return "\n".join([leaf, *intermediates]) + "\n"

    def _write_server_tls_files(self, cert: ProviderCertificate, key: PrivateKey) -> None:
        """Write NiFi's certificate (with intermediates), key and CA to the workload.

        Renewals keep the same file names, so NiFi can reload them in place.
        """
        # If NiFi reloads between these writes, the next write makes it reload
        # again; `_ensure_served_certificate` restarts NiFi if it never reloads.
        try:
            self._push_if_changed(constants.TLS_KEY_PATH, f"{key}\n", 0o600)
            self._push_if_changed(
                constants.TLS_CERT_PATH, self._cert_with_intermediates(cert), 0o644
            )
            self._push_if_changed(constants.TLS_CA_PATH, f"{cert.ca}\n", 0o644)
        except ops.pebble.Error as e:
            logger.exception("Failed to write TLS files: %s", e)
            raise ExitWithStatusError(constants.MSG_TLS_WRITE_FAILED, ops.BlockedStatus)

    def _write_client_files(self, files: list[tuple[str, str, int]]) -> None:
        """Write (name, content, mode) files to the client TLS dir in the charm container."""
        directory = self._client_tls_dir()
        try:
            directory.mkdir(mode=0o700, exist_ok=True)
            for name, content, mode in files:
                path = directory / name
                if path.exists() and path.read_text() == content:
                    continue
                # Create the file with its final mode, so the key is never readable by others.
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
                with os.fdopen(fd, "w") as f:
                    f.write(content)
                path.chmod(mode)
        except OSError as e:
            logger.exception("Failed to write the charm's client TLS files: %s", e)
            raise ExitWithStatusError(constants.MSG_TLS_WRITE_FAILED, ops.BlockedStatus)

    def _write_client_tls_files(self, cert: ProviderCertificate, key: PrivateKey) -> None:
        """Write the charm's client certificate (with intermediates), key and CA.

        They stay in the charm container only.
        """
        self._write_client_files(
            [
                ("cert.pem", self._cert_with_intermediates(cert), 0o644),
                ("key.pem", f"{key}\n", 0o600),
                ("ca.pem", f"{cert.ca}\n", 0o644),
            ]
        )

    def _tls_files_written(self, relation: ops.Relation) -> bool:
        """Whether both sets of files were written from this relation's certificates.

        Files from an earlier relation may still be on disk, but they don't count:
        after the relation is added again, possibly with another provider, the
        unit waits until the new certificates are written.
        """
        directory = self._client_tls_dir()
        marker = directory / constants.TLS_RELATION_ID_FILE
        workload_files = (constants.TLS_CERT_PATH, constants.TLS_KEY_PATH, constants.TLS_CA_PATH)
        return (
            all(self._container.exists(path) for path in workload_files)
            and all((directory / name).exists() for name in ("cert.pem", "key.pem", "ca.pem"))
            and marker.exists()
            and marker.read_text() == str(relation.id)
        )

    @staticmethod
    def _check_issued_certificates(
        server_cert: ProviderCertificate | None,
        identity_cert: ProviderCertificate | None,
        identity_request: CertificateRequestAttributes,
    ) -> None:
        """Check that NiFi will accept the issued certificates, before writing them.

        Raises:
            ExitWithStatusError(BlockedStatus): If a certificate's extended key usage
                leaves out client authentication (NiFi rejects it as a client), or the
                provider changed the charm certificate's subject (NiFi would see a
                different name from the seeded admin, and refuse every API call).
        """
        for which, issued in (("server", server_cert), ("charm", identity_cert)):
            if issued and not _allows_client_auth(issued.certificate):
                raise ExitWithStatusError(
                    constants.MSG_TLS_NO_CLIENT_AUTH.format(which=which), ops.BlockedStatus
                )
        if identity_cert and not _subject_is_common_name(
            identity_cert.certificate, identity_request.common_name
        ):
            raise ExitWithStatusError(constants.MSG_TLS_SUBJECT_CHANGED, ops.BlockedStatus)

    def _reconcile_tls(self, relation: ops.Relation) -> bool:
        """Check and write this relation's certificates, once issued.

        Returns whether both sets of files are written for this relation. A
        renewal also leaves a request pending for a while; the current files
        stay valid then, so this stays True.

        Raises:
            ExitWithStatusError(BlockedStatus): If the names can't fit a certificate,
                the provider denied a request, sent a certificate that can't be read,
                or an issued certificate fails `_check_issued_certificates`.
        """
        server_request = self._server_certificate_request()
        identity_request = self._charm_identity_request()
        if server_request is None or identity_request is None:
            raise ExitWithStatusError(constants.MSG_TLS_NAME_TOO_LONG, ops.BlockedStatus)
        for request in (server_request, identity_request):
            reason = self._certificate_request_error(request)
            if reason:
                raise ExitWithStatusError(
                    constants.MSG_TLS_DENIED.format(reason=reason), ops.BlockedStatus
                )

        try:
            server_cert, server_key = self.certificates.get_assigned_certificate(server_request)
            identity_cert, identity_key = self.certificates.get_assigned_certificate(
                identity_request
            )
        except TLSCertificatesError as e:
            logger.error("Cannot read the certificates from the TLS provider: %s", e)
            raise ExitWithStatusError(constants.MSG_TLS_INVALID_CERTIFICATE, ops.BlockedStatus)
        self._check_issued_certificates(server_cert, identity_cert, identity_request)

        if server_cert and server_key:
            self._write_server_tls_files(server_cert, server_key)
        if identity_cert and identity_key:
            self._write_client_tls_files(identity_cert, identity_key)
        if server_cert and identity_cert:
            self._write_client_files([(constants.TLS_RELATION_ID_FILE, str(relation.id), 0o644)])

        return self._tls_files_written(relation)

    def _tls_enabled(self) -> bool:
        """Whether NiFi was switched to HTTPS before, so it must never go back to HTTP."""
        try:
            self.model.get_secret(label=constants.TLS_ENABLED_SECRET_LABEL)
        except ops.SecretNotFoundError:
            return False
        return True

    def _mark_tls_enabled(self) -> None:
        """Record that NiFi is switched to HTTPS, as an app secret every unit can read.

        A secret rather than peer data, since the charm has no peer relation.
        Recorded right after the switch, before NiFi answers over HTTPS, so a
        replaced pod never comes back on HTTP.
        """
        if self.unit.is_leader() and not self._tls_enabled():
            self.app.add_secret(
                {"enabled": "true"},
                label=constants.TLS_ENABLED_SECRET_LABEL,
                description="NiFi is switched to HTTPS; the charm never goes back to HTTP",
            )

    def _decide_https(self) -> tuple[bool, ExitWithStatusError | None]:
        """Write this unit's TLS files and return whether NiFi should serve HTTPS.

        Once NiFi is switched to HTTPS it never goes back, so a TLS problem stops
        reconcile here. On HTTP, the problem is returned instead, to report after
        HTTP is set up.

        Returns:
            Whether to serve HTTPS, and the TLS status to report last (or None).

        Raises:
            ExitWithStatusError: On HTTPS only: Blocked if the relation is gone or
                `_reconcile_tls` blocks, Waiting until this unit's files are written.
        """
        relation = self.model.get_relation(constants.CERTIFICATES_RELATION)
        if not relation:
            if self._serving_https():
                raise ExitWithStatusError(constants.MSG_TLS_CANNOT_DISABLE, ops.BlockedStatus)
            return False, None
        try:
            if self._reconcile_tls(relation):
                return True, None
            tls_status = ExitWithStatusError(constants.MSG_TLS_WAITING, ops.WaitingStatus)
        except ExitWithStatusError as e:
            tls_status = e
        if self._serving_https():
            raise tls_status
        return False, tls_status

    def _nifi_api_client(self, https: bool) -> NifiRestClient:
        """A client for NiFi's API: HTTP on localhost, or HTTPS with the charm's certificate.

        Over HTTPS it calls the pod FQDN, the name on NiFi's certificate.
        """
        if not https:
            return NifiRestClient(f"http://localhost:{constants.NIFI_PORT}")
        directory = self._client_tls_dir()
        return NifiRestClient(
            f"https://{socket.getfqdn()}:{constants.NIFI_HTTPS_PORT}",
            tls=ClientTls(
                ca=directory / "ca.pem", cert=directory / "cert.pem", key=directory / "key.pem"
            ),
        )

    def _check_charm_identity(self, client: NifiRestClient) -> None:
        """Check NiFi sees the charm as the seeded admin, not as anonymous or another name.

        Raises:
            ExitWithStatusError(MaintenanceStatus): If NiFi isn't answering yet.
            ExitWithStatusError(BlockedStatus): If NiFi rejects the charm's certificate
                or gives it another identity.
        """
        try:
            identity = client.current_identity()
        except NifiConnectionError as e:
            logger.warning("NiFi API not reachable yet, Juju will retry on next hook: %s", e)
            raise ExitWithStatusError(constants.MSG_NIFI_STARTING, ops.MaintenanceStatus)
        except NifiAuthError as e:
            logger.error("NiFi API rejected the charm's identity: %s", e)
            raise ExitWithStatusError(constants.MSG_NIFI_API_AUTH_FAILED, ops.BlockedStatus)
        except NifiClientError as e:
            logger.exception("Failed to get the charm's identity from NiFi: %s", e)
            raise ExitWithStatusError(constants.MSG_NIFI_API_ERROR, ops.BlockedStatus)
        expected = self._charm_identity()
        if identity != expected:
            logger.error("NiFi sees the charm as %r, expected %r", identity, expected)
            raise ExitWithStatusError(constants.MSG_NIFI_API_AUTH_FAILED, ops.BlockedStatus)

    def _rotate_sensitive_key(self, event) -> str | None:
        """Run nifi.sh key rotation if *event* is a secret-changed for our key.

        Returns the new key once nifi.sh has applied it; otherwise None.

        If this pod's nifi.properties has no key yet (e.g. a new pod waiting for
        its TLS files), nifi.sh has nothing to rotate from. If the current revision
        is a valid key, the flow may already use it, so the event is deferred:
        reconcile writes the current key first. Otherwise nothing used it, so the
        new revision is taken and written as on first boot.

        Raises:
            ExitWithStatusError(BlockedStatus): If the secret can't be read, the new
                key is too short, or nifi.sh fails.
        """
        if not isinstance(event, ops.SecretChangedEvent):
            return None
        if event.secret.id != self.config.get(constants.SENSITIVE_PROPS_KEY_CONFIG):
            return None

        try:
            current_key = NifiPropertiesManager.get_nifi_property(
                self._container, "nifi.sensitive.props.key"
            )
        except ops.pebble.Error as e:
            logger.warning("Cannot read nifi.properties; deferring the key rotation: %s", e)
            event.defer()
            return None
        if not current_key:
            try:
                self._get_sensitive_props_key()
            except ExitWithStatusError:
                logger.info("Current sensitive props key was never usable; taking the new one")
                self._refresh_sensitive_key_secret(event.secret)
                return None
            logger.info("No sensitive props key in nifi.properties yet; deferring the rotation")
            event.defer()
            return None

        # The tracked revision must always be the key the flow uses, so only take
        # the new one once nifi.sh has applied it.
        try:
            content = event.secret.peek_content()
        except (ops.SecretNotFoundError, ops.ModelError) as e:
            logger.exception("Failed to read sensitive-props-key secret: %s", e)
            raise ExitWithStatusError(constants.MSG_SENSITIVE_KEY_INVALID, ops.BlockedStatus)
        new_key = content.get(constants.SENSITIVE_PROPS_KEY_FIELD, "")
        if len(new_key) < constants.SENSITIVE_PROPS_KEY_MIN_LENGTH:
            raise ExitWithStatusError(constants.MSG_SENSITIVE_KEY_TOO_SHORT, ops.BlockedStatus)
        if new_key == current_key:
            self._refresh_sensitive_key_secret(event.secret)
            return None

        try:
            self._container.stop(constants.SERVICE_NAME)
            self._container.exec(
                [f"{constants.NIFI_HOME}/bin/nifi.sh", "set-sensitive-properties-key", new_key],
                user=constants.WORKLOAD_USER,
                group=constants.WORKLOAD_GROUP,
            ).wait_output()
        except ops.pebble.Error as e:
            logger.exception("Failed to rotate sensitive props key: %s", e)
            raise ExitWithStatusError(constants.MSG_KEY_ROTATION_FAILED, ops.BlockedStatus)
        self._refresh_sensitive_key_secret(event.secret)
        return new_key

    @staticmethod
    def _refresh_sensitive_key_secret(secret: ops.Secret) -> None:
        """Track the latest revision of the sensitive-props-key secret."""
        try:
            secret.get_content(refresh=True)
        except (ops.SecretNotFoundError, ops.ModelError) as e:
            logger.exception("Failed to refresh sensitive-props-key secret: %s", e)
            raise ExitWithStatusError(constants.MSG_SENSITIVE_KEY_INVALID, ops.BlockedStatus)

    def _start_after_rotation(self) -> None:
        """Start NiFi again when reconcile stops after a key rotation stopped it.

        nifi.sh already wrote the new key to nifi.properties, so NiFi can start as is.
        """
        try:
            self._container.start(constants.SERVICE_NAME)
        except ops.pebble.Error as e:
            logger.exception("Failed to start NiFi after key rotation: %s", e)

    def _check_pebble_connection(self) -> None:
        """Verify connection to the container; otherwise raise."""
        if not self._container.can_connect():
            raise ExitWithStatusError(constants.MSG_PEBBLE_NOT_READY, ops.MaintenanceStatus)

    def _resolve_secret_field(self, config_key: str, field_name: str) -> str:
        """Read a field from the Juju user secret referenced by a config option.

        Args:
            config_key: The charm config option holding the secret URI.
            field_name: The expected field inside the secret content.

        Returns:
            The secret field value.

        Raises:
            ExitWithStatusError(BlockedStatus): If the config is unset, the
                secret is unreadable, or the field is missing/empty.
        """
        secret_id = self.config.get(config_key)
        if not secret_id:
            raise ExitWithStatusError(constants.MSG_SENSITIVE_KEY_MISSING, ops.BlockedStatus)
        try:
            content = self.model.get_secret(id=secret_id).get_content()
        except (ops.SecretNotFoundError, ops.ModelError) as e:
            logger.exception("Failed to read '%s' secret: %s", config_key, e)
            raise ExitWithStatusError(constants.MSG_SENSITIVE_KEY_INVALID, ops.BlockedStatus)

        value = content.get(field_name, "")
        if not value:
            raise ExitWithStatusError(constants.MSG_SENSITIVE_KEY_INVALID, ops.BlockedStatus)
        return value

    def _get_sensitive_props_key(self) -> str:
        """Resolve nifi.sensitive.props.key from the configured Juju user secret.

        Once nifi.properties has been written to disk, the key is read from the
        existing file rather than from the secret. This ensures reconcile ignores
        any secret updates that were not routed through the deliberate rotation
        flow (see _rotate_sensitive_key), which is the only path allowed to
        change the key in place — an unmanaged change would leave NiFi unable
        to decrypt existing flows.

        Raises:
            ExitWithStatusError(BlockedStatus): if the secret is unset, unreadable,
                missing the expected field, or shorter than the minimum length
                (applies only on first boot before the file exists on disk).
            ExitWithStatusError(MaintenanceStatus): if nifi.properties exists but
                cannot be read due to I/O or permission errors.
        """
        try:
            existing = NifiPropertiesManager.get_nifi_property(
                self._container, "nifi.sensitive.props.key"
            )
        except ops.pebble.Error as e:
            logger.exception("Cannot read nifi.properties from workload: %s", e)
            raise ExitWithStatusError(constants.MSG_PROPERTY_READ_ERROR, ops.MaintenanceStatus)

        if existing:
            return existing

        key = self._resolve_secret_field(
            constants.SENSITIVE_PROPS_KEY_CONFIG,
            constants.SENSITIVE_PROPS_KEY_FIELD,
        )
        if len(key) < constants.SENSITIVE_PROPS_KEY_MIN_LENGTH:
            raise ExitWithStatusError(constants.MSG_SENSITIVE_KEY_TOO_SHORT, ops.BlockedStatus)
        return key

    # TODO: Refactor to potentially remove this method once nifi rock is available.
    def _ensure_storage_dirs(self) -> None:
        """Create NiFi storage subdirectories if they don't already exist.

        Juju mounts the storage volumes group-owned by the rootless fs group
        (gid 170) and group-writable, and the workload runs as _daemon_ with
        that supplemental group, so the repositories are writable without any
        privileged chown (which a non-root Pebble could not perform anyway).
        """
        dirs = [
            f"{constants.DATA_DIR}/database_repository",
            f"{constants.DATA_DIR}/flowfile_repository",
            f"{constants.DATA_DIR}/conf",
            constants.CONTENT_REPO_DIR,
            constants.PROVENANCE_REPO_DIR,
        ]
        try:
            for d in dirs:
                if not self._container.exists(d):
                    self._container.make_dir(
                        d,
                        user=constants.WORKLOAD_USER,
                        group=constants.WORKLOAD_GROUP,
                        make_parents=True,
                    )
        except ops.pebble.Error as e:
            logger.exception("Failed to create storage directories: %s", e)
            raise ExitWithStatusError(constants.MSG_CONFIG_WRITE_FAILED, ops.BlockedStatus)

    def _write_nifi_properties(
        self, sensitive_props_key: str | None = None, https_host: str = ""
    ) -> bool:
        """Write nifi.properties to the workload container.

        Args:
            sensitive_props_key: Key to render, supplied by the rotation flow.
                Resolved from disk or the configured secret when not given.
            https_host: The pod FQDN to serve HTTPS on; empty for HTTP.

        Returns True if the file was created or updated, False if unchanged.
        """
        if sensitive_props_key is None:
            sensitive_props_key = self._get_sensitive_props_key()
        proxy_host, proxy_context_path = self._ingress_proxy_settings()
        try:
            rendered = self._renderer.render_nifi_properties(
                sensitive_props_key=sensitive_props_key,
                proxy_host=proxy_host,
                proxy_context_path=proxy_context_path,
                https_host=https_host,
            )
        except RuntimeError as e:
            logger.exception("Failed to render nifi.properties: %s", e)
            raise ExitWithStatusError(constants.MSG_CONFIG_WRITE_FAILED, ops.BlockedStatus)

        # 0600: it holds the sensitive properties key and, with OIDC, the client secret.
        try:
            # nifi.sh rewrites the file with a final newline; that alone isn't a change.
            if self._container.exists(constants.NIFI_PROPERTIES_PATH):
                current = self._container.pull(constants.NIFI_PROPERTIES_PATH).read()
                if current.rstrip("\n") == rendered.rstrip("\n"):
                    rendered = current
            return self._push_if_changed(constants.NIFI_PROPERTIES_PATH, rendered, 0o600)
        except ops.pebble.Error as e:
            logger.exception("Failed to write nifi.properties: %s", e)
            raise ExitWithStatusError(constants.MSG_CONFIG_WRITE_FAILED, ops.BlockedStatus)

    def _write_authorizers_xml(self) -> bool:
        """Write authorizers.xml, with the charm identity as first admin.

        Returns True if its content changed.

        Only with the certificates relation. NiFi reads it only once it serves
        HTTPS, and seeds the identity only while its users and authorizations
        files are empty, so it must be on disk before then. Without the
        relation an existing file is left alone; NiFi ignores it over HTTP.
        """
        charm_identity = self._charm_identity()
        if charm_identity is None:
            return False
        try:
            rendered = self._renderer.render_authorizers_xml(charm_identity)
            return self._push_if_changed(constants.AUTHORIZERS_XML_PATH, rendered, 0o644)
        except (RuntimeError, ops.pebble.Error) as e:
            logger.exception("Failed to write authorizers.xml: %s", e)
            raise ExitWithStatusError(constants.MSG_CONFIG_WRITE_FAILED, ops.BlockedStatus)

    def _write_state_management_xml(self) -> None:
        """Write state-management.xml to the workload container if not already present.

        The contents are static; no diffing is needed.
        """
        try:
            rendered_xml = self._renderer.render_state_management_xml()
        except RuntimeError as e:
            logger.exception("Failed to render state-management.xml: %s", e)
            raise ExitWithStatusError(constants.MSG_CONFIG_WRITE_FAILED, ops.BlockedStatus)

        try:
            if self._container.exists(constants.STATE_MANAGEMENT_XML_PATH):
                return

            self._container.push(
                constants.STATE_MANAGEMENT_XML_PATH,
                rendered_xml,
                user=constants.WORKLOAD_USER,
                group=constants.WORKLOAD_GROUP,
                make_dirs=True,
            )
        except ops.pebble.Error as e:
            logger.exception("Failed to write state-management.xml: %s", e)
            raise ExitWithStatusError(constants.MSG_CONFIG_WRITE_FAILED, ops.BlockedStatus)

    def _service_is_running(self) -> bool:
        """Check if the NiFi pebble service is currently running.

        Returns False on first boot before the layer has been applied,
        when get_service() raises ModelError because the service is not yet
        registered in the pebble plan.
        """
        try:
            return self._container.get_service(constants.SERVICE_NAME).is_running()
        except ops.ModelError:
            return False

    def _pebble_layer(self, https_host: str = "") -> ops.pebble.LayerDict:
        """Define the Pebble layer for the NiFi workload.

        Args:
            https_host: The pod FQDN when NiFi serves HTTPS. The ready check is
                then TCP on the HTTPS port at that name, since NiFi listens only
                there and Pebble's HTTP check can't trust a private CA. Empty for
                HTTP, checked over HTTP on localhost as before.
        """
        if https_host:
            ready_check: ops.pebble.CheckDict = {
                "tcp": {"port": constants.NIFI_HTTPS_PORT, "host": https_host}
            }
        else:
            ready_check = {"http": {"url": f"http://localhost:{constants.NIFI_PORT}/nifi/"}}
        return {
            "services": {
                constants.SERVICE_NAME: {
                    "override": "replace",
                    "summary": "Apache NiFi",
                    "command": f"{constants.NIFI_HOME}/bin/nifi.sh run",
                    "startup": "enabled",
                    "user": constants.WORKLOAD_USER,
                    "group": constants.WORKLOAD_GROUP,
                    "kill-delay": constants.NIFI_KILL_DELAY,
                    # override: replace wipes the rock's baked service environment,
                    # so it is redeclared here. JAVA_HOME is required or nifi.sh
                    # cannot find Java (the rock does not register the java
                    # alternative on PATH). NIFI_LOG_DIR + NIFI_OVERRIDE_NIFIENV
                    # keep logs on /var/log/nifi; without the override
                    # flag nifi-env.sh ignores NIFI_LOG_DIR and logs to
                    # $NIFI_HOME/logs instead.
                    "environment": {
                        "JAVA_HOME": constants.JAVA_HOME,
                        "NIFI_HOME": constants.NIFI_HOME,
                        "NIFI_LOG_DIR": constants.NIFI_LOG_DIR,
                        "NIFI_OVERRIDE_NIFIENV": "true",
                    },
                }
            },
            "checks": {
                constants.READY_CHECK_NAME: {
                    "override": "replace",
                    "level": "ready",
                    "startup": "enabled",
                    "threshold": 3,
                    **ready_check,
                }
            },
        }

    def _add_layer_and_replan(self, restart: bool = False, https_host: str = "") -> None:
        """Add the Pebble layer and replan services.

        The service starts automatically after replanning as startup is enabled.

        Args:
            restart: If True, restart the service instead of replanning to avoid
                a double-restart (replan restarts a running service when the plan
                changes; an explicit restart on top would start it a second time).
            https_host: The pod FQDN when NiFi serves HTTPS (see `_pebble_layer`).

        Raises:
            ExitWithStatusError: If replanning or restarting fails.
        """
        self._container.add_layer(
            constants.SERVICE_NAME, self._pebble_layer(https_host), combine=True
        )
        try:
            if restart:
                self._container.restart(constants.SERVICE_NAME)
            else:
                self._container.replan()
        except ops.pebble.Error as e:
            logger.exception("Pebble (re)start failed: %s", e)
            raise ExitWithStatusError(constants.MSG_SERVICE_START_FAILED, ops.BlockedStatus)

    def _check_nifi_ready(self) -> None:
        """Verify NiFi's ready check is up; raise if NiFi is still starting."""
        check = self._container.get_checks(constants.READY_CHECK_NAME).get(
            constants.READY_CHECK_NAME
        )
        if not (check and check.status == ops.pebble.CheckStatus.UP):
            raise ExitWithStatusError(constants.MSG_NIFI_STARTING, ops.MaintenanceStatus)

    def _ensure_served_certificate(self) -> None:
        """Make sure NiFi serves the certificate on disk, restarting it if not.

        NiFi reloads its certificate files when they change, but misses a change
        made while it is starting and keeps serving the old certificate. A recent
        change is first given time to reload.

        Raises:
            ExitWithStatusError(MaintenanceStatus): If the certificate can't be read,
                NiFi isn't answering, or NiFi was restarted to load the certificate.
            ExitWithStatusError(BlockedStatus): If the restart fails.
        """
        try:
            pem = self._container.pull(constants.TLS_CERT_PATH).read()
            changed_at = self._container.list_files(constants.TLS_CERT_PATH)[0].last_modified
        except ops.pebble.Error as e:
            logger.warning("Cannot read NiFi's certificate: %s", e)
            raise ExitWithStatusError(constants.MSG_TLS_READ_FAILED, ops.MaintenanceStatus)
        certificate = x509.load_pem_x509_certificate(pem.encode())
        der = certificate.public_bytes(serialization.Encoding.DER)
        deadline = changed_at.timestamp() + constants.TLS_RELOAD_WAIT
        while True:
            try:
                if serves_certificate(socket.getfqdn(), constants.NIFI_HTTPS_PORT, der):
                    return
            except NifiConnectionError as e:
                # A handshake can fail while NiFi is between reloads; a refused
                # connection means NiFi is still starting.
                if not isinstance(e.__cause__, ssl.SSLError) or time.time() >= deadline:
                    logger.warning("NiFi isn't answering over HTTPS: %s", e)
                    raise ExitWithStatusError(
                        constants.MSG_NIFI_STARTING, ops.MaintenanceStatus
                    ) from e
            if time.time() >= deadline:
                break
            time.sleep(1)

        logger.warning("NiFi still serves an older certificate; restarting it")
        try:
            self._container.restart(constants.SERVICE_NAME)
        except ops.pebble.Error as e:
            logger.exception("Failed to restart NiFi: %s", e)
            raise ExitWithStatusError(constants.MSG_SERVICE_START_FAILED, ops.BlockedStatus)
        raise ExitWithStatusError(constants.MSG_NIFI_STARTING, ops.MaintenanceStatus)

    def _reconcile(self, event) -> None:
        """Idempotent reconcile handler for all charm events.

        All events funnel through here. The reconcile inspects the current
        world state and converges to the correct unit status:

        1. Open the web port and publish the ingress requirements for what NiFi
           serves now. These don't need the workload, so a stopped NiFi doesn't
           hold back ingress.
        2. Verify container connectivity.
        3. If secret-changed for our key, rotate the key via nifi.sh. It stops
           NiFi, so if a later step stops reconcile, NiFi is started again if
           it was running.
        4. Check and write the TLS files, and decide HTTP or HTTPS. Once NiFi
           serves HTTPS, stop here until this unit's files are written. This
           comes before the relation checks, so a renewal is never held back.
        5. Check git-registry and ingress relation readiness.
        6. With the oauth relation: publish the OAuth client config (leader only),
           and over HTTPS check the provider has registered the client.
        7. Ensure storage directories exist.
        8. Render and push authorizers.xml (with the certificates relation),
           state-management.xml and nifi.properties.
        9. Apply pebble layer and (re)start the service as needed. On HTTPS,
           record that HTTPS is enabled. Publish the ingress requirements again
           for what NiFi now serves.
        10. Wait for NiFi to become ready. Over HTTPS, check NiFi serves the
            certificate on disk, and sees the charm as its admin.
        11. Configure or clean up the flow registry client via REST API.
        12. Report the deferred statuses: on HTTP with the certificates relation,
            Waiting for the certificates or Blocked; then the oauth status. They
            come last, so they don't hold back the rest.
        """
        new_key = None
        was_running = False
        try:
            self._open_port_and_publish_ingress(self._serving_https())
            self._check_pebble_connection()
            was_running = self._service_is_running()
            new_key = self._rotate_sensitive_key(event)
            https, tls_status = self._decide_https()
            self._check_git_registry()
            self._check_ingress()
            oauth_status = self._reconcile_oauth(https)
            self._ensure_storage_dirs()
            https_host = socket.getfqdn() if https else ""
            authorizers_changed = self._write_authorizers_xml()
            self._write_state_management_xml()
            # Written last: if a write after it failed, the next hook would see no
            # change and never restart NiFi.
            config_changed = self._write_nifi_properties(new_key, https_host)

            # Restart when config drifted on a running service, or after rotation
            # (NiFi was stopped by the toolkit command and must be brought back).
            # NiFi reads authorizers.xml only over HTTPS.
            changed = config_changed or (https and authorizers_changed)
            self._add_layer_and_replan(
                restart=(changed and was_running) or new_key is not None,
                https_host=https_host,
            )
            if https:
                self._mark_tls_enabled()
            self._open_port_and_publish_ingress(https)
            self._check_nifi_ready()

            client = self._nifi_api_client(https)
            if https:
                self._ensure_served_certificate()
                self._check_charm_identity(client)
            self._reconcile_git_registry(client)
            if tls_status:
                raise tls_status
            if oauth_status:
                raise oauth_status
        except ExitWithStatusError as e:
            if new_key is not None and was_running:
                self._start_after_rotation()
            self.unit.status = e.status
            return

        self.unit.status = ops.ActiveStatus()


if __name__ == "__main__":
    ops.main(NifiK8SOperatorCharm)
