"""Console entry point for the local Windows host."""

from __future__ import annotations

import argparse
import ipaddress
import sys
from dataclasses import replace
from typing import Any

import uvicorn

from .access import AccessPolicy
from .app import create_app
from .client import (
    AgentIdentityExpectation,
    ClusterClient,
    HttpTunnelClusterClient,
    OfflineClusterClient,
)
from .cluster_lifecycle import (
    ClusterLifecycleController,
    DeploymentBundle,
    LifecyclePreferences,
    LifecycleRepository,
    ManagedAgentTransport,
    SwitchableClusterClient,
    discover_deployment_file,
)
from .config import RuntimeConfig, packaged_asset_root
from .credentials import HostCredentials, RemoteCredentialRepository
from .events import PollingAgentEventSource
from .listener_server import run_listener_server
from .supervisor import (
    OpenSshLifecycleBackend,
    RuntimeSupervisor,
    SubprocessFactory,
    TunnelConfig,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the local SLURM Dashboard host")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int)
    arguments = parser.parse_args()
    try:
        host_is_loopback = (
            arguments.host == "localhost" or ipaddress.ip_address(arguments.host).is_loopback
        )
    except ValueError:
        host_is_loopback = False
    if not host_is_loopback:
        parser.error("--host must be a loopback address for the local desktop service")
    try:
        config = RuntimeConfig.from_environment()
        if arguments.port is not None:
            config = replace(config, web_port=arguments.port)
        config.validate_standard_runtime()
    except ValueError as exc:
        parser.error(str(exc))

    access_policy: AccessPolicy | None = None
    if config.remote_access_enabled:
        config.paths.ensure_runtime_dirs()
        remote_credentials = RemoteCredentialRepository(config.paths.remote_credentials_file)
        existing_remote_credentials = remote_credentials.load()
        if config.access_password:
            selected_remote_credentials = remote_credentials.load_or_create(
                config.access_password,
                session_secret=config.session_secret,
            )
        elif existing_remote_credentials is not None:
            selected_remote_credentials = existing_remote_credentials
        else:
            parser.error("DASHBOARD_PASSWORD must be set the first time remote access is enabled")
        config = replace(config, session_secret=selected_remote_credentials.session_secret)
        access_policy = AccessPolicy.dual_listener(
            trusted_local_port=config.web_port,
            remote_authenticated_port=config.remote_web_port,
            verify_remote_password=remote_credentials.verify_password,
            remote_auth_generation=remote_credentials.auth_generation,
            rotate_remote_password=lambda password: remote_credentials.set_password(
                password
            ).auth_generation,
        )

    identity: AgentIdentityExpectation | None = None
    cluster_client: ClusterClient
    if config.agent_enabled:
        identity = AgentIdentityExpectation(
            token=config.agent_token or "",
            dataset_id=config.expected_dataset_id or "",
            release_sha256=config.expected_release_sha256 or "",
            instance_id=config.expected_instance_id or "",
            job_id=config.expected_job_id,
            hostname=config.expected_hostname,
        )
        cluster_client = HttpTunnelClusterClient(config.agent_base_url, identity=identity)
        event_source = PollingAgentEventSource(
            cluster_client,
            interval_seconds=config.refresh_interval_seconds,
        )
    else:
        cluster_client = OfflineClusterClient()
        event_source = None

    tunnel_supervisor: RuntimeSupervisor | None = None
    if config.supervisor_enabled:
        assert config.ssh_host is not None
        assert config.ssh_user is not None
        assert config.expected_hostname is not None
        tunnel_config = TunnelConfig.system_default(
            ssh_host=config.ssh_host,
            ssh_user=config.ssh_user,
            local_port=config.tunnel_port,
            remote_host=config.expected_hostname,
            remote_port=config.agent_remote_port,
        )
        tunnel_supervisor = RuntimeSupervisor(
            tunnel_config,
            SubprocessFactory(),
            interval_seconds=config.tunnel_check_interval_seconds,
        )

    lifecycle_controller: ClusterLifecycleController | None = None
    if config.cluster_lifecycle_enabled and not config.agent_enabled:
        switchable_client = SwitchableClusterClient()
        cluster_client = switchable_client
        deployment_path = discover_deployment_file(
            config.lifecycle_deployment_file,
            packaged_asset_root(),
        )
        deployment: DeploymentBundle | None = None
        if deployment_path is not None:
            try:
                deployment = DeploymentBundle.load(deployment_path)
            except (OSError, ValueError):
                deployment = None
        lifecycle_tunnel = TunnelConfig.system_default(
            ssh_host=config.lifecycle_ssh_host,
            ssh_user=config.lifecycle_ssh_user,
            local_port=config.tunnel_port,
            remote_host=config.lifecycle_default_node,
            remote_port=config.agent_remote_port,
        )
        lifecycle_controller = ClusterLifecycleController(
            repository=LifecycleRepository(config.paths.cluster_lifecycle_file),
            defaults=LifecyclePreferences(
                node=config.lifecycle_default_node,
                partition=config.lifecycle_default_partition,
                walltime=config.lifecycle_default_walltime,
                auto_renew=True,
            ),
            deployment=deployment,
            backend=OpenSshLifecycleBackend(lifecycle_tunnel),
            transport=ManagedAgentTransport(
                switchable_client,
                ssh_host=config.lifecycle_ssh_host,
                ssh_user=config.lifecycle_ssh_user,
                local_port=config.tunnel_port,
                remote_port=config.agent_remote_port,
                process_factory=SubprocessFactory(),
                interval_seconds=config.tunnel_check_interval_seconds,
            ),
            job_name=config.lifecycle_job_name,
            profile=config.lifecycle_profile,
            namespace=config.lifecycle_namespace,
            agent_port=config.agent_remote_port,
            agent_file_root=config.agent_file_root,
            operation_timeout_seconds=config.lifecycle_operation_timeout_seconds,
            recovery_interval_seconds=config.durable_flush_seconds,
            failover_after_seconds=max(600.0, config.durable_flush_seconds * 2),
        )
        event_source = None

    def reveal_first_run(credentials: HostCredentials, path: Any) -> None:
        print(
            "\nSLURM Dashboard first-run credentials"
            f"\n  password: {credentials.access_password}"
            f"\n  credentials file: {path}"
            "\nThis generated password is shown only once.\n",
            file=sys.stderr,
            flush=True,
        )

    app = create_app(
        config,
        cluster_client=cluster_client,
        agent_event_source=event_source,
        runtime_supervisor=tunnel_supervisor,
        lifecycle_controller=lifecycle_controller,
        on_first_run_credentials=reveal_first_run,
        access_policy=access_policy,
    )
    if access_policy is None:
        uvicorn.run(app, host=arguments.host, port=config.web_port)
    else:
        run_listener_server(
            app,
            listeners=(
                (arguments.host, config.web_port),
                (config.remote_bind_host, config.remote_web_port),
            ),
        )


if __name__ == "__main__":
    main()
