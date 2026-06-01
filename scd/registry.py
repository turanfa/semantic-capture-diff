from __future__ import annotations

from typing import Iterable, List, Optional, Set

from .plugin import ResourcePlugin
from .plugins.kubernetes.core import NamespacePlugin, NodePlugin, PodPlugin
from .plugins.kubernetes.networking import EndpointSlicePlugin, IngressPlugin, ServicePlugin
from .plugins.kubernetes.platform import (
    CarvelAppPlugin,
    FluxKustomizationPlugin,
    FluxSourcePlugin,
    HelmReleasePlugin,
    PackageInstallPlugin,
)
from .plugins.kubernetes.storage import PDBPlugin, PVPlugin, PVCPlugin
from .plugins.kubernetes.workload_ns import (
    CAPIClusterPlugin,
    KubeadmControlPlanePlugin,
    MachinePlugin,
    MachineSetPlugin,
    VirtualMachinePlugin,
)
from .plugins.kubernetes.workloads import (
    CronJobPlugin,
    DaemonSetPlugin,
    DeploymentPlugin,
    JobPlugin,
    ReplicaSetPlugin,
    StatefulSetPlugin,
)


def _optionalize_queries(plugins: List[ResourcePlugin]) -> List[ResourcePlugin]:
    for plugin in plugins:
        plugin.queries = [
            query.__class__(
                api_resource=query.api_resource,
                namespaced=query.namespaced,
                all_namespaces=query.all_namespaces,
                optional=True,
            )
            for query in plugin.queries
        ]
    return plugins


def default_plugins(provider: str, enabled: Optional[Iterable[str]] = None) -> List[ResourcePlugin]:
    if provider == "kubernetes-workload-ns":
        plugins: List[ResourcePlugin] = [
            VirtualMachinePlugin(),
            CAPIClusterPlugin(),
            MachinePlugin(),
            MachineSetPlugin(),
            KubeadmControlPlanePlugin(),
        ]
    elif provider == "kubernetes-supervisor-ssh":
        plugins = [
            NodePlugin(),
            NamespacePlugin(),
            DeploymentPlugin(),
            StatefulSetPlugin(),
            DaemonSetPlugin(),
            JobPlugin(),
            CronJobPlugin(),
            ReplicaSetPlugin(),
            ServicePlugin(),
            IngressPlugin(),
            PVCPlugin(),
            PVPlugin(),
            PDBPlugin(),
            PodPlugin(),
            EndpointSlicePlugin(),
            CarvelAppPlugin(),
            PackageInstallPlugin(),
            FluxKustomizationPlugin(),
            FluxSourcePlugin(),
            HelmReleasePlugin(),
            VirtualMachinePlugin(),
            CAPIClusterPlugin(),
            MachinePlugin(),
            MachineSetPlugin(),
            KubeadmControlPlanePlugin(),
        ]
    else:
        plugins = [
            NodePlugin(),
            NamespacePlugin(),
            DeploymentPlugin(),
            StatefulSetPlugin(),
            DaemonSetPlugin(),
            JobPlugin(),
            CronJobPlugin(),
            ReplicaSetPlugin(),
            ServicePlugin(),
            IngressPlugin(),
            PVCPlugin(),
            PVPlugin(),
            PDBPlugin(),
            PodPlugin(),
            EndpointSlicePlugin(),
        ]
        if provider in {"kubernetes-supervisor", "kubernetes-workload"}:
            plugins.extend(
                [
                    CarvelAppPlugin(),
                    PackageInstallPlugin(),
                    FluxKustomizationPlugin(),
                    FluxSourcePlugin(),
                    HelmReleasePlugin(),
                ]
            )
        if provider == "kubernetes-supervisor":
            plugins = _optionalize_queries(plugins)

    if enabled:
        wanted: Set[str] = set(enabled)
        plugins = [p for p in plugins if p.name in wanted or p.family in wanted]
    return plugins
