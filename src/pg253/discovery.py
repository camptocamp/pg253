""" Discovery of the sites to backup from Kubernetes Secrets. """

import json
import logging
import os
import ssl
import urllib.parse
import urllib.request
from dataclasses import dataclass, field

from pg253.config import ConfigError, parse_site_secret


SERVICE_ACCOUNT_DIR = '/var/run/secrets/kubernetes.io/serviceaccount'
API_TIMEOUT = 30


class DiscoveryError(RuntimeError):
    """ Raised when the Kubernetes API can't be queried. """


@dataclass
class KubernetesClient:
    """
    Minimal client of the Kubernetes API, authenticated with the ServiceAccount
    token of the pod (in-cluster configuration only).
    """

    service_account_dir: str = SERVICE_ACCOUNT_DIR
    api_url: str = None

    def __post_init__(self):
        if self.api_url is None:
            host = os.getenv('KUBERNETES_SERVICE_HOST')
            port = os.getenv('KUBERNETES_SERVICE_PORT', '443')
            if not host:
                raise DiscoveryError("KUBERNETES_SERVICE_HOST is not defined: "
                                     "discovery only works inside a Kubernetes pod")
            if ':' in host:
                host = f"[{host}]"
            self.api_url = f"https://{host}:{port}"
        self._ssl_context = ssl.create_default_context(
                cafile=os.path.join(self.service_account_dir, 'ca.crt'))

    def _read(self, name):
        with open(os.path.join(self.service_account_dir, name), encoding='utf-8') as f:
            return f.read().strip()

    def pod_namespace(self):
        """ Namespace of the pod. """

        try:
            return self._read('namespace')
        except OSError as e:
            raise DiscoveryError(f"Unable to read the namespace of the pod: {e}") from e

    def list_secrets(self, namespace, label_selector):
        """ Returns the Secrets of the namespace matching the label selector. """

        query = urllib.parse.urlencode({'labelSelector': label_selector})
        url = (f"{self.api_url}/api/v1/namespaces/"
               f"{urllib.parse.quote(namespace, safe='')}/secrets?{query}")
        try:
            # The token is read at each call: it is rotated by the kubelet
            request = urllib.request.Request(url, headers={
                'Authorization': f"Bearer {self._read('token')}",
                'Accept': 'application/json'})
            with urllib.request.urlopen(request, timeout=API_TIMEOUT,
                                        context=self._ssl_context) as response:
                return json.load(response).get('items') or []
        except (OSError, ValueError) as e:
            raise DiscoveryError(f"Unable to list Secrets in namespace '{namespace}': {e}") from e


@dataclass
class SecretDiscovery:
    """ Build the configuration of the sites declared by Kubernetes Secrets. """

    client: KubernetesClient
    label_selector: str
    # Settings applied to all sites (the "defaults" section)
    defaults: dict
    # Names of the sites of the configuration file: they can't be redefined by a Secret
    reserved_names: set = field(default_factory=set)
    # Secrets are only read in the namespace of the pod
    namespace: str = field(init=False)

    def __post_init__(self):
        self.namespace = self.client.pod_namespace()

    def discover(self):
        """
        Returns (site configs, error count). Invalid Secrets and Secrets using an
        already used site name are ignored and counted as errors. Raises a
        DiscoveryError if the Kubernetes API can't be queried.
        """

        secrets = self.client.list_secrets(self.namespace, self.label_selector)
        errors = 0
        by_name = {}
        for secret in secrets:
            secret_name = (secret.get('metadata') or {}).get('name', '?')
            try:
                site = parse_site_secret(secret, self.defaults)
            except ConfigError as e:
                errors += 1
                logging.error("Discovery: Secret '%s' ignored: %s", secret_name, e)
                continue
            if site.name in self.reserved_names:
                errors += 1
                logging.error("Discovery: Secret '%s' ignored: site '%s' is already defined "
                              "in the configuration file", secret_name, site.name)
                continue
            by_name.setdefault(site.name, []).append((secret_name, site))

        sites = []
        for name, candidates in sorted(by_name.items()):
            if len(candidates) > 1:
                # None of them is used: picking one would let a Secret hijack the
                # directory of another site
                errors += len(candidates)
                logging.error("Discovery: Secrets %s ignored: they all define the site '%s'",
                              ', '.join(sorted(f"'{s}'" for s, _ in candidates)), name)
                continue
            sites.append(candidates[0][1])
        return sites, errors
