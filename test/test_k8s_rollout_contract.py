#!/usr/bin/env python3
"""Static contract checks for the Kubernetes blue/green Rollout (croccante#51-2, croccante#52).

Stdlib unittest only. The checks read the committed manifests, the overlays and the
runbook as text. They open no network, database, cache or cluster connection, and
they need no cluster. The manifests use a block-style YAML subset that _load() parses
without PyYAML. Anything outside that subset raises, so a misread cannot pass silently.

Platform facts (croccante#51, Helix namespace croccante): ResourceQuota requests.cpu 4,
requests.memory 8Gi, 10 PVCs; LimitRange default requests 100m/128Mi and limits 2/2Gi.
The pinned chain contract v1 (croccante#52) is asserted: the control-token and
handover-token ExternalSecrets and mounts, condell on NodePort 31951 of the active Service,
RTMP ingress from namespace alana, and egress to Copacabana at 192.168.0.99/32:1935. The
promotion analysis boundary still holds: no analysis objects, no Jobs, no 8081 ingress.
"""

from __future__ import annotations

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
K8S = ROOT / "deploy" / "k8s"
BASE = K8S / "base"
HELIX = K8S / "overlays" / "helix"
CUMULUS = K8S / "overlays" / "cumulus-emergency"
OPERATIONS = ROOT / "docs" / "operations.md"
ENTRYPOINT = ROOT / "entrypoint.sh"
CONTROL_SERVER = ROOT / "control-server.py"
CONDELL_RUNTIME = ROOT / "condell_runtime.py"

# Pinned chain contract v1 (croccante#52).
# Not /run/secrets: CRI-O on Helix mounts its own empty /run/secrets over anything there.
IMAGE_CONTROL_TOKEN_DEFAULT = "/run/secrets/croccante-control-token"
CONTROL_TOKEN_PATH = "/etc/croccante/secrets/croccante-control-token"
HANDOVER_TOKEN_PATH = "/etc/croccante/secrets/croccante-handover-token"
METRICS_TOKEN_PATH = "/etc/croccante/secrets/croccante-metrics-token"
CONDELL_PORT = 50051
CONDELL_NODE_PORT = 31951
METRICS_PORT = 9101
METRICS_NODE_PORT = 31981
INGEST_NODE_PORT = 31935
LAN = "192.168.0.0/16"
COPACABANA = "192.168.0.99/32"

IMAGE = "ghcr.io/gaulatti/croccante"
NAMESPACE = "croccante"

# Helix namespace quota and LimitRange (issue croccante#51, platform facts).
QUOTA_REQUESTS_CPU = 4
QUOTA_REQUESTS_MEMORY = 8 * 1024**3
QUOTA_PVCS = 10
LIMITRANGE_DEFAULT_LIMIT_CPU = 2
# Three two-thread slate encoders plus the relays; the namespace sets no maximum.
ROLLOUT_LIMIT_CPU = 8
LIMITRANGE_DEFAULT_LIMIT_MEMORY = 2 * 1024**3

_INT = re.compile(r"-?\d+")
_QUANTITY = re.compile(r"(\d+)(m|Ki|Mi|Gi)?")
_QUANTITY_SCALE = {None: 1, "m": 0.001, "Ki": 1024, "Mi": 1024**2, "Gi": 1024**3}


# ── A block-style YAML subset loader (stdlib only) ───────────────────────────────


def _scalar(text: str):
    text = text.strip()
    if text == "{}":
        return {}
    if text == "[]":
        return []
    if text.startswith("[") and text.endswith("]"):
        inner = text[1:-1].strip()
        return [_scalar(part) for part in inner.split(",")] if inner else []
    if len(text) >= 2 and text[0] == text[-1] and text[0] in "\"'":
        return text[1:-1]
    if text in ("true", "false"):
        return text == "true"
    if text in ("null", "~"):
        return None
    if _INT.fullmatch(text):
        return int(text)
    if text.startswith(("|", ">", "&", "*", "!", "{")) or " #" in text:
        raise ValueError(f"unsupported YAML construct: {text!r}")
    return text


def _split_key(text: str):
    if text.startswith(("{", "[", '"', "'")):
        return None
    index = text.find(":")
    while index != -1 and index + 1 < len(text) and text[index + 1] != " ":
        index = text.find(":", index + 1)
    if index == -1:
        return None
    return text[:index].strip(), text[index + 1 :].strip()


def _tokens(text: str):
    tokens = []
    for raw in text.splitlines():
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        leading = raw[: len(raw) - len(raw.lstrip())]
        if "\t" in leading:
            raise ValueError("tab indentation is not supported")
        tokens.append([len(leading), stripped])
    return tokens


def _is_sequence_line(text: str) -> bool:
    return text == "-" or text.startswith("- ")


def _block(lines, pos, indent):
    if _is_sequence_line(lines[pos][1]):
        return _sequence(lines, pos, indent)
    return _mapping(lines, pos, indent)


def _sequence(lines, pos, indent):
    items = []
    while pos < len(lines) and lines[pos][0] == indent and _is_sequence_line(lines[pos][1]):
        content = lines[pos][1][1:].lstrip()
        if content == "":
            pos += 1
            value = None
            if pos < len(lines) and lines[pos][0] > indent:
                value, pos = _block(lines, pos, lines[pos][0])
            items.append(value)
        elif _split_key(content) is not None:
            # "- key: value" opens a mapping whose first key sits at the content column.
            column = lines[pos][0] + len(lines[pos][1]) - len(content)
            lines[pos] = [column, content]
            value, pos = _mapping(lines, pos, column)
            items.append(value)
        else:
            items.append(_scalar(content))
            pos += 1
    return items, pos


def _mapping(lines, pos, indent):
    result = {}
    while pos < len(lines) and lines[pos][0] == indent and not _is_sequence_line(lines[pos][1]):
        split = _split_key(lines[pos][1])
        if split is None:
            raise ValueError(f"expected a mapping key: {lines[pos][1]!r}")
        key, rest = split
        if key in result:
            raise ValueError(f"duplicate key: {key!r}")
        pos += 1
        if rest:
            result[key] = _scalar(rest)
        elif pos < len(lines) and lines[pos][0] > indent:
            result[key], pos = _block(lines, pos, lines[pos][0])
        else:
            result[key] = None
    return result, pos


def _load(text: str):
    lines = _tokens(text)
    if not lines:
        return None
    value, pos = _block(lines, 0, lines[0][0])
    if pos != len(lines):
        raise ValueError(f"unparsed content at line {pos + 1}: {lines[pos][1]!r}")
    return value


def _documents(text: str):
    chunks, current = [], []
    for raw in text.splitlines():
        if raw.strip() == "---":
            chunks.append("\n".join(current))
            current = []
        else:
            current.append(raw)
    chunks.append("\n".join(current))
    return [document for document in (_load(chunk) for chunk in chunks) if document is not None]


def _quantity(value) -> float:
    match = _QUANTITY.fullmatch(str(value))
    if not match:
        raise ValueError(f"unsupported quantity: {value!r}")
    return int(match.group(1)) * _QUANTITY_SCALE[match.group(2)]


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _base_objects():
    kustomization = _load(_read(BASE / "kustomization.yaml"))
    objects = []
    for name in kustomization["resources"]:
        objects.extend(_documents(_read(BASE / name)))
    return objects


def _one(objects, kind):
    matches = [item for item in objects if item.get("kind") == kind]
    if len(matches) != 1:
        raise AssertionError(f"expected exactly one {kind}, found {len(matches)}")
    return matches[0]


def _rollout():
    return _one(_base_objects(), "Rollout")


def _container(rollout):
    containers = rollout["spec"]["template"]["spec"]["containers"]
    if len(containers) != 1:
        raise AssertionError(f"expected one container, found {len(containers)}")
    return containers[0]


# ── Tests ───────────────────────────────────────────────────────────────────────


class YamlSubsetLoaderTests(unittest.TestCase):
    """The loader is only trusted if it reads the subset the manifests use."""

    def test_nested_mappings_and_sequences(self):
        document = _load(
            "spec:\n"
            "  ports:\n"
            "    - name: rtmp\n"
            "      port: 1935\n"
            "    - name: control\n"
            "      port: 8081\n"
            "  egress:\n"
            "    - {}\n"
        )
        self.assertEqual(
            document,
            {
                "spec": {
                    "ports": [{"name": "rtmp", "port": 1935}, {"name": "control", "port": 8081}],
                    "egress": [{}],
                }
            },
        )

    def test_scalars_and_flow_lists(self):
        document = _load("a: true\nb: \"2\"\nc: 1Gi\nd: [ReadWriteOnce]\ne: 31935\n")
        self.assertEqual(document, {"a": True, "b": "2", "c": "1Gi", "d": ["ReadWriteOnce"], "e": 31935})

    def test_sequence_item_with_nested_mapping_and_sequence(self):
        document = _load(
            "ingress:\n"
            "  - from:\n"
            "      - ipBlock:\n"
            "          cidr: 192.168.0.0/16\n"
            "    ports:\n"
            "      - port: 1935\n"
        )
        self.assertEqual(
            document,
            {"ingress": [{"from": [{"ipBlock": {"cidr": "192.168.0.0/16"}}], "ports": [{"port": 1935}]}]},
        )

    def test_unsupported_constructs_raise(self):
        with self.assertRaises(ValueError):
            _load("key: |\n  text\n")
        with self.assertRaises(ValueError):
            _load("key: value\nkey: other\n")

    def test_documents_split_on_separator(self):
        documents = _documents("kind: A\n---\nkind: B\n")
        self.assertEqual([item["kind"] for item in documents], ["A", "B"])


class KustomizeLayoutTests(unittest.TestCase):
    def test_base_lists_every_committed_resource(self):
        kustomization = _load(_read(BASE / "kustomization.yaml"))
        self.assertEqual(kustomization["namespace"], NAMESPACE)
        self.assertEqual(
            sorted(kustomization["resources"]),
            sorted(
                [
                    "serviceaccount.yaml",
                    "pvc.yaml",
                    "externalsecret.yaml",
                    "rollout.yaml",
                    "services.yaml",
                    "networkpolicy.yaml",
                ]
            ),
        )
        for name in kustomization["resources"]:
            self.assertTrue((BASE / name).is_file(), name)

    def test_helix_overlay_sets_namespace_and_image(self):
        overlay = _load(_read(HELIX / "kustomization.yaml"))
        self.assertEqual(overlay["namespace"], NAMESPACE)
        self.assertEqual(overlay["resources"], ["../../base"])
        images = overlay["images"]
        self.assertEqual(len(images), 1)
        self.assertEqual(images[0]["name"], IMAGE)
        self.assertEqual(images[0]["newName"], IMAGE)

    def test_cumulus_overlay_is_base_plus_site_label(self):
        overlay = _load(_read(CUMULUS / "kustomization.yaml"))
        self.assertEqual(overlay["resources"], ["../../base"])
        self.assertEqual(overlay["labels"], [{"pairs": {"site": "cumulus-emergency"}, "includeSelectors": False, "includeTemplates": False}])
        self.assertNotIn("images", overlay)


class RolloutContractTests(unittest.TestCase):
    def setUp(self):
        self.rollout = _rollout()

    def test_identity_and_api(self):
        self.assertEqual(self.rollout["apiVersion"], "argoproj.io/v1alpha1")
        self.assertEqual(self.rollout["metadata"]["name"], "croccante")

    def test_blue_green_strategy(self):
        strategy = self.rollout["spec"]["strategy"]
        self.assertEqual(list(strategy), ["blueGreen"])
        blue_green = strategy["blueGreen"]
        self.assertEqual(blue_green["activeService"], "croccante-ingest")
        self.assertEqual(blue_green["previewService"], "croccante-preview")
        self.assertIs(blue_green["autoPromotionEnabled"], False)
        # One order renewal (10 s at most) plus a margin: the renderer moves when the retired colour is removed.
        self.assertEqual(blue_green["scaleDownDelaySeconds"], 15)
        self.assertNotIn("prePromotionAnalysis", blue_green)
        self.assertNotIn("postPromotionAnalysis", blue_green)

    def test_one_pod_per_colour(self):
        self.assertEqual(self.rollout["spec"]["replicas"], 1)

    def test_pod_selector_matches_template_labels(self):
        selector = self.rollout["spec"]["selector"]["matchLabels"]
        labels = self.rollout["spec"]["template"]["metadata"]["labels"]
        for key, value in selector.items():
            self.assertEqual(labels.get(key), value)

    def test_single_container_image_and_ports(self):
        container = _container(self.rollout)
        self.assertEqual(container["image"].rsplit(":", 1)[0], IMAGE)
        self.assertEqual([port["containerPort"] for port in container["ports"]], [1935, 8081, CONDELL_PORT, METRICS_PORT])
        self.assertEqual(self.rollout["spec"]["template"]["spec"]["serviceAccountName"], "croccante")

    def test_environment_contract(self):
        environment = {item["name"]: item.get("value") for item in _container(self.rollout)["env"]}
        self.assertEqual(
            environment,
            {
                "AWS_REGION": "us-east-1",
                "AWS_SHARED_CREDENTIALS_FILE": "/etc/croccante/secrets/aws/credentials",
                "CONDELL_GRPC_BIND": f"0.0.0.0:{CONDELL_PORT}",
                "CONDELL_INGEST_RTMP_URL": "rtmp://192.168.0.99:31935/ingest",
                "CONDELL_AUTHORIZER_URL": "api.pompeii.gaulatti.com:443",
                "CONTROL_TOKEN_FILE": CONTROL_TOKEN_PATH,
                "CROCCANTE_ENVIRONMENT": "production",
                "DESTINATION_SECRET_PROVIDER": "aws",
                "HANDOVER_TOKEN_FILE": HANDOVER_TOKEN_PATH,
                "METRICS_TOKEN_FILE": METRICS_TOKEN_PATH,
                "CROCCANTE_MONITOR_RTMP_URL": "rtmp://192.168.0.99:1936/x",
                "LIVEKIT_API_URL": "https://livekit.alcantara.gaulatti.com",
                "LIVEKIT_KEY_SECRET_ID": "media/livekit/croccante",
            },
        )

    def test_authorizer_is_the_image_default(self):
        """CONDELL_AUTHORIZER_URL is unset in the repository, so the pinned value is the image default."""
        environment = {item["name"]: item.get("value") for item in _container(self.rollout)["env"]}
        match = re.search(r'^DEFAULT_AUTHORIZER = "([^"]+)"$', _read(CONDELL_RUNTIME), re.MULTILINE)
        self.assertIsNotNone(match)
        self.assertEqual(environment["CONDELL_AUTHORIZER_URL"], match.group(1))

    def test_requests_and_limits_fit_limitrange(self):
        resources = _container(self.rollout)["resources"]
        request_cpu = _quantity(resources["requests"]["cpu"])
        request_memory = _quantity(resources["requests"]["memory"])
        limit_cpu = _quantity(resources["limits"]["cpu"])
        limit_memory = _quantity(resources["limits"]["memory"])
        self.assertEqual(request_cpu, 0.5)
        self.assertEqual(request_memory, 1024**3)
        self.assertEqual(limit_cpu, ROLLOUT_LIMIT_CPU)
        self.assertGreater(limit_cpu, LIMITRANGE_DEFAULT_LIMIT_CPU)
        self.assertEqual(limit_memory, LIMITRANGE_DEFAULT_LIMIT_MEMORY)
        self.assertLessEqual(request_cpu, limit_cpu)
        self.assertLessEqual(request_memory, limit_memory)

    def test_volumes_and_mounts(self):
        spec = self.rollout["spec"]["template"]["spec"]
        volumes = {volume["name"]: volume for volume in spec["volumes"]}
        mounts = {mount["name"]: mount for mount in _container(self.rollout)["volumeMounts"]}
        self.assertEqual(
            set(volumes),
            {"state", "as-aired", "fillers", "aws-credentials", "control-token", "handover-token", "metrics-token"},
        )
        self.assertEqual(
            {name: mount["mountPath"] for name, mount in mounts.items()},
            {
                "state": "/var/lib/croccante/state",
                "as-aired": "/var/lib/croccante/as-aired",
                "fillers": "/var/lib/croccante/fillers",
                "aws-credentials": "/etc/croccante/secrets/aws",
                "control-token": CONTROL_TOKEN_PATH,
                "handover-token": HANDOVER_TOKEN_PATH,
                "metrics-token": METRICS_TOKEN_PATH,
            },
        )
        self.assertIs(mounts["fillers"]["readOnly"], True)
        self.assertIs(mounts["aws-credentials"]["readOnly"], True)
        self.assertEqual(volumes["fillers"]["persistentVolumeClaim"]["claimName"], "croccante-fillers")
        self.assertEqual(volumes["aws-credentials"]["secret"]["secretName"], "croccante-aws-credentials")

    def test_as_aired_is_the_persistent_claim_both_colours_write(self):
        # croccante#68: a recording survives a deploy, so as-aired is not removed with the retired colour.
        volumes = {volume["name"]: volume for volume in self.rollout["spec"]["template"]["spec"]["volumes"]}
        mounts = {mount["name"]: mount for mount in _container(self.rollout)["volumeMounts"]}
        self.assertEqual(volumes["as-aired"], {"name": "as-aired", "persistentVolumeClaim": {"claimName": "croccante-as-aired"}})
        self.assertNotIn("readOnly", mounts["as-aired"])

    def test_ephemeral_claim_sizes_and_storage_class(self):
        volumes = {volume["name"]: volume for volume in self.rollout["spec"]["template"]["spec"]["volumes"]}
        expected = {"state": "1Gi"}
        for name, size in expected.items():
            claim = volumes[name]["ephemeral"]["volumeClaimTemplate"]["spec"]
            self.assertEqual(claim["storageClassName"], "local-path")
            self.assertEqual(claim["accessModes"], ["ReadWriteOnce"])
            self.assertEqual(claim["resources"]["requests"]["storage"], size)


class ServiceAndNetworkContractTests(unittest.TestCase):
    def setUp(self):
        objects = _base_objects()
        services = {item["metadata"]["name"]: item for item in objects if item.get("kind") == "Service"}
        self.services = services
        self.ingest = services["croccante-ingest"]
        self.preview = services["croccante-preview"]
        self.policy = _one(objects, "NetworkPolicy")
        self.external_secrets = {item["metadata"]["name"]: item for item in objects if item.get("kind") == "ExternalSecret"}
        self.external_secret = self.external_secrets["croccante-aws"]
        self.pvcs = {item["metadata"]["name"]: item for item in objects if item.get("kind") == "PersistentVolumeClaim"}
        self.pvc = self.pvcs["croccante-fillers"]
        self.service_account = _one(objects, "ServiceAccount")

    def test_ingest_is_nodeport_31935_rtmp_31951_condell_and_31981_metrics(self):
        self.assertEqual(self.ingest["spec"]["type"], "NodePort")
        self.assertEqual(
            self.ingest["spec"]["ports"],
            [
                {"name": "rtmp", "protocol": "TCP", "port": 1935, "targetPort": 1935, "nodePort": INGEST_NODE_PORT},
                {"name": "condell", "protocol": "TCP", "port": CONDELL_PORT, "targetPort": CONDELL_PORT, "nodePort": CONDELL_NODE_PORT},
                {"name": "metrics", "protocol": "TCP", "port": METRICS_PORT, "targetPort": METRICS_PORT, "nodePort": METRICS_NODE_PORT},
            ],
        )

    def test_condell_nodeport_follows_the_active_colour(self):
        """condell is on the Rollout's activeService, and no other Service reaches its port."""
        self.assertEqual(_rollout()["spec"]["strategy"]["blueGreen"]["activeService"], "croccante-ingest")
        for name, service in self.services.items():
            if name == "croccante-ingest":
                continue
            self.assertNotIn(CONDELL_PORT, [port["port"] for port in service["spec"]["ports"]], name)

    def test_nodeports_keep_the_client_address_and_stay_below_the_ephemeral_range(self):
        self.assertEqual(self.ingest["spec"]["externalTrafficPolicy"], "Local")
        for port in self.ingest["spec"]["ports"]:
            self.assertGreaterEqual(port["nodePort"], 30000)
            self.assertLess(port["nodePort"], 32768)

    def test_preview_is_internal_1935_and_8081(self):
        self.assertEqual(self.preview["spec"]["type"], "ClusterIP")
        self.assertEqual([port["port"] for port in self.preview["spec"]["ports"]], [1935, 8081])

    def test_services_select_the_rollout_pods(self):
        for service in (self.ingest, self.preview):
            self.assertEqual(service["spec"]["selector"], {"app": "croccante"})

    def test_network_policy_ingress_is_rtmp_from_alana_and_lan_and_condell_from_lan(self):
        self.assertEqual(self.policy["spec"]["policyTypes"], ["Ingress", "Egress"])
        ingress = self.policy["spec"]["ingress"]
        self.assertEqual(len(ingress), 3)
        self.assertEqual(
            ingress[0]["from"],
            [
                {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "alana"}}},
                {"ipBlock": {"cidr": LAN}},
            ],
        )
        self.assertEqual(ingress[0]["ports"], [{"protocol": "TCP", "port": 1935}])
        self.assertEqual(ingress[1]["from"], [{"ipBlock": {"cidr": LAN}}])
        self.assertEqual(ingress[1]["ports"], [{"protocol": "TCP", "port": CONDELL_PORT}])
        self.assertEqual(ingress[2], {
            "from": [{"ipBlock": {"cidr": "192.168.0.99/32"}}, {"ipBlock": {"cidr": "172.16.0.0/12"}}],
            "ports": [{"protocol": "TCP", "port": METRICS_PORT}],
        })

    def test_network_policy_admits_metrics_only_from_helix_host_and_docker_bridges(self):
        """Milano reaches NodePort 31981 from a Docker bridge; the Helix host address is 192.168.0.99."""
        metrics_rules = [rule for rule in self.policy["spec"]["ingress"] if any(port.get("port") == METRICS_PORT for port in rule["ports"])]
        self.assertEqual(len(metrics_rules), 1)
        self.assertEqual(
            metrics_rules[0]["from"],
            [{"ipBlock": {"cidr": "192.168.0.99/32"}}, {"ipBlock": {"cidr": "172.16.0.0/12"}}],
        )
        self.assertEqual(metrics_rules[0]["ports"], [{"protocol": "TCP", "port": METRICS_PORT}])

    def test_network_policy_egress_is_copacabana_dns_and_https(self):
        egress = self.policy["spec"]["egress"]
        self.assertNotIn({}, egress)
        self.assertEqual(
            egress,
            [
                {
                    "to": [{"ipBlock": {"cidr": COPACABANA}}],
                    # Copacabana, and LiveKit Ingress for the program monitor (livekit_monitor.py).
                    "ports": [{"protocol": "TCP", "port": 1935}, {"protocol": "TCP", "port": 1936}],
                },
                # The Docker bridges Helix DNATs those host ports to (Copacabana, LiveKit Ingress), RTMP only.
                {"to": [{"ipBlock": {"cidr": "172.16.0.0/12"}}], "ports": [{"protocol": "TCP", "port": 1935}]},
                {
                    "to": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}}}],
                    "ports": [{"protocol": "UDP", "port": 53}, {"protocol": "TCP", "port": 53}],
                },
                {"to": [{"ipBlock": {"cidr": "0.0.0.0/0"}}], "ports": [{"protocol": "TCP", "port": 443}]},
            ],
        )

    def test_network_policy_has_no_ingress_to_control_port(self):
        for rule in self.policy["spec"]["ingress"]:
            for port in rule.get("ports", []):
                self.assertNotEqual(port["port"], 8081)

    def test_external_secrets_are_aws_credentials_and_both_tokens(self):
        self.assertEqual(sorted(self.external_secrets), ["croccante-aws", "croccante-control-token", "croccante-handover-token", "croccante-metrics-token"])

    def test_token_external_secrets_use_aws_sm_and_remote_key_only(self):
        expected = {
            "croccante-control-token": "k8s/croccante/control-token",
            "croccante-handover-token": "k8s/croccante/handover-token",
            "croccante-metrics-token": "k8s/croccante/metrics-token",
        }
        for name, key in expected.items():
            spec = self.external_secrets[name]["spec"]
            self.assertEqual(spec["secretStoreRef"], {"kind": "ClusterSecretStore", "name": "aws-sm"}, name)
            self.assertEqual(spec["target"], {"name": name, "creationPolicy": "Owner"}, name)
            self.assertNotIn("dataFrom", spec, name)
            self.assertEqual(spec["data"], [{"secretKey": "token", "remoteRef": {"key": key}}], name)

    def test_external_secret_uses_aws_sm_and_remote_key_only(self):
        self.assertEqual(self.external_secret["metadata"]["name"], "croccante-aws")
        self.assertEqual(self.external_secret["spec"]["secretStoreRef"], {"kind": "ClusterSecretStore", "name": "aws-sm"})
        self.assertEqual(self.external_secret["spec"]["target"]["name"], "croccante-aws-credentials")
        self.assertNotIn("dataFrom", self.external_secret["spec"])
        data = self.external_secret["spec"]["data"]
        self.assertEqual(len(data), 1)
        self.assertEqual(data[0]["secretKey"], "credentials")
        self.assertEqual(data[0]["remoteRef"], {"key": "k8s/croccante/aws-credentials"})

    def test_fillers_pvc_is_local_path_5gi(self):
        self.assertEqual(self.pvc["metadata"]["name"], "croccante-fillers")
        self.assertEqual(self.pvc["spec"]["storageClassName"], "local-path")
        self.assertEqual(self.pvc["spec"]["resources"]["requests"]["storage"], "5Gi")

    def test_as_aired_pvc_is_one_local_path_60gi_claim(self):
        # 60Gi holds the recorder's 50 GiB bound plus a part being joined. ReadWriteOnce is per node, and
        # Helix is one node, so both colours mount the same claim during a promotion.
        self.assertEqual(set(self.pvcs), {"croccante-fillers", "croccante-as-aired"})
        claim = self.pvcs["croccante-as-aired"]
        self.assertEqual(claim["spec"]["storageClassName"], "local-path")
        self.assertEqual(claim["spec"]["accessModes"], ["ReadWriteOnce"])
        self.assertEqual(claim["spec"]["resources"]["requests"]["storage"], "60Gi")
        bound = re.search(r"^MAX_TOTAL_BYTES = (\d+) \* GIB$", (ROOT / "capture_runtime.py").read_text(), re.M)
        self.assertLess(int(bound.group(1)), 60)

    def test_service_account_exists(self):
        self.assertEqual(self.service_account["metadata"]["name"], "croccante")


class HelixQuotaTests(unittest.TestCase):
    """Both colours up at once must fit the namespace quota (proof with no cluster)."""

    def setUp(self):
        self.rollout = _rollout()
        self.pvc_objects = [item for item in _base_objects() if item.get("kind") == "PersistentVolumeClaim"]

    def _colours_up(self):
        return 2 * self.rollout["spec"]["replicas"]

    def test_requests_fit_requests_cpu_and_memory(self):
        colours = self._colours_up()
        requests = _container(self.rollout)["resources"]["requests"]
        cpu = _quantity(requests["cpu"]) * colours
        memory = _quantity(requests["memory"]) * colours
        self.assertLessEqual(cpu, QUOTA_REQUESTS_CPU)
        self.assertLessEqual(memory, QUOTA_REQUESTS_MEMORY)

    def test_pvcs_fit_quota_with_both_colours(self):
        ephemeral_per_pod = sum(1 for volume in self.rollout["spec"]["template"]["spec"]["volumes"] if "ephemeral" in volume)
        # The shared fillers and as-aired claims are one PVC each however many pods mount them.
        total = self._colours_up() * ephemeral_per_pod + len(self.pvc_objects)
        self.assertEqual(ephemeral_per_pod, 1)
        self.assertEqual(len(self.pvc_objects), 2)
        self.assertEqual(total, 4)
        self.assertLessEqual(total, QUOTA_PVCS)


class TokenMountContractTests(unittest.TestCase):
    """croccante#52-1: both tokens are mounted read-only, as single files, at the paths the relay reads."""

    def setUp(self):
        rollout = _rollout()
        self.volumes = {volume["name"]: volume for volume in rollout["spec"]["template"]["spec"]["volumes"]}
        self.mounts = {mount["name"]: mount for mount in _container(rollout)["volumeMounts"]}
        self.environment = {item["name"]: item.get("value") for item in _container(rollout)["env"]}

    def test_control_token_is_mounted_where_control_token_file_points(self):
        # Both readers honour CONTROL_TOKEN_FILE; the pod sets it off the image default.
        match = re.search(r'CONTROL_TOKEN_FILE="\$\{CONTROL_TOKEN_FILE:-([^}]+)\}"', _read(ENTRYPOINT))
        self.assertIsNotNone(match)
        self.assertEqual(match.group(1), IMAGE_CONTROL_TOKEN_DEFAULT)
        self.assertIn(f'os.environ.get("CONTROL_TOKEN_FILE", "{IMAGE_CONTROL_TOKEN_DEFAULT}")', _read(CONTROL_SERVER))
        self.assertEqual(self.environment["CONTROL_TOKEN_FILE"], CONTROL_TOKEN_PATH)
        for mount in self.mounts.values():
            self.assertFalse(mount["mountPath"].startswith("/run/secrets"), mount["name"])
        self.assertEqual(self.mounts["control-token"], {"name": "control-token", "mountPath": CONTROL_TOKEN_PATH, "subPath": "token", "readOnly": True})

    def test_handover_token_is_mounted_where_handover_token_file_points(self):
        self.assertIn('os.environ.get("HANDOVER_TOKEN_FILE", "")', _read(CONTROL_SERVER))
        self.assertEqual(self.environment["HANDOVER_TOKEN_FILE"], HANDOVER_TOKEN_PATH)
        self.assertEqual(self.mounts["handover-token"], {"name": "handover-token", "mountPath": HANDOVER_TOKEN_PATH, "subPath": "token", "readOnly": True})

    def test_metrics_token_is_mounted_where_metrics_token_file_points(self):
        self.assertIn('os.environ.get("METRICS_TOKEN_FILE", "/etc/croccante/secrets/croccante-metrics-token")', _read(CONTROL_SERVER))
        self.assertEqual(self.environment["METRICS_TOKEN_FILE"], METRICS_TOKEN_PATH)
        self.assertEqual(self.mounts["metrics-token"], {"name": "metrics-token", "mountPath": METRICS_TOKEN_PATH, "subPath": "token", "readOnly": True})

    def test_token_volumes_are_the_external_secret_targets_and_owner_read_only(self):
        for name in ("control-token", "handover-token", "metrics-token"):
            # 256 is octal 0400.
            secret = {"secretName": f"croccante-{name}", "defaultMode": 256}
            if name == "metrics-token":
                # A colour starts before the metrics token is stored; the two control tokens stay required.
                secret["optional"] = True
            self.assertEqual(self.volumes[name], {"name": name, "secret": secret})

    def test_no_secret_value_is_committed(self):
        for path in sorted(K8S.rglob("*.yaml")):
            text = _read(path)
            self.assertNotIn("kind: Secret\n", text, path)
            self.assertIsNone(re.search(r"\b[0-9a-f]{64}\b", text), path)


class PromotionAnalysisBoundaryTests(unittest.TestCase):
    """Analysis, Jobs and 8081 ingress are not part of croccante#52: promotion stays manual."""

    def _wiring_text(self):
        """Manifest text without comment lines: comments may name the boundary, wiring may not."""
        lines = []
        for path in sorted(K8S.rglob("*.yaml")):
            lines.extend(line for line in _read(path).splitlines() if not line.lstrip().startswith("#"))
        return "\n".join(lines)

    def _assert_absent(self, tokens):
        text = self._wiring_text()
        for token in tokens:
            if token in text:
                self.fail(f"promotion analysis boundary: {token!r} is wired in deploy/k8s")

    def test_no_analysis_or_job_objects(self):
        self._assert_absent(("prePromotionAnalysis", "postPromotionAnalysis", "AnalysisTemplate", "kind: Job"))

    def test_no_handover_endpoints_are_called(self):
        self._assert_absent(("/internal/",))


class OperationsRunbookTests(unittest.TestCase):
    def setUp(self):
        self.text = _read(OPERATIONS)

    def test_kubernetes_section_exists(self):
        self.assertIn("## Kubernetes Rollout (croccante#51-2)", self.text)

    def test_runbook_names_the_chain_contract(self):
        section = self.text.split("## Kubernetes Rollout (croccante#51-2)", 1)[1].split("\n## ", 1)[0]
        for phrase in ("31951", "31935", "k8s/croccante/control-token", "k8s/croccante/handover-token", COPACABANA, "alana"):
            self.assertIn(phrase, section, phrase)

    def test_runbook_has_no_ssh_deploy(self):
        for phrase in ("/opt/croccante/control-token", "SERVER_SSH_KEY", "target=ssh", "target=kubernetes"):
            self.assertNotIn(phrase, self.text, phrase)

    def test_promote_abort_and_undo_commands(self):
        for command in ("kubectl argo rollouts promote croccante", "kubectl argo rollouts abort croccante", "kubectl argo rollouts undo croccante"):
            self.assertIn(command, self.text, command)

    def test_emergency_cumulus_failover_is_cold_standby(self):
        section = self.text.split("## Kubernetes Rollout (croccante#51-2)", 1)[1].split("\n## ", 1)[0]
        for phrase in ("cumulus-emergency", "cold standby", "manual", "DNS"):
            self.assertIn(phrase, section, phrase)


def _code_lines(text: str) -> str:
    """Workflow text without comment lines: comments may name the boundary, steps may not."""
    return "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))


class DeployWorkflowContractTests(unittest.TestCase):
    """deploy.yml (croccante#52-3): pushes deploy to Kubernetes; the SSH path is retired.

    The file is read as text: deploy.yml uses block scalars that the loader above rejects, and no YAML
    library is needed. .github/tests/deploy-gate.test.mjs evaluates the job gates with GitHub's engine.
    """

    WORKFLOW = ROOT / ".github" / "workflows" / "deploy.yml"

    def setUp(self):
        self.text = _read(self.WORKFLOW)
        self.kubernetes = self.text.split("\n  deploy-kubernetes:\n", 1)[1]
        self.kubernetes_code = _code_lines(self.kubernetes)

    def test_target_input_is_kept_only_for_cumulus_emergency(self):
        self.assertIn("        type: choice\n        options: [helix, cumulus-emergency]\n        default: helix\n", self.text)

    def test_kubernetes_job_runs_on_push_and_dispatch(self):
        header = self.kubernetes.split("    runs-on:", 1)[0]
        self.assertIn("(github.event_name == 'workflow_dispatch' || github.event_name == 'push')", header)
        self.assertIn("github.event.inputs.target != 'cumulus-emergency'", header)
        self.assertIn("needs.build.outputs.shipped == 'true'", header)

    def test_ssh_deploy_is_retired(self):
        self.assertNotIn("\n  deploy:\n", self.text)
        for token in ("/opt/croccante", "appleboy/ssh-action", "SERVER_HOST", "SERVER_SSH_KEY", "docker run"):
            self.assertNotIn(token, self.text, token)

    def test_kubernetes_job_runs_github_hosted_through_a_tunnel_with_production_kubeconfig(self):
        # Never a designated self-hosted runner (owner rule): GitHub-hosted, tunnelled to Helix.
        self.assertIn("    runs-on: ubuntu-latest\n", self.kubernetes)
        self.assertIn("-L 127.0.0.1:6443:192.168.0.99:6443", self.kubernetes)
        self.assertIn("StrictHostKeyChecking=yes", self.kubernetes)
        self.assertIn("--server=https://127.0.0.1:6443 --tls-server-name=192.168.0.99", self.kubernetes)
        self.assertIn("    environment: production\n", self.kubernetes)
        self.assertIn("    needs: build\n", self.kubernetes)
        self.assertIn("KUBECONFIG_CONTENT: ${{ secrets.KUBECONFIG }}", self.kubernetes)

    def test_image_is_pinned_by_digest_from_the_build_job(self):
        self.assertIn("DIGEST: ${{ needs.build.outputs.digest }}", self.kubernetes)
        self.assertIn('kustomize edit set image "ghcr.io/gaulatti/croccante=${IMAGE}@${DIGEST}"', self.kubernetes)

    def test_applies_helix_overlay_and_waits_for_the_rollout(self):
        self.assertIn("kubectl apply -k deploy/k8s/overlays/helix", self.kubernetes_code)
        self.assertIn("kubectl argo rollouts status croccante -n croccante --watch=false", self.kubernetes_code)
        self.assertIn("Paused*)", self.kubernetes_code)

    def test_kubernetes_job_never_promotes_or_calls_the_handover_api(self):
        for token in ("kubectl argo rollouts promote", "/internal/", "kind: Job"):
            self.assertNotIn(token, self.kubernetes_code, token)

    def test_no_promotion_job_and_no_smoke_script(self):
        self.assertNotIn("\n  promotion:", self.text)
        self.assertNotIn("smoke.sh", self.text)

if __name__ == "__main__":
    unittest.main()


class AdvertisedIngestTests(unittest.TestCase):
    def test_control_server_advertises_the_configured_ingest(self):
        source = _read(CONTROL_SERVER)
        self.assertIn('ingest_rtmp_url=os.environ.get("CONDELL_INGEST_RTMP_URL", "").strip()', source)

