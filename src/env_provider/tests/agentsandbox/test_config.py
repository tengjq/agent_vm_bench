"""Tests for the agentsandbox backend Config (``agentsandbox:`` block)."""

from __future__ import annotations

import pytest

from env_provider.agentsandbox.config import Config


class TestConfigFromRaw:
    def test_reads_block_fields(self):
        raw = {
            "agentsandbox": {
                "kubeconfig": "/root/.kube/config-bench",
                "context": "bench-cluster",
                "namespace": "bench-ns",
                "template": "ubuntu-openclaw-coding-python:24.04",
                "container_prefix": "asbx-replay",
                "sandbox_group": "sg-k8s",
                "resources": {"cpu": "2", "memory": "4Gi"},
                "runtime_class_name": "gvisor",
                "image_pull_policy": "IfNotPresent",
                "pod_container": "main",
                "ready_timeout": 600,
                "sandbox_ttl": 3600,
            }
        }
        cfg = Config.from_raw(raw)
        assert cfg.kubeconfig == "/root/.kube/config-bench"
        assert cfg.context == "bench-cluster"
        assert cfg.namespace == "bench-ns"
        assert cfg.template == "ubuntu-openclaw-coding-python:24.04"
        assert cfg.container_prefix == "asbx-replay"
        assert cfg.sandbox_group == "sg-k8s"
        assert cfg.resources == {"cpu": "2", "memory": "4Gi"}
        assert cfg.runtime_class_name == "gvisor"
        assert cfg.image_pull_policy == "IfNotPresent"
        assert cfg.pod_container == "main"
        assert cfg.ready_timeout == 600
        assert cfg.sandbox_ttl == 3600

    def test_minimal_block_uses_defaults(self):
        cfg = Config.from_raw({"agentsandbox": {"sandbox_group": "sg-k8s"}})
        assert cfg.kubeconfig == ""  # defer to the kubernetes client's defaults
        assert cfg.context == ""
        assert cfg.namespace == "default"
        assert cfg.template == "python:3.11"
        assert cfg.container_prefix == "agentsbx"
        assert cfg.sandbox_group == "sg-k8s"
        assert cfg.resources is None
        assert cfg.runtime_class_name == ""
        assert cfg.image_pull_policy == ""
        assert cfg.pod_container == ""
        assert cfg.ready_timeout == 300
        assert cfg.sandbox_ttl == 86400

    def test_missing_sandbox_group_raises(self):
        # Required and validated at config load: an empty group made the
        # ownership selector ``managed_by=bench-core,sandbox_group=`` (400 from
        # the API server) and --cleanup silently killed nothing.
        with pytest.raises(ValueError, match="sandbox_group"):
            Config.from_raw({})

    def test_empty_block_raises(self):
        with pytest.raises(ValueError, match="sandbox_group"):
            Config.from_raw({"agentsandbox": {}})

    @pytest.mark.parametrize(
        "bad",
        ["", "has space", "bad,value", "bad=value", "-leading", "trailing-", "a" * 64, "slash/in/name"],
    )
    def test_invalid_sandbox_group_raises(self, bad):
        with pytest.raises(ValueError, match="sandbox_group"):
            Config.from_raw({"agentsandbox": {"sandbox_group": bad}})

    def test_null_string_fields_fall_back_to_defaults(self):
        cfg = Config.from_raw(
            {
                "agentsandbox": {
                    "sandbox_group": "sg-k8s",
                    "namespace": None,
                    "template": None,
                    "container_prefix": None,
                    "kubeconfig": None,
                }
            }
        )
        assert cfg.namespace == "default"
        assert cfg.template == "python:3.11"
        assert cfg.container_prefix == "agentsbx"
        assert cfg.kubeconfig == ""
