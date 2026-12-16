import unittest
from unittest.mock import Mock, patch

from dlrover.python.scheduler.kubernetes import K8sJobArgs, config, k8sClient


class ClusterIdentityTest(unittest.TestCase):
    def setUp(self):
        self.k8s = object.__new__(k8sClient)
        self.k8s.client = Mock()
        env = patch.dict("os.environ", {"KUBERNETES_SERVICE_HOST": "local",
                                        "DLROVER_CLUSTER": ""})
        env.start()
        self.addCleanup(env.stop)

    @patch.dict("os.environ", {"DLROVER_CLUSTER": " platform-east "})
    def test_master_override(self):
        self.assertEqual(self.k8s.get_cluster_name(), "platform-east")
        self.assertEqual(self.k8s.client.mock_calls, [])

    @patch.dict("os.environ", {"DLROVER_CLUSTER": "env-name"})
    def test_job_initialization_prefers_explicit_name(self):
        args = K8sJobArgs("pyk8s", "training", "job")
        args.cluster = " training-east "
        job = {
            "metadata": {"uid": "job-id"},
            "spec": {"replicaSpecs": {}},
        }
        with patch.object(k8sClient, "singleton_instance", return_value=self.k8s), \
                patch.object(args, "_retry_to_get_job", return_value=job):
            args.initilize()
        self.assertEqual(args.cluster, "training-east")
        self.assertEqual(self.k8s.client.mock_calls, [])

    def test_missing_cluster_name_in_pod(self):
        self.assertEqual(self.k8s.get_cluster_name(), "")
        self.assertEqual(self.k8s.client.mock_calls, [])

    @patch.dict("os.environ", {"KUBERNETES_SERVICE_HOST": ""})
    def test_kubeconfig_uses_cluster_reference(self):
        active = {"name": "admin", "context": {"cluster": "training-west"}}
        with patch.object(config, "list_kube_config_contexts", return_value=([], active)):
            self.assertEqual(self.k8s.get_cluster_name(), "training-west")
        self.assertEqual(self.k8s.client.mock_calls, [])
