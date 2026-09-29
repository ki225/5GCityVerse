import unittest
from kvm_lab import cloud_config


class CloudInitRegressionTests(unittest.TestCase):
    def test_kubelet_configuration_is_noninteractive_and_version_pinned(self):
        config = cloud_config('test', 11, 'ssh-ed25519 test')
        kubelet = next(x for x in config['write_files'] if x['path'] == '/etc/default/kubelet')
        self.assertTrue(kubelet['defer'])
        install = config['runcmd'][-1][2]
        self.assertIn('DEBIAN_FRONTEND=noninteractive', install)
        self.assertIn('Dpkg::Options::=--force-confold', install)
        for package in ('kubelet', 'kubeadm', 'kubectl'):
            self.assertIn(package + '=1.34.12-1.1', install)
        self.assertEqual(kubelet['content'], 'KUBELET_EXTRA_ARGS=--node-ip=192.168.240.11\n')


if __name__ == '__main__':
    unittest.main()
