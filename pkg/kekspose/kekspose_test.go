package kekspose

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/scholzj/kekspose/pkg/kekspose/keks"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBootstrapAddress(t *testing.T) {
	k := Kekspose{}
	bootstrapAddress := k.bootstrapAddress(map[int32]uint32{0: 50000, 1: 50001, 2: 50002})

	assert.Equal(t, bootstrapAddress, "localhost:50000,localhost:50001,localhost:50002")
}

func TestResolveNamespaceUsesSelectedContext(t *testing.T) {
	kubeconfig := writeTestKubeconfig(t, `apiVersion: v1
kind: Config
current-context: alpha
contexts:
- name: alpha
  context:
    cluster: test
    user: test
    namespace: alpha-ns
- name: beta
  context:
    cluster: test
    user: test
    namespace: beta-ns
clusters:
- name: test
  cluster:
    server: https://example.com
users:
- name: test
  user:
    token: test
`)

	k := Kekspose{KubeConfigPath: kubeconfig, Context: "beta"}
	err := k.resolveNamespace()

	require.NoError(t, err)
	assert.Equal(t, "beta-ns", k.Namespace)
}

func TestResolveNamespaceUsesCurrentContextWhenNoneSpecified(t *testing.T) {
	kubeconfig := writeTestKubeconfig(t, `apiVersion: v1
kind: Config
current-context: alpha
contexts:
- name: alpha
  context:
    cluster: test
    user: test
    namespace: alpha-ns
clusters:
- name: test
  cluster:
    server: https://example.com
users:
- name: test
  user:
    token: test
`)

	k := Kekspose{KubeConfigPath: kubeconfig}
	err := k.resolveNamespace()

	require.NoError(t, err)
	assert.Equal(t, "alpha-ns", k.Namespace)
}

func TestResolveNamespaceFailsWhenSelectedContextHasNoNamespace(t *testing.T) {
	kubeconfig := writeTestKubeconfig(t, `apiVersion: v1
kind: Config
current-context: alpha
contexts:
- name: alpha
  context:
    cluster: test
    user: test
- name: beta
  context:
    cluster: test
    user: test
clusters:
- name: test
  cluster:
    server: https://example.com
users:
- name: test
  user:
    token: test
`)

	k := Kekspose{KubeConfigPath: kubeconfig, Context: "beta"}
	err := k.resolveNamespace()

	require.EqualError(t, err, "please use the --namespace / -n option to specify it")
}

func TestExposeKafkaReturnsNamespaceResolutionError(t *testing.T) {
	kubeconfig := writeTestKubeconfig(t, `apiVersion: v1
kind: Config
current-context: alpha
contexts:
- name: alpha
  context:
    cluster: test
    user: test
clusters:
- name: test
  cluster:
    server: https://example.com
users:
- name: test
  user:
    token: test
`)

	k := Kekspose{KubeConfigPath: kubeconfig}
	err := k.ExposeKafka()

	require.EqualError(t, err, "failed to determine the namespace: please use the --namespace / -n option to specify it")
}

func writeTestKubeconfig(t *testing.T, kubeconfig string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "config")
	require.NoError(t, os.WriteFile(path, []byte(kubeconfig), 0o600))

	return path
}

func TestMergeKubeconfigPaths(t *testing.T) {
	first := writeTestKubeconfig(t, `apiVersion: v1
kind: Config
current-context: dev
clusters:
- name: test
  cluster:
    server: https://example.com
`)
	second := writeTestKubeconfig(t, `apiVersion: v1
kind: Config
contexts:
- name: dev
  context:
    namespace: dev-ns
    cluster: test
    user: test
users:
- name: test
  user:
    token: test
`)
	t.Setenv("KUBECONFIG", first+string(os.PathListSeparator)+second)
	k := Kekspose{}
	k.resolveKubeConfigPath()
	require.NoError(t, k.resolveNamespace())
	require.Equal(t, "dev-ns", k.Namespace)
	config, err := k.newClientConfig().ClientConfig()
	require.NoError(t, err)
	require.Equal(t, "https://example.com", config.Host)
	explicit := Kekspose{KubeConfigPath: first}
	explicit.resolveKubeConfigPath()
	require.ErrorContains(t, explicit.resolveNamespace(), "dev was not found")
}

func TestBrokerPortRange(t *testing.T) {
	cluster := &keks.Keks{Nodes: map[int32]string{19: "b", 3: "a"}}
	k := Kekspose{StartingPort: 65534}
	ports, err := k.preparePortMapping(cluster)
	require.NoError(t, err)
	require.Equal(t, map[int32]uint32{3: 65534, 19: 65535}, ports)
	for _, start := range []uint32{0, 65535, 65536, ^uint32(0)} {
		k.StartingPort = start
		ports, err = k.preparePortMapping(cluster)
		require.Error(t, err, "starting port %d", start)
		require.Nil(t, ports)
	}
}

func TestWaitForReady(t *testing.T) {
	ready := make(chan struct{})
	close(ready)
	forwarders := []*PortForwarder{{Ready: ready}, {Ready: make(chan struct{})}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, waitForReady(ctx, forwarders, nil), context.Canceled)
	require.ErrorIs(t, waitForReady(ctx, forwarders[:1], nil), context.Canceled)
	failures := make(chan error, 1)
	failure := errors.New("forward failed")
	failures <- failure
	require.ErrorIs(t, waitForReady(context.Background(), forwarders, failures), failure)
	close(forwarders[1].Ready)
	require.NoError(t, waitForReady(context.Background(), forwarders, nil))
}

func TestExposeKafkaDoesNotCacheDiscoveredNamespace(t *testing.T) {
	path := writeTestKubeconfig(t, `apiVersion: v1
kind: Config
current-context: dev
contexts:
- name: dev
  context:
    namespace: dev-ns
    cluster: missing
- name: other
  context:
    cluster: missing
`)
	k := Kekspose{KubeConfigPath: path}
	require.ErrorContains(t, k.ExposeKafka(), "failed to create Kubernetes client configuration")
	require.Empty(t, k.Namespace)
	k.Context = "other"
	require.ErrorContains(t, k.ExposeKafka(), "failed to determine the namespace")
}

func TestExposeKafkaDoesNotCacheDefaultConfigPath(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("KUBECONFIG", "")
	k := Kekspose{}
	require.Error(t, k.ExposeKafka())
	require.Empty(t, k.KubeConfigPath)
}

func TestReadyDoesNotMaskQueuedFailure(t *testing.T) {
	ready := make(chan struct{})
	close(ready)
	failure := errors.New("pod disconnected")
	for range 32 {
		failures := make(chan error, 1)
		failures <- failure
		require.ErrorIs(t, waitForReady(context.Background(), []*PortForwarder{{Ready: ready}}, failures), failure)
	}
}
