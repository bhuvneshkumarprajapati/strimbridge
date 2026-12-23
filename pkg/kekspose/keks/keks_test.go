package keks

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	kafkav1 "github.com/strimzi/go/pkg/apis/kafka.strimzi.io/v1"
	"github.com/strimzi/go/pkg/client/clientset/versioned/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
)

func TestNodePoolBasedCluster(t *testing.T) {
	kafka := &kafkav1.Kafka{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-cluster",
			Namespace: "my-namespace",
			Annotations: map[string]string{
				"strimzi.io/node-pools": "enabled",
			},
		},
		Spec: &kafkav1.KafkaSpec{
			Kafka: &kafkav1.KafkaClusterSpec{
				Version: "3.9.0",
				Listeners: []kafkav1.GenericKafkaListener{{
					Name: "plain",
					Type: kafkav1.INTERNAL_KAFKALISTENERTYPE,
					Tls:  false,
					Port: 9092,
				}},
			},
		},
		Status: &kafkav1.KafkaStatus{
			Conditions: []kafkav1.Condition{{
				Type:   "Ready",
				Status: "True",
			}},
		},
	}

	volumeId := int32(0)

	nodePool1 := &kafkav1.KafkaNodePool{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-a",
			Namespace: "my-namespace",
			Labels: map[string]string{
				"strimzi.io/cluster": "my-cluster",
			},
		},
		Spec: &kafkav1.KafkaNodePoolSpec{
			Replicas: 3,
			Roles:    []kafkav1.ProcessRoles{kafkav1.BROKER_PROCESSROLES},
			Storage: &kafkav1.Storage{
				Type: kafkav1.JBOD_STORAGETYPE,
				Volumes: []kafkav1.SingleVolumeStorage{{
					Id:   &volumeId,
					Type: kafkav1.PERSISTENT_CLAIM_SINGLEVOLUMESTORAGETYPE,
					Size: "100Gi",
				}},
			},
		},
		Status: &kafkav1.KafkaNodePoolStatus{
			NodeIds: []int32{0, 1, 2},
		},
	}

	nodePool2 := &kafkav1.KafkaNodePool{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-b",
			Namespace: "my-namespace",
			Labels: map[string]string{
				"strimzi.io/cluster": "my-cluster",
			},
		},
		Spec: &kafkav1.KafkaNodePoolSpec{
			Replicas: 3,
			Roles:    []kafkav1.ProcessRoles{kafkav1.BROKER_PROCESSROLES, kafkav1.CONTROLLER_PROCESSROLES},
			Storage: &kafkav1.Storage{
				Type: kafkav1.JBOD_STORAGETYPE,
				Volumes: []kafkav1.SingleVolumeStorage{{
					Id:   &volumeId,
					Type: kafkav1.PERSISTENT_CLAIM_SINGLEVOLUMESTORAGETYPE,
					Size: "100Gi",
				}},
			},
		},
		Status: &kafkav1.KafkaNodePoolStatus{
			NodeIds: []int32{100, 101, 102},
		},
	}

	nodePool3 := &kafkav1.KafkaNodePool{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-c",
			Namespace: "my-namespace",
			Labels: map[string]string{
				"strimzi.io/cluster": "my-cluster",
			},
		},
		Spec: &kafkav1.KafkaNodePoolSpec{
			Replicas: 3,
			Roles:    []kafkav1.ProcessRoles{kafkav1.CONTROLLER_PROCESSROLES},
			Storage: &kafkav1.Storage{
				Type: kafkav1.JBOD_STORAGETYPE,
				Volumes: []kafkav1.SingleVolumeStorage{{
					Id:   &volumeId,
					Type: kafkav1.PERSISTENT_CLAIM_SINGLEVOLUMESTORAGETYPE,
					Size: "100Gi",
				}},
			},
		},
		Status: &kafkav1.KafkaNodePoolStatus{
			NodeIds: []int32{1000, 1001, 1002},
		},
	}

	client := fake.NewSimpleClientset()
	_, err := client.KafkaV1().Kafkas("my-namespace").Create(context.TODO(), kafka, metav1.CreateOptions{})
	assert.Nil(t, err)

	_, err = client.KafkaV1().KafkaNodePools("my-namespace").Create(context.TODO(), nodePool1, metav1.CreateOptions{})
	assert.Nil(t, err)

	_, err = client.KafkaV1().KafkaNodePools("my-namespace").Create(context.TODO(), nodePool2, metav1.CreateOptions{})
	assert.Nil(t, err)

	_, err = client.KafkaV1().KafkaNodePools("my-namespace").Create(context.TODO(), nodePool3, metav1.CreateOptions{})
	assert.Nil(t, err)

	keks, err := BakeKeks(client, "my-namespace", "my-cluster", "plain", false, false)
	assert.Nil(t, err)
	assert.Equal(t, map[int32]string{0: "my-cluster-pool-a-0", 1: "my-cluster-pool-a-1", 2: "my-cluster-pool-a-2", 100: "my-cluster-pool-b-100", 101: "my-cluster-pool-b-101", 102: "my-cluster-pool-b-102"}, keks.Nodes)
	assert.Equal(t, uint32(9092), keks.Port)
	assert.False(t, keks.TLS)
}

func TestUnreadyCluster(t *testing.T) {
	kafka := &kafkav1.Kafka{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-cluster",
			Namespace: "my-namespace",
		},
		Spec: &kafkav1.KafkaSpec{
			Kafka: &kafkav1.KafkaClusterSpec{
				Version: "3.9.0",
				Listeners: []kafkav1.GenericKafkaListener{{
					Name: "internal",
					Type: kafkav1.INTERNAL_KAFKALISTENERTYPE,
					Tls:  false,
					Port: 9092,
				}},
			},
		},
	}

	client := fake.NewSimpleClientset()
	_, err := client.KafkaV1().Kafkas("my-namespace").Create(context.TODO(), kafka, metav1.CreateOptions{})
	assert.Nil(t, err)

	keks, err := BakeKeks(client, "my-namespace", "my-cluster", "internal", false, false)
	assert.NotNil(t, err)
	assert.Equal(t, "Kafka cluster my-cluster in namespace my-namespace was found, but it is not ready. Use --allow-unready to override this check", err.Error())
	assert.Nil(t, keks)
}

func TestMissingCluster(t *testing.T) {
	client := fake.NewSimpleClientset()

	keks, err := BakeKeks(client, "my-namespace", "my-cluster", "internal", false, false)
	assert.NotNil(t, err)
	assert.Equal(t, "Kafka cluster my-cluster in namespace my-namespace was not found", err.Error())
	assert.Nil(t, keks)
}

func TestGenericGetFailure(t *testing.T) {
	client := fake.NewSimpleClientset()
	client.PrependReactor("get", "kafkas", func(action k8stesting.Action) (handled bool, ret runtime.Object, err error) {
		return true, nil, fmt.Errorf("boom")
	})

	keks, err := BakeKeks(client, "my-namespace", "my-cluster", "internal", false, false)
	assert.NotNil(t, err)
	assert.Equal(t, "failed to get Kafka cluster my-cluster in namespace my-namespace: boom", err.Error())
	assert.Nil(t, keks)
}

func TestUnreadyClusterWithOverride(t *testing.T) {
	kafka := &kafkav1.Kafka{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-cluster",
			Namespace: "my-namespace",
		},
		Spec: &kafkav1.KafkaSpec{
			Kafka: &kafkav1.KafkaClusterSpec{
				Version: "3.9.0",
				Listeners: []kafkav1.GenericKafkaListener{{
					Name: "internal",
					Type: kafkav1.INTERNAL_KAFKALISTENERTYPE,
					Tls:  false,
					Port: 9092,
				}},
			},
		},
	}
	volumeID := int32(0)
	nodePool := &kafkav1.KafkaNodePool{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-a",
			Namespace: "my-namespace",
			Labels: map[string]string{
				"strimzi.io/cluster": "my-cluster",
			},
		},
		Spec: &kafkav1.KafkaNodePoolSpec{
			Replicas: 1,
			Roles:    []kafkav1.ProcessRoles{kafkav1.BROKER_PROCESSROLES},
			Storage: &kafkav1.Storage{
				Type: kafkav1.JBOD_STORAGETYPE,
				Volumes: []kafkav1.SingleVolumeStorage{{
					Id:   &volumeID,
					Type: kafkav1.PERSISTENT_CLAIM_SINGLEVOLUMESTORAGETYPE,
					Size: "100Gi",
				}},
			},
		},
		Status: &kafkav1.KafkaNodePoolStatus{
			NodeIds: []int32{0},
		},
	}

	var logOutput bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logOutput, nil))
	originalDefaultLogger := slog.Default()
	slog.SetDefault(logger)
	t.Cleanup(func() {
		slog.SetDefault(originalDefaultLogger)
	})

	client := fake.NewSimpleClientset()
	_, err := client.KafkaV1().Kafkas("my-namespace").Create(context.TODO(), kafka, metav1.CreateOptions{})
	assert.Nil(t, err)
	_, err = client.KafkaV1().KafkaNodePools("my-namespace").Create(context.TODO(), nodePool, metav1.CreateOptions{})
	assert.Nil(t, err)

	keks, err := BakeKeks(client, "my-namespace", "my-cluster", "internal", true, false)
	assert.Nil(t, err)
	assert.NotNil(t, keks)
	assert.Equal(t, uint32(9092), keks.Port)
	assert.False(t, keks.TLS)
	assert.Contains(t, logOutput.String(), "Kafka cluster is not Ready, continuing because the readiness check was overridden")
	assert.Contains(t, logOutput.String(), "overrideFlag=--allow-unready")
	assert.NotEmpty(t, strings.TrimSpace(logOutput.String()))
}

func TestClusterWithoutBrokerNodes(t *testing.T) {
	kafka := &kafkav1.Kafka{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-cluster",
			Namespace: "my-namespace",
		},
		Spec: &kafkav1.KafkaSpec{
			Kafka: &kafkav1.KafkaClusterSpec{
				Version: "3.9.0",
				Listeners: []kafkav1.GenericKafkaListener{{
					Name: "internal",
					Type: kafkav1.INTERNAL_KAFKALISTENERTYPE,
					Tls:  false,
					Port: 9092,
				}},
			},
		},
		Status: &kafkav1.KafkaStatus{
			Conditions: []kafkav1.Condition{{
				Type:   "Ready",
				Status: "True",
			}},
		},
	}
	volumeID := int32(0)
	nodePool := &kafkav1.KafkaNodePool{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-a",
			Namespace: "my-namespace",
			Labels: map[string]string{
				"strimzi.io/cluster": "my-cluster",
			},
		},
		Spec: &kafkav1.KafkaNodePoolSpec{
			Replicas: 1,
			Roles:    []kafkav1.ProcessRoles{kafkav1.CONTROLLER_PROCESSROLES},
			Storage: &kafkav1.Storage{
				Type: kafkav1.JBOD_STORAGETYPE,
				Volumes: []kafkav1.SingleVolumeStorage{{
					Id:   &volumeID,
					Type: kafkav1.PERSISTENT_CLAIM_SINGLEVOLUMESTORAGETYPE,
					Size: "100Gi",
				}},
			},
		},
		Status: &kafkav1.KafkaNodePoolStatus{
			NodeIds: []int32{0},
		},
	}

	client := fake.NewSimpleClientset()
	_, err := client.KafkaV1().Kafkas("my-namespace").Create(context.TODO(), kafka, metav1.CreateOptions{})
	assert.Nil(t, err)
	_, err = client.KafkaV1().KafkaNodePools("my-namespace").Create(context.TODO(), nodePool, metav1.CreateOptions{})
	assert.Nil(t, err)

	keks, err := BakeKeks(client, "my-namespace", "my-cluster", "internal", false, false)
	assert.Nil(t, keks)
	assert.Equal(t, "Kafka cluster my-cluster in namespace my-namespace has no broker-role nodes to expose", err.Error())
}

func TestNoTlsListener(t *testing.T) {
	kafka := &kafkav1.Kafka{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-cluster",
			Namespace: "my-namespace",
		},
		Spec: &kafkav1.KafkaSpec{
			Kafka: &kafkav1.KafkaClusterSpec{
				Version: "3.9.0",
				Listeners: []kafkav1.GenericKafkaListener{{
					Name: "tls",
					Type: kafkav1.INTERNAL_KAFKALISTENERTYPE,
					Tls:  true,
					Port: 9093,
				}, {
					Name: "external",
					Type: kafkav1.NODEPORT_KAFKALISTENERTYPE,
					Tls:  true,
					Port: 9094,
				}},
			},
		},
		Status: &kafkav1.KafkaStatus{
			Conditions: []kafkav1.Condition{{
				Type:   "Ready",
				Status: "True",
			}},
		},
	}

	client := fake.NewSimpleClientset()
	_, err := client.KafkaV1().Kafkas("my-namespace").Create(context.TODO(), kafka, metav1.CreateOptions{})
	assert.Nil(t, err)

	// Without specified listener
	keks, err := BakeKeks(client, "my-namespace", "my-cluster", "", false, false)
	assert.NotNil(t, err)
	assert.Equal(t, "no Kafka listener without TLS encryption found. Use --allow-insecure-tls to allow TLS-encrypted listeners", err.Error())
	assert.Nil(t, keks)

	// With specified listener
	keks, err = BakeKeks(client, "my-namespace", "my-cluster", "tls", false, false)
	assert.NotNil(t, err)
	assert.Equal(t, "Kafka listener with name tls exists, but has unsupported configuration (TLS encryption is enabled). Use --allow-insecure-tls to allow it", err.Error())
	assert.Nil(t, keks)
}

func TestNonExistentListener(t *testing.T) {
	kafka := &kafkav1.Kafka{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-cluster",
			Namespace: "my-namespace",
		},
		Spec: &kafkav1.KafkaSpec{
			Kafka: &kafkav1.KafkaClusterSpec{
				Version: "3.9.0",
				Listeners: []kafkav1.GenericKafkaListener{{
					Name: "tls",
					Type: kafkav1.INTERNAL_KAFKALISTENERTYPE,
					Tls:  true,
					Port: 9093,
				}, {
					Name: "external",
					Type: kafkav1.NODEPORT_KAFKALISTENERTYPE,
					Tls:  true,
					Port: 9094,
				}},
			},
		},
		Status: &kafkav1.KafkaStatus{
			Conditions: []kafkav1.Condition{{
				Type:   "Ready",
				Status: "True",
			}},
		},
	}

	client := fake.NewSimpleClientset()
	_, err := client.KafkaV1().Kafkas("my-namespace").Create(context.TODO(), kafka, metav1.CreateOptions{})
	assert.Nil(t, err)

	keks, err := BakeKeks(client, "my-namespace", "my-cluster", "plain", false, false)
	assert.NotNil(t, err)
	assert.Equal(t, "Kafka listener with name plain was not found", err.Error())
	assert.Nil(t, keks)
}

func TestExplicitTLSListenerWithAllowInsecureTLS(t *testing.T) {
	kafka := &kafkav1.Kafka{
		ObjectMeta: metav1.ObjectMeta{Name: "my-cluster", Namespace: "my-namespace"},
		Spec: &kafkav1.KafkaSpec{Kafka: &kafkav1.KafkaClusterSpec{Version: "3.9.0", Listeners: []kafkav1.GenericKafkaListener{{
			Name: "tls", Type: kafkav1.INTERNAL_KAFKALISTENERTYPE, Tls: true, Port: 9093,
		}}}},
		Status: &kafkav1.KafkaStatus{Conditions: []kafkav1.Condition{{Type: "Ready", Status: "True"}}},
	}
	volumeID := int32(0)
	nodePool := &kafkav1.KafkaNodePool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "my-namespace", Labels: map[string]string{"strimzi.io/cluster": "my-cluster"}},
		Spec:       &kafkav1.KafkaNodePoolSpec{Replicas: 1, Roles: []kafkav1.ProcessRoles{kafkav1.BROKER_PROCESSROLES}, Storage: &kafkav1.Storage{Type: kafkav1.JBOD_STORAGETYPE, Volumes: []kafkav1.SingleVolumeStorage{{Id: &volumeID, Type: kafkav1.PERSISTENT_CLAIM_SINGLEVOLUMESTORAGETYPE, Size: "100Gi"}}}},
		Status:     &kafkav1.KafkaNodePoolStatus{NodeIds: []int32{0}},
	}
	client := fake.NewSimpleClientset()
	_, err := client.KafkaV1().Kafkas("my-namespace").Create(context.TODO(), kafka, metav1.CreateOptions{})
	assert.Nil(t, err)
	_, err = client.KafkaV1().KafkaNodePools("my-namespace").Create(context.TODO(), nodePool, metav1.CreateOptions{})
	assert.Nil(t, err)

	keks, err := BakeKeks(client, "my-namespace", "my-cluster", "tls", false, true)
	assert.Nil(t, err)
	assert.NotNil(t, keks)
	assert.True(t, keks.TLS)
	assert.Equal(t, "tls", keks.ListenerName)
	assert.Equal(t, uint32(9093), keks.Port)
}

func TestAutoSelectTLSListenerWithAllowInsecureTLS(t *testing.T) {
	kafka := &kafkav1.Kafka{
		ObjectMeta: metav1.ObjectMeta{Name: "my-cluster", Namespace: "my-namespace"},
		Spec: &kafkav1.KafkaSpec{Kafka: &kafkav1.KafkaClusterSpec{Version: "3.9.0", Listeners: []kafkav1.GenericKafkaListener{{
			Name: "tls-first", Type: kafkav1.INTERNAL_KAFKALISTENERTYPE, Tls: true, Port: 9093,
		}, {
			Name: "plain-second", Type: kafkav1.INTERNAL_KAFKALISTENERTYPE, Tls: false, Port: 9092,
		}}}},
		Status: &kafkav1.KafkaStatus{Conditions: []kafkav1.Condition{{Type: "Ready", Status: "True"}}},
	}
	volumeID := int32(0)
	nodePool := &kafkav1.KafkaNodePool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "my-namespace", Labels: map[string]string{"strimzi.io/cluster": "my-cluster"}},
		Spec:       &kafkav1.KafkaNodePoolSpec{Replicas: 1, Roles: []kafkav1.ProcessRoles{kafkav1.BROKER_PROCESSROLES}, Storage: &kafkav1.Storage{Type: kafkav1.JBOD_STORAGETYPE, Volumes: []kafkav1.SingleVolumeStorage{{Id: &volumeID, Type: kafkav1.PERSISTENT_CLAIM_SINGLEVOLUMESTORAGETYPE, Size: "100Gi"}}}},
		Status:     &kafkav1.KafkaNodePoolStatus{NodeIds: []int32{0}},
	}
	client := fake.NewSimpleClientset()
	_, err := client.KafkaV1().Kafkas("my-namespace").Create(context.TODO(), kafka, metav1.CreateOptions{})
	assert.Nil(t, err)
	_, err = client.KafkaV1().KafkaNodePools("my-namespace").Create(context.TODO(), nodePool, metav1.CreateOptions{})
	assert.Nil(t, err)

	keks, err := BakeKeks(client, "my-namespace", "my-cluster", "", false, true)
	assert.Nil(t, err)
	assert.NotNil(t, keks)
	assert.True(t, keks.TLS)
	assert.Equal(t, "tls-first", keks.ListenerName)
	assert.Equal(t, uint32(9093), keks.Port)
}

func TestInvalidBrokerPools(t *testing.T) {
	cluster := &kafkav1.Kafka{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "test"}}
	pool := func(name string, id int32) *kafkav1.KafkaNodePool {
		return &kafkav1.KafkaNodePool{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cluster.Namespace, Labels: map[string]string{"strimzi.io/cluster": cluster.Name}},
			Spec:       &kafkav1.KafkaNodePoolSpec{Roles: []kafkav1.ProcessRoles{kafkav1.BROKER_PROCESSROLES}},
			Status:     &kafkav1.KafkaNodePoolStatus{NodeIds: []int32{id}},
		}
	}
	nodes, err := findNodes(fake.NewSimpleClientset(pool("a", 2), pool("b", 2)), cluster)
	assert.Nil(t, nodes)
	assert.ErrorContains(t, err, "duplicate broker ID 2")
	_, err = findNodes(fake.NewSimpleClientset(pool("a", -1)), cluster)
	assert.ErrorContains(t, err, "invalid broker ID -1")
	incomplete := pool("a", 0)
	incomplete.Spec = nil
	_, err = findNodes(fake.NewSimpleClientset(incomplete), cluster)
	assert.ErrorContains(t, err, "missing spec")
}

func TestIncompleteListenerConfiguration(t *testing.T) {
	cluster := &kafkav1.Kafka{}
	_, err := findListener(cluster, "", false)
	assert.ErrorContains(t, err, "spec.kafka")
	cluster.Spec = &kafkav1.KafkaSpec{}
	_, err = findListener(cluster, "plain", false)
	assert.ErrorContains(t, err, "spec.kafka")
	cluster.Spec.Kafka = &kafkav1.KafkaClusterSpec{}
	for _, port := range []int32{-1, 0, 65536} {
		cluster.Spec.Kafka.Listeners = []kafkav1.GenericKafkaListener{{Name: "plain", Port: port}}
		for _, name := range []string{"", "plain"} {
			listener, err := findListener(cluster, name, false)
			assert.Nil(t, listener)
			assert.ErrorContains(t, err, "invalid port")
		}
	}
}

func TestStaleReadyCondition(t *testing.T) {
	cluster := &kafkav1.Kafka{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "test", Generation: 3},
		Status:     &kafkav1.KafkaStatus{ObservedGeneration: 2, Conditions: []kafkav1.Condition{{Type: "Ready", Status: "True"}}},
	}
	client := fake.NewSimpleClientset(cluster)
	_, err := findKafka(client, cluster.Namespace, cluster.Name, false)
	assert.ErrorContains(t, err, "not ready")
	_, err = findKafka(client, cluster.Namespace, cluster.Name, true)
	assert.NoError(t, err)
	cluster.Status.ObservedGeneration = 3
	assert.True(t, isKafkaReady(cluster))
	cluster.Status.ObservedGeneration = 0
	assert.True(t, isKafkaReady(cluster), "older resources can omit observedGeneration")
}

func TestBrokerPoolClusterIdentity(t *testing.T) {
	cluster := &kafkav1.Kafka{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "test"}, Status: &kafkav1.KafkaStatus{ClusterId: "new-id"}}
	pool := &kafkav1.KafkaNodePool{
		ObjectMeta: metav1.ObjectMeta{Name: "brokers", Namespace: "test", Labels: map[string]string{"strimzi.io/cluster": "demo"}},
		Spec:       &kafkav1.KafkaNodePoolSpec{Roles: []kafkav1.ProcessRoles{kafkav1.BROKER_PROCESSROLES}, Replicas: 1},
		Status:     &kafkav1.KafkaNodePoolStatus{NodeIds: []int32{4}, ClusterId: "old-id"},
	}
	nodes, err := findNodes(fake.NewSimpleClientset(pool), cluster)
	assert.Nil(t, nodes)
	assert.ErrorContains(t, err, "brokers belongs to a different Kafka cluster")
	for _, id := range []string{"new-id", ""} {
		pool.Status.ClusterId = id
		nodes, err = findNodes(fake.NewSimpleClientset(pool), cluster)
		assert.NoError(t, err)
		assert.Equal(t, map[int32]string{4: "demo-brokers-4"}, nodes)
	}
}

func TestMutualTLSListenerIsUnsupported(t *testing.T) {
	mtls := kafkav1.GenericKafkaListener{Name: "mutual", Tls: true, Port: 9093, Authentication: &kafkav1.KafkaListenerAuthentication{Type: kafkav1.TLS_KAFKALISTENERAUTHENTICATIONTYPE}}
	spec := &kafkav1.KafkaClusterSpec{Listeners: []kafkav1.GenericKafkaListener{mtls}}
	cluster := &kafkav1.Kafka{Spec: &kafkav1.KafkaSpec{Kafka: spec}}
	for _, allow := range []bool{false, true} {
		for _, name := range []string{"", "mutual"} {
			listener, err := findListener(cluster, name, allow)
			assert.Nil(t, listener)
			assert.ErrorContains(t, err, "mTLS")
		}
	}
	plain := kafkav1.GenericKafkaListener{Name: "plain", Port: 9092}
	spec.Listeners = append(spec.Listeners, plain)
	listener, err := findListener(cluster, "", true)
	assert.NoError(t, err)
	assert.Equal(t, &plain, listener)
}

func TestPartialBrokerPoolStatus(t *testing.T) {
	cluster := &kafkav1.Kafka{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "test"}}
	healthy := &kafkav1.KafkaNodePool{
		ObjectMeta: metav1.ObjectMeta{Name: "healthy", Namespace: "test", Labels: map[string]string{"strimzi.io/cluster": "demo"}},
		Spec:       &kafkav1.KafkaNodePoolSpec{Roles: []kafkav1.ProcessRoles{kafkav1.BROKER_PROCESSROLES}, Replicas: 1},
		Status:     &kafkav1.KafkaNodePoolStatus{NodeIds: []int32{0}, Replicas: 1},
	}
	partial := healthy.DeepCopy()
	partial.Name = "partial"
	partial.Spec.Replicas = 2
	partial.Status.Replicas = 2
	for _, ids := range [][]int32{nil, {3}, {3, 4, 5}} {
		partial.Status.NodeIds = ids
		nodes, err := findNodes(fake.NewSimpleClientset(healthy, partial), cluster)
		assert.Nil(t, nodes)
		assert.ErrorContains(t, err, "partial reports 2 replicas")
	}
	partial.Spec.Roles = []kafkav1.ProcessRoles{kafkav1.CONTROLLER_PROCESSROLES}
	nodes, err := findNodes(fake.NewSimpleClientset(healthy, partial), cluster)
	assert.NoError(t, err)
	assert.Equal(t, map[int32]string{0: "demo-healthy-0"}, nodes)
}
