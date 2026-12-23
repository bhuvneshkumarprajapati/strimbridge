/*
Copyright © 2025 Jakub Scholz

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package keks

import (
	"context"
	"fmt"
	"log/slog"
	"slices"

	strimziapi "github.com/strimzi/go/pkg/apis/kafka.strimzi.io/v1"
	strimziclient "github.com/strimzi/go/pkg/client/clientset/versioned"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type Keks struct {
	Nodes        map[int32]string
	Port         uint32
	TLS          bool
	ListenerName string
}

func BakeKeks(strimzi strimziclient.Interface, namespace string, clusterName string, listenerName string, allowUnready bool, allowInsecureTLS bool) (*Keks, error) {
	kafka, err := findKafka(strimzi, namespace, clusterName, allowUnready)
	if err != nil {
		return nil, err
	}

	listener, err := findListener(kafka, listenerName, allowInsecureTLS)
	if err != nil {
		return nil, err
	}

	nodes, err := findNodes(strimzi, kafka)
	if err != nil {
		return nil, err
	}

	keks := &Keks{
		Port:         uint32(listener.Port),
		Nodes:        nodes,
		TLS:          listener.Tls,
		ListenerName: listener.Name,
	}

	return keks, nil
}

func findKafka(strimzi strimziclient.Interface, namespace string, clusterName string, allowUnready bool) (*strimziapi.Kafka, error) {
	kafka, err := strimzi.KafkaV1().Kafkas(namespace).Get(context.TODO(), clusterName, v1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			//goland:noinspection GoErrorStringFormat
			return nil, fmt.Errorf("Kafka cluster %s in namespace %s was not found", clusterName, namespace)
		}

		//goland:noinspection GoErrorStringFormat
		return nil, fmt.Errorf("failed to get Kafka cluster %s in namespace %s: %w", clusterName, namespace, err)
	}

	if !isKafkaReady(kafka) {
		if !allowUnready {
			//goland:noinspection GoErrorStringFormat
			return nil, fmt.Errorf("Kafka cluster %s in namespace %s was found, but it is not ready. Use --allow-unready to override this check", clusterName, namespace)
		}

		slog.Warn("Kafka cluster is not Ready, continuing because the readiness check was overridden", "name", clusterName, "namespace", namespace, "overrideFlag", "--allow-unready")
	}

	slog.Info("Found Kafka cluster", "name", clusterName, "namespace", namespace)

	return kafka, nil
}

func isKafkaReady(kafka *strimziapi.Kafka) bool {
	if kafka.Status == nil {
		return false
	}
	// A Ready condition from before a spec change does not describe the new listeners.
	// Preserve compatibility with status objects that omit observedGeneration.
	if observed := kafka.Status.ObservedGeneration; observed > 0 && observed < kafka.Generation {
		return false
	}
	for _, condition := range kafka.Status.Conditions {
		if condition.Type == "Ready" && condition.Status == "True" {
			return true
		}
	}
	return false
}

func findListener(kafka *strimziapi.Kafka, listenerName string, allowInsecureTLS bool) (*strimziapi.GenericKafkaListener, error) {
	if kafka.Spec == nil || kafka.Spec.Kafka == nil {
		return nil, fmt.Errorf("Kafka cluster %s is missing spec.kafka", kafka.Name)
	}

	var listener *strimziapi.GenericKafkaListener
	var err error

	if listenerName != "" {
		listener, err = findListenerByName(kafka, listenerName, allowInsecureTLS)
		if err != nil {
			return nil, err
		}
	} else {
		listener, err = findFirstSuitableListener(kafka, allowInsecureTLS)
		if err != nil {
			return nil, err
		}
	}

	if listener == nil {
		return nil, fmt.Errorf("failed to find listener")
	}

	if listener.Port < 1 || listener.Port > 65535 {
		return nil, fmt.Errorf("Kafka listener %s has invalid port %d", listener.Name, listener.Port)
	}

	slog.Info("Found suitable port", "port", listener.Port, "listener", listener.Name, "tls", listener.Tls)
	return listener, nil
}

func requiresClientCertificate(listener strimziapi.GenericKafkaListener) bool {
	return listener.Authentication != nil && listener.Authentication.Type == strimziapi.TLS_KAFKALISTENERAUTHENTICATIONTYPE
}

func findFirstSuitableListener(kafka *strimziapi.Kafka, allowInsecureTLS bool) (*strimziapi.GenericKafkaListener, error) {
	onlyMutualTLS := len(kafka.Spec.Kafka.Listeners) > 0
	for _, listener := range kafka.Spec.Kafka.Listeners {
		if requiresClientCertificate(listener) {
			continue
		}
		onlyMutualTLS = false
		if !listener.Tls || allowInsecureTLS {
			slog.Info("Found suitable listener", "listener", listener.Name, "tls", listener.Tls)
			return &listener, nil
		}
	}

	if onlyMutualTLS {
		return nil, fmt.Errorf("all Kafka listeners require unsupported mTLS authentication")
	}
	if allowInsecureTLS {
		return nil, fmt.Errorf("no Kafka listener found")
	}
	return nil, fmt.Errorf("no Kafka listener without TLS encryption found. Use --allow-insecure-tls to allow TLS-encrypted listeners")
}

func findListenerByName(kafka *strimziapi.Kafka, listenerName string, allowInsecureTLS bool) (*strimziapi.GenericKafkaListener, error) {
	for _, listener := range kafka.Spec.Kafka.Listeners {
		if listener.Name == listenerName {
			if requiresClientCertificate(listener) {
				return nil, fmt.Errorf("Kafka listener %s requires unsupported mTLS authentication", listenerName)
			}
			if listener.Tls && !allowInsecureTLS {
				//goland:noinspection GoErrorStringFormat
				return nil, fmt.Errorf("Kafka listener with name %s exists, but has unsupported configuration (TLS encryption is enabled). Use --allow-insecure-tls to allow it", listenerName)
			} else {
				return &listener, nil
			}
		}
	}

	// We did not find the listener with the right name
	//goland:noinspection GoErrorStringFormat
	return nil, fmt.Errorf("Kafka listener with name %s was not found", listenerName)
}

func findNodes(strimzi strimziclient.Interface, kafka *strimziapi.Kafka) (map[int32]string, error) {
	slog.Debug("Searching for Kafka nodes in node pools")
	nodes := make(map[int32]string)

	nodePools, err := strimzi.KafkaV1().KafkaNodePools(kafka.Namespace).List(context.TODO(), v1.ListOptions{LabelSelector: "strimzi.io/cluster=" + kafka.Name})
	if err != nil {
		return nil, fmt.Errorf("failed to list Kafka Node Pools: %w", err)
	}

	for _, nodePool := range nodePools.Items {
		if nodePool.Spec == nil {
			return nil, fmt.Errorf("Kafka node pool %s is missing spec", nodePool.Name)
		}
		if slices.Contains(nodePool.Spec.Roles, strimziapi.BROKER_PROCESSROLES) {
			// Compare observed counts only. Desired replicas may differ during scaling.
			if status := nodePool.Status; status != nil && status.Replicas > 0 && int(status.Replicas) != len(status.NodeIds) {
				return nil, fmt.Errorf("broker pool %s reports %d replicas but %d node IDs", nodePool.Name, status.Replicas, len(status.NodeIds))
			}
			if nodePool.Status != nil && len(nodePool.Status.NodeIds) > 0 {
				// A cluster recreated under the same name can still have pools reporting the old ID.
				if kafka.Status != nil && kafka.Status.ClusterId != "" && nodePool.Status.ClusterId != "" && kafka.Status.ClusterId != nodePool.Status.ClusterId {
					return nil, fmt.Errorf("broker pool %s belongs to a different Kafka cluster than %s", nodePool.Name, kafka.Name)
				}
				for _, nodeId := range nodePool.Status.NodeIds {
					if nodeId < 0 {
						return nil, fmt.Errorf("invalid broker ID %d in node pool %s", nodeId, nodePool.Name)
					}
					pod := fmt.Sprintf("%s-%s-%d", kafka.Name, nodePool.Name, nodeId)
					if previous, found := nodes[nodeId]; found {
						return nil, fmt.Errorf("duplicate broker ID %d for pods %s and %s", nodeId, previous, pod)
					}
					nodes[nodeId] = pod
				}
			}
		}
	}

	if len(nodes) == 0 {
		return nil, fmt.Errorf("Kafka cluster %s in namespace %s has no broker-role nodes to expose", kafka.Name, kafka.Namespace)
	}

	slog.Info("Found Kafka nodes", "nodes", nodes)
	return nodes, nil
}
