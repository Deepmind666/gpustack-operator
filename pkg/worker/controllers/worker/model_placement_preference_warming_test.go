package worker

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"

	gpustack "gpustack.ai/gpustack/api/v1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
)

func warmingPlacementStore(name string, downloaded, rate int64) *workercore.NodeModelStore {
	return &workercore.NodeModelStore{
		ObjectMeta: meta.ObjectMeta{Name: name, Generation: 2},
		Spec: workercore.NodeModelStoreSpec{
			Download: workercore.NodeModelStoreDownload{Concurrency: 1, BytesPerSecond: rate},
		},
		Status: workercore.NodeModelStoreStatus{
			ObservedGeneration: 2,
			Models: []workercore.NodeModelStoreModel{{
				Digest:          testArtifactDigest,
				State:           workercore.NodeModelStoreModelStateDownloading,
				SizeBytes:       100 << 20,
				DownloadedBytes: downloaded,
			}},
			Conditions: []gpustack.Condition{{Type: "Ready", Status: meta.ConditionTrue}},
		},
	}
}

func warmingPlacementObjects(stores ...*workercore.NodeModelStore) []ctrlcli.Object {
	objects := make([]ctrlcli.Object, 0, len(stores)*3)
	for _, nms := range stores {
		objects = append(objects, nms, placementCSINode(nms.Name, true), placementNode(nms.Name, nms.Name))
	}
	return objects
}

func TestModelDeploymentPlacementPreferenceRanksWarmingNodes(t *testing.T) {
	ready := placementStore("ready", workercore.NodeModelStoreModelStateReady, meta.ConditionTrue)
	for _, c := range []struct {
		name             string
		downloaded, rate int64
		faster           string
		slower           string
	}{
		{name: "higher rate", downloaded: 80 << 20, rate: 10 << 20, faster: "first", slower: "second"},
		{name: "reduced rate", downloaded: 80 << 20, rate: 2 << 20, faster: "second", slower: "first"},
		{name: "fewer bytes outweigh lower rate", downloaded: 99 << 20, rate: 2 << 20, faster: "first", slower: "second"},
	} {
		t.Run(c.name, func(t *testing.T) {
			first := warmingPlacementStore("first", c.downloaded, c.rate)
			second := warmingPlacementStore("second", 88<<20, 4<<20)
			stale := warmingPlacementStore("stale", 99<<20, 100<<20)
			stale.Status.ObservedGeneration = 1
			wrongDigest := warmingPlacementStore("wrong", 99<<20, 10<<20)
			wrongDigest.Status.Models[0].Digest = "other"
			broken := warmingPlacementStore("unregistered", 99<<20, 10<<20)
			objects := warmingPlacementObjects(ready, first, second, stale, wrongDigest)
			objects = append(objects, broken, placementCSINode(broken.Name, false), placementNode(broken.Name, broken.Name))
			cli := placementDeploymentClient(t, objects...)
			_, err := reconcileModelDeployment(t, cli)
			require.NoError(t, err)
			pods := listReplicas(t, cli)
			require.Len(t, pods, 2)
			for _, pod := range pods {
				terms, err := nodeaffinity.NewPreferredSchedulingTerms(podPreference(&pod))
				require.NoError(t, err)
				score := func(host string) int64 { return terms.Score(placementNode(host, host)) }
				assert.Greater(t, score("ready"), score(c.faster))
				assert.Greater(t, score(c.faster), score(c.slower))
				assert.Positive(t, score(c.slower))
				assert.Zero(t, score("stale"))
				assert.Zero(t, score("wrong"))
				assert.Zero(t, score("unregistered"))
				assert.Empty(t, pod.Spec.NodeSelector[core.LabelHostname])
				if assert.NotNil(t, pod.Spec.Affinity) && assert.NotNil(t, pod.Spec.Affinity.NodeAffinity) {
					assert.Nil(t, pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution)
				}
			}
		})
	}
}

func TestModelDeploymentPlacementPreferenceSkipsUnconfirmedWarming(t *testing.T) {
	for _, c := range []struct {
		name                   string
		generation, observed   int64
		size, downloaded, rate int64
	}{
		{"missing generations", 0, 0, 100, 80, 10},
		{"missing observed generation", 2, 0, 100, 80, 10},
		{"unapplied policy", 2, 1, 100, 80, 10},
		{"future observation", 2, 3, 100, 80, 10},
		{"missing or zero progress", 2, 2, 100, 0, 10},
		{"negative progress", 2, 2, 100, -1, 10},
		{"missing size", 2, 2, 0, 80, 10},
		{"complete but not ready", 2, 2, 100, 100, 10},
		{"progress exceeds size", 2, 2, 100, 101, 10},
		{"unlimited rate", 2, 2, 100, 80, 0},
		{"negative rate", 2, 2, 100, 80, -1},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := warmingPlacementStore("warming", c.downloaded, c.rate)
			store.Generation = c.generation
			store.Status.ObservedGeneration = c.observed
			store.Status.Models[0].SizeBytes = c.size
			cli := placementDeploymentClient(t, warmingPlacementObjects(store)...)
			_, err := reconcileModelDeployment(t, cli)
			require.NoError(t, err)
			pods := listReplicas(t, cli)
			require.Len(t, pods, 2)
			for i := range pods {
				assert.Empty(t, podPreference(&pods[i]))
			}
		})
	}
}
