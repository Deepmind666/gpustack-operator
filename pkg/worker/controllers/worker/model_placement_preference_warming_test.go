package worker

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"

	gpustack "gpustack.ai/gpustack/api/v1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
)

func warmingPlacementStore(name string, downloaded, rate int64) *workercore.NodeModelStore {
	return &workercore.NodeModelStore{
		ObjectMeta: meta.ObjectMeta{Name: name},
		Spec: workercore.NodeModelStoreSpec{
			Download: workercore.NodeModelStoreDownload{BytesPerSecond: rate},
		},
		Status: workercore.NodeModelStoreStatus{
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
		name   string
		rate   int64
		faster string
		slower string
	}{
		{name: "higher rate", rate: 10 << 20, faster: "first", slower: "second"},
		{name: "reduced rate", rate: 2 << 20, faster: "second", slower: "first"},
	} {
		t.Run(c.name, func(t *testing.T) {
			first := warmingPlacementStore("first", 80<<20, c.rate)
			second := warmingPlacementStore("second", 88<<20, 4<<20)
			unlimited := warmingPlacementStore("unlimited", 98<<20, 0)
			wrongDigest := warmingPlacementStore("wrong", 99<<20, 10<<20)
			wrongDigest.Status.Models[0].Digest = "other"
			broken := warmingPlacementStore("unregistered", 99<<20, 10<<20)
			objects := warmingPlacementObjects(ready, first, second, unlimited, wrongDigest)
			objects = append(objects, broken, placementCSINode(broken.Name, false), placementNode(broken.Name, broken.Name))
			cli := placementDeploymentClient(t, objects...)
			_, err := reconcileModelDeployment(t, cli)
			require.NoError(t, err)
			pods := listReplicas(t, cli)
			require.Len(t, pods, 2)
			for _, pod := range pods {
				score := make(map[string]int32)
				for _, term := range podPreference(&pod) {
					for _, expression := range term.Preference.MatchExpressions {
						if expression.Key == core.LabelHostname && expression.Operator == core.NodeSelectorOpIn {
							for _, hostname := range expression.Values {
								score[hostname] += term.Weight
							}
						}
					}
				}
				assert.Greater(t, score["ready"], score[c.faster])
				assert.Greater(t, score[c.faster], score[c.slower])
				assert.Positive(t, score[c.slower])
				assert.Zero(t, score["unlimited"])
				assert.Zero(t, score["wrong"])
				assert.Zero(t, score["unregistered"])
				assert.Empty(t, pod.Spec.NodeSelector[core.LabelHostname])
				if assert.NotNil(t, pod.Spec.Affinity) && assert.NotNil(t, pod.Spec.Affinity.NodeAffinity) {
					assert.Nil(t, pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution)
				}
			}
		})
	}
}
