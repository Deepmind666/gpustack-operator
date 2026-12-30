package worker

import (
	"cmp"
	"context"
	"slices"

	core "k8s.io/api/core/v1"
	storage "k8s.io/api/storage/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	gpustack "gpustack.ai/gpustack/api/v1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
)

const (
	// modelPlacementPreferenceWeight is the weight of the preferred term naming a digest's Ready nodes.
	// It is the weight the preference was measured with; TAS only compares scores with each other, so a
	// Pod carrying one term is placed the same under any weight, and several terms weigh equally.
	modelPlacementPreferenceWeight = 100

	// modelPlacementWarmGap is subtracted from the Ready weight to form the warming tier's weight.
	// Downloading hosts get lower scores, with distinct waits ordered below that starting weight.
	modelPlacementWarmGap = 10

	// modelPlacementMaxNodes bounds the hostnames one term names, so the size a preference adds to a
	// Pod and to its Workload does not grow with the cluster.
	modelPlacementMaxNodes = 16

	// nodeModelStoreConditionReady is the condition the plugin keeps True while it serves its node.
	nodeModelStoreConditionReady = "Ready"
)

// modelPlacementCandidate is a node that holds a digest ready to mount or warming toward it.
type modelPlacementCandidate struct {
	node     string
	hostname string
	model    workercore.NodeModelStoreModel
	wait     float64
}

// placementPreference returns the preference for the Pods these weights are mounted by: the nodes
// holding a node-delivered digest ready to mount or warming toward it, the nodes kubelet reports
// holding an image artifact's image, or nil for any other delivery, a blocked resolution, or a
// reference no node holds.
//
// It walks every NodeModelStore, so it is computed only by a pass that creates Pods, once for all of
// them: that keeps a reconcile that creates nothing from paying for it, and gives every member of a
// replica the same term, which Kueue needs because it builds the replica's PodSet from one member.
func (w *modelArtifactWeights) placementPreference(ctx context.Context, cli ctrlcli.Reader) []*core.PreferredSchedulingTerm {
	if w == nil || w.Blocked || w.Render == nil {
		return nil
	}

	switch w.Render.Delivery {
	case workercore.ModelDeploymentModelDeliveryNode:
		return modelPlacementPreference(ctx, cli, w.Render.ManifestDigest)
	case workercore.ModelDeploymentModelDeliveryRemote:
		// A remote replica's locality answer is the SOURCE's: the nodes whose source runtime
		// serves the digest are the ones its transfer reads from, so preferring them is the same
		// placement gain the disk preference gives a node-delivered mount.
		if term := modelPlacementModelTransferPreference(ctx, cli, w.Render.ManifestDigest); term != nil {
			return []*core.PreferredSchedulingTerm{term}
		}
	case workercore.ModelDeploymentModelDeliveryImage:
		if term := modelPlacementImagePreference(ctx, cli, w.Render.ImageReference); term != nil {
			return []*core.PreferredSchedulingTerm{term}
		}
	}
	return nil
}

// modelPlacementModelTransferPreference returns the preferred node-affinity term naming the nodes whose
// source runtime currently serves the digest — an admitted generation in the node's model-transfer report.
// It is a preference, never a filter, for the same reasons the disk preference is one: the
// transfer reads from whatever prepared node the replica lands on, and a stale entry costs at
// most a longer transfer.
func modelPlacementModelTransferPreference(ctx context.Context, cli ctrlcli.Reader, digest string) *core.PreferredSchedulingTerm {
	logger := ctrllog.FromContext(ctx)

	stores := new(workercore.NodeModelStoreList)
	if err := cli.List(ctx, stores); err != nil {
		logger.Error(err, "list node model stores for a model-transfer placement preference; none is added")
		return nil
	}

	var hostnames []string
	for i := range stores.Items {
		nms := &stores.Items[i]
		if !nodeModelStoreReady(nms) || nms.Status.ModelTransfer == nil {
			continue
		}
		serving := slices.ContainsFunc(nms.Status.ModelTransfer.Generations, func(g workercore.NodeModelStoreModelTransferGeneration) bool {
			return g.Digest == digest && g.State == workercore.NodeModelStoreModelTransferGenerationStateServing
		})
		if !serving {
			continue
		}
		node := new(core.Node)
		if err := cli.Get(ctx, ctrlcli.ObjectKey{Name: nms.Name}, node); err != nil {
			if ctrlcli.IgnoreNotFound(err) != nil {
				logger.Error(err, "read a Node for a model-transfer placement preference; the node is left out", "node", nms.Name)
			}
			continue
		}
		hostname := node.Labels[core.LabelHostname]
		if hostname == "" {
			continue
		}
		hostnames = append(hostnames, hostname)
	}
	if len(hostnames) == 0 {
		return nil
	}
	slices.Sort(hostnames)
	if len(hostnames) > modelPlacementMaxNodes {
		hostnames = hostnames[:modelPlacementMaxNodes]
	}

	return &core.PreferredSchedulingTerm{
		Weight: modelPlacementPreferenceWeight,
		Preference: core.NodeSelectorTerm{MatchExpressions: []core.NodeSelectorRequirement{
			{Key: core.LabelHostname, Operator: core.NodeSelectorOpIn, Values: hostnames},
		}},
	}
}

// modelPlacementImagePreference returns the preferred node-affinity term naming the nodes kubelet
// reports holding an image artifact's reference, or nil when none does.
//
// A PREFERENCE, NEVER A FILTER, for the same reasons the digest preference is one: Kueue's
// topology-aware scheduling reads the term as a score among the nodes that already fit the Pod, so
// a wrong or stale entry costs at most one pull on another node. And a stale entry is likely:
// the report is kubelet's Node.status.images, bounded by --node-status-max-images (default 50), so
// a node running many images may never name this one, and a collected one lingers until the next
// report. The softness is what makes that affordable: absence only forfeits this round's locality
// gain. No size is read — the CRI size is the compressed image, measured well under the real
// occupancy, and capacity is nobody's question here.
//
// The order is hostname-sorted and then capped, because Node.status.images carries no
// referenced-now or last-used signal for an image: sorting on the names is the only ordering that
// depends on nothing but the candidates, so the members of one replica built from one snapshot
// carry the same list.
func modelPlacementImagePreference(ctx context.Context, cli ctrlcli.Reader, reference string) *core.PreferredSchedulingTerm {
	logger := ctrllog.FromContext(ctx)

	nodes := new(core.NodeList)
	if err := cli.List(ctx, nodes); err != nil {
		logger.Error(err, "list nodes for an image placement preference; none is added")
		return nil
	}

	var hostnames []string
	for i := range nodes.Items {
		node := &nodes.Items[i]
		holds := slices.ContainsFunc(node.Status.Images, func(img core.ContainerImage) bool {
			return slices.Contains(img.Names, reference)
		})
		if !holds {
			continue
		}
		hostname := node.Labels[core.LabelHostname]
		if hostname == "" {
			continue
		}
		hostnames = append(hostnames, hostname)
	}
	if len(hostnames) == 0 {
		return nil
	}
	slices.Sort(hostnames)
	if len(hostnames) > modelPlacementMaxNodes {
		hostnames = hostnames[:modelPlacementMaxNodes]
	}

	return &core.PreferredSchedulingTerm{
		Weight: modelPlacementPreferenceWeight,
		Preference: core.NodeSelectorTerm{MatchExpressions: []core.NodeSelectorRequirement{
			{Key: core.LabelHostname, Operator: core.NodeSelectorOpIn, Values: hostnames},
		}},
	}
}

// modelPlacementPreference returns the preferred node-affinity terms naming the nodes that hold digest
// ready to mount or warming toward it, ordered by weight descending. It returns nil when no node holds
// or is warming the digest.
//
// A PREFERENCE, NEVER A FILTER. Kueue's topology-aware scheduling reads the term as a node score among
// the nodes that already fit the Pod, so a wrong or stale entry costs at most one download on another
// node. For the same reason a read that fails yields no term rather than an error: holding a Pod back
// because its preference could not be computed would put the file location ahead of compute.
//
// A Ready node counts while three things hold: its NodeModelStore lists the digest Ready, that object's
// Ready condition is True, and its CSINode lists the plugin's driver now. The third is there because
// the object does not say when it went stale: a node the plugin left keeps its object and a Ready
// condition that stops changing, while kubelet drops the driver from CSINode.
//
// A Downloading node gets a lower weight only after the plugin applies the current spec and
// reports partial progress. Missing bytes divided by the node-wide rate limit gives an optimistic
// wait, not a measurement of the download's throughput.
//
// The values are the nodes' kubernetes.io/hostname labels, not their names: TAS keys its nodes by that
// label, and some providers set it to something other than the Node's name.
func modelPlacementPreference(ctx context.Context, cli ctrlcli.Reader, digest string) []*core.PreferredSchedulingTerm {
	logger := ctrllog.FromContext(ctx)

	stores := new(workercore.NodeModelStoreList)
	if err := cli.List(ctx, stores); err != nil {
		logger.Error(err, "list node model stores for a placement preference; none is added")
		return nil
	}

	var readyCandidates []modelPlacementCandidate
	var warmingCandidates []modelPlacementCandidate
	for i := range stores.Items {
		nms := &stores.Items[i]
		if !nodeModelStoreReady(nms) {
			continue
		}

		j := slices.IndexFunc(nms.Status.Models, func(m workercore.NodeModelStoreModel) bool {
			return m.Digest == digest && m.State == workercore.NodeModelStoreModelStateReady
		})
		ready := j >= 0
		if !ready {
			if nms.Generation <= 0 || nms.Status.ObservedGeneration != nms.Generation {
				continue
			}
			j = slices.IndexFunc(nms.Status.Models, func(m workercore.NodeModelStoreModel) bool {
				return m.Digest == digest && m.State == workercore.NodeModelStoreModelStateDownloading
			})
			if j < 0 {
				continue
			}
		}
		model := nms.Status.Models[j]
		rate := nms.Spec.Download.BytesPerSecond
		// Zero is indistinguishable from an omitted progress report.
		if !ready && (model.DownloadedBytes <= 0 || model.DownloadedBytes >= model.SizeBytes || rate <= 0) {
			continue
		}

		csiNode := new(storage.CSINode)
		if err := cli.Get(ctx, ctrlcli.ObjectKey{Name: nms.Name}, csiNode); err != nil {
			if ctrlcli.IgnoreNotFound(err) != nil {
				logger.Error(err, "read a CSINode for a placement preference; the node is left out", "node", nms.Name)
			}
			continue
		}
		if !csiNodeListsModelDriver(csiNode) {
			continue
		}

		node := new(core.Node)
		if err := cli.Get(ctx, ctrlcli.ObjectKey{Name: nms.Name}, node); err != nil {
			if ctrlcli.IgnoreNotFound(err) != nil {
				logger.Error(err, "read a Node for a placement preference; the node is left out", "node", nms.Name)
			}
			continue
		}
		hostname := node.Labels[core.LabelHostname]
		if hostname == "" {
			continue
		}

		candidate := modelPlacementCandidate{node: nms.Name, hostname: hostname, model: model}
		if ready {
			readyCandidates = append(readyCandidates, candidate)
		} else {
			candidate.wait = float64(model.SizeBytes-model.DownloadedBytes) / float64(rate)
			warmingCandidates = append(warmingCandidates, candidate)
		}
	}

	var terms []*core.PreferredSchedulingTerm
	readyHostnames := modelPlacementHostnames(readyCandidates)
	if len(readyHostnames) > 0 {
		terms = append(terms, placementHostnameTerm(modelPlacementPreferenceWeight, readyHostnames))
	}
	slices.SortFunc(warmingCandidates, func(a, b modelPlacementCandidate) int {
		if order := cmp.Compare(a.wait, b.wait); order != 0 {
			return order
		}
		return cmp.Compare(a.node, b.node)
	})
	seen := make(map[string]bool, modelPlacementMaxNodes)
	for _, hostname := range readyHostnames {
		seen[hostname] = true
	}
	weight := int32(modelPlacementPreferenceWeight - modelPlacementWarmGap)
	var previousWait float64
	var warmingTerm *core.PreferredSchedulingTerm
	for _, candidate := range warmingCandidates {
		if len(seen) >= modelPlacementMaxNodes {
			break
		}
		if seen[candidate.hostname] {
			continue
		}
		if warmingTerm == nil || previousWait != candidate.wait {
			warmingTerm = placementHostnameTerm(weight, nil)
			terms = append(terms, warmingTerm)
			previousWait = candidate.wait
			weight--
		}
		expr := &warmingTerm.Preference.MatchExpressions[0]
		expr.Values = append(expr.Values, candidate.hostname)
		seen[candidate.hostname] = true
	}

	return terms
}

func placementHostnameTerm(weight int32, hosts []string) *core.PreferredSchedulingTerm {
	return &core.PreferredSchedulingTerm{
		Weight: weight,
		Preference: core.NodeSelectorTerm{MatchExpressions: []core.NodeSelectorRequirement{
			{Key: core.LabelHostname, Operator: core.NodeSelectorOpIn, Values: hosts},
		}},
	}
}

// modelPlacementHostnames orders candidates and returns the hostnames of the first
// modelPlacementMaxNodes: nodes where a Pod mounts the digest now, then the most recently used, then
// by node name. Nodes serving the digest now are the likeliest to be in the pool of the consumer's
// other replicas, which is what a truncated list should keep. The order depends on nothing but the
// candidates, so the members of one replica built from one snapshot carry the same list.
func modelPlacementHostnames(candidates []modelPlacementCandidate) []string {
	sorted := slices.Clone(candidates)
	slices.SortFunc(sorted, func(a, b modelPlacementCandidate) int {
		if a.model.Referenced != b.model.Referenced {
			if a.model.Referenced {
				return -1
			}
			return 1
		}
		if c := cmp.Compare(lastUsedUnix(b.model), lastUsedUnix(a.model)); c != 0 {
			return c
		}
		return cmp.Compare(a.node, b.node)
	})
	if len(sorted) > modelPlacementMaxNodes {
		sorted = sorted[:modelPlacementMaxNodes]
	}

	hostnames := make([]string, 0, len(sorted))
	for i := range sorted {
		hostnames = append(hostnames, sorted[i].hostname)
	}

	return hostnames
}

func lastUsedUnix(m workercore.NodeModelStoreModel) int64 {
	if m.LastUsedTime == nil {
		return 0
	}

	return m.LastUsedTime.Unix()
}

func nodeModelStoreReady(nms *workercore.NodeModelStore) bool {
	return slices.ContainsFunc(nms.Status.Conditions, func(c gpustack.Condition) bool {
		return c.Type == nodeModelStoreConditionReady && c.Status == meta.ConditionTrue
	})
}

// injectModelPlacementPreference appends terms to a Pod's preferred node affinity, keeping every term
// already there.
//
// A Pod asking Kueue for a preferred topology level gets nothing: with TASBalancedPlacement on, as the
// chart has it, such a PodSet was measured to lose its node-affinity score entirely, so the term would
// claim a preference that nothing honors.
func injectModelPlacementPreference(pod *core.Pod, terms ...*core.PreferredSchedulingTerm) {
	if _, ok := pod.Annotations[kueue.PodSetPreferredTopologyAnnotation]; ok {
		return
	}
	for _, term := range terms {
		if term == nil {
			continue
		}
		if pod.Spec.Affinity == nil {
			pod.Spec.Affinity = &core.Affinity{}
		}
		if pod.Spec.Affinity.NodeAffinity == nil {
			pod.Spec.Affinity.NodeAffinity = &core.NodeAffinity{}
		}
		na := pod.Spec.Affinity.NodeAffinity
		na.PreferredDuringSchedulingIgnoredDuringExecution = append(na.PreferredDuringSchedulingIgnoredDuringExecution, *term.DeepCopy())
	}
}
