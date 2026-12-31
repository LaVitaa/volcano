/*
Copyright 2026 The Volcano Authors.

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

package utils

import (
	"context"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"

	"volcano.sh/volcano/cmd/scheduler/app/options"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/framework"
	"volcano.sh/volcano/pkg/scheduler/util"
	commonutil "volcano.sh/volcano/pkg/util"
)

const (
	ReasonGangPreempt = "gangpreempt"
	ReasonGangReclaim = "gangreclaim"
)

// BuildNominationPlanInDomain dry-runs eviction + placement in jobDomainHyperNode and returns a
// fresh plan Statement only when the target job reaches JobPipelined. session is clean on return;
// callers use ApplyNominationPlan to stage it, or may drop the plan if not proceeding.
func BuildNominationPlanInDomain(ssn *framework.Session, queue *api.QueueInfo, job *api.JobInfo, jobDomainHyperNode *api.HyperNodeInfo, victims []*api.TaskInfo, reason string, enablePredCache bool) (*framework.Statement, map[api.SubJobID]string, bool) {
	if ssn == nil || job == nil || jobDomainHyperNode == nil {
		return nil, nil, false
	}
	nodesForDomain := ssn.RealNodesList[jobDomainHyperNode.Name]
	if len(nodesForDomain) == 0 {
		return nil, nil, false
	}

	worksheet := organizeEvictionWorksheet(ssn, job)
	if worksheet.Empty() {
		// TODO: Worksheet is empty while allocate may still have eligible pending (e.g. SchGated /
		// empty-resreq filtered here only, pending tasks missing from SubJobs maps with fallback
		// ordering in allocate, or subjob index skew). Model those paths before returning a plan.
		return nil, nil, false
	}

	jobWasReady := ssn.JobReady(job)
	simulation := gangSimulation{job: job, victims: victims}
	subJobHyperNodes := make(map[api.SubJobID]string)
	jobPipelinedAfterLastSubJob := false

	for !worksheet.subJobs.Empty() {
		subJob := worksheet.subJobs.Pop().(*api.SubJobInfo)
		sjWS := worksheet.subJobWorksheets[subJob.UID]
		if sjWS == nil || sjWS.tasks.Empty() {
			continue
		}

		// Flat jobs try the domain itself as their only gradient.
		gradients := [][]*api.HyperNodeInfo{{jobDomainHyperNode}}
		if job.ContainsHardTopology() || job.ContainsHardPodGroupAntiAffinity() {
			gradients, _ = ssn.HyperNodeGradientForSubJobFn(subJob, jobDomainHyperNode, api.PurposeEvict)
		}
		selected := simulation.placeSubJob(ssn, queue, subJob.UID, sjWS, gradients, enablePredCache)
		if selected == nil {
			return nil, nil, false
		}
		subJobHyperNodes[subJob.UID] = selected.Name
		jobPipelinedAfterLastSubJob = ssn.JobPipelined(simulation.job)

		// Stop once the simulated placements satisfy the job.
		//   jobWasReady:                 job already JobReady; caller only requested one sub-job's pending placement.
		//   jobPipelinedAfterLastSubJob: starting-up job; simulated job now flips JobPipelined.
		if jobWasReady || jobPipelinedAfterLastSubJob {
			break
		}
	}

	if !jobPipelinedAfterLastSubJob {
		return nil, nil, false
	}
	// Validate reservations only after the whole gang fits. Save a detached
	// plan and undo the temporary statement even if a reservation fails.
	stmt := framework.NewStatement(ssn)
	defer stmt.Discard()
	for _, victim := range victims {
		stmt.Evict(victim.Clone(), reason)
	}
	for _, placed := range simulation.placed {
		task := job.Tasks[placed.UID].Clone()
		if queue != nil && !ssn.Allocatable(queue, task) {
			return nil, nil, false
		}
		if err := stmt.Pipeline(task, placed.NodeName, len(victims) > 0); err != nil {
			klog.ErrorS(err, "Failed to reserve gang placement", "task", task.Name)
			return nil, nil, false
		}
	}
	plan := framework.SaveOperations(stmt)
	return plan, subJobHyperNodes, true
}

// ApplyNominationPlan isolates each attempt so a failed reservation cannot
// leave evictions or earlier placements in the caller's statement.
func ApplyNominationPlan(ssn *framework.Session, stmt, plan *framework.Statement) error {
	attempt := framework.NewStatement(ssn)
	if err := attempt.RecoverOperations(plan); err != nil {
		attempt.Discard()
		return err
	}
	stmt.Merge(attempt)
	return nil
}

type evictionWorksheet struct {
	subJobs          *util.PriorityQueue
	subJobWorksheets map[api.SubJobID]*evictionSubWorksheet
}

type evictionSubWorksheet struct {
	tasks *util.PriorityQueue
}

func (w *evictionWorksheet) Empty() bool {
	return w.subJobs == nil || w.subJobs.Empty()
}

// organizeEvictionWorksheet mirrors allocate.organizeJobWorksheet ordering and MinSubJobs gating.
func organizeEvictionWorksheet(ssn *framework.Session, job *api.JobInfo) *evictionWorksheet {
	subJobs := make([]*api.SubJobInfo, 0, len(job.SubJobs))
	subJobCountMap := map[api.SubJobGID]int32{}
	for _, subJob := range job.SubJobs {
		if ssn.SubJobReady(job, subJob) {
			subJobCountMap[subJob.GID]++
		} else {
			subJobs = append(subJobs, subJob)
		}
	}
	slices.SortFunc(subJobs, func(l, r *api.SubJobInfo) int {
		if !ssn.SubJobOrderFn(l, r) {
			return 1
		}
		return -1
	})
	requireSubJobs := sets.Set[api.SubJobID]{}
	for _, subJob := range subJobs {
		if subJobCountMap[subJob.GID] < job.MinSubJobs[subJob.GID] {
			requireSubJobs.Insert(subJob.UID)
			subJobCountMap[subJob.GID]++
		}
	}
	jWorksheet := &evictionWorksheet{
		subJobs: util.NewPriorityQueue(func(l, r interface{}) bool {
			lv := l.(*api.SubJobInfo)
			rv := r.(*api.SubJobInfo)
			lreq := requireSubJobs.Has(lv.UID)
			rreq := requireSubJobs.Has(rv.UID)
			if lreq != rreq {
				return lreq
			}
			return ssn.SubJobOrderFn(l, r)
		}),
		subJobWorksheets: make(map[api.SubJobID]*evictionSubWorksheet),
	}

	for subJobID, subJob := range job.SubJobs {
		sjWorksheet := &evictionSubWorksheet{
			tasks: util.NewPriorityQueue(ssn.TaskOrderFn),
		}
		for _, task := range subJob.TaskStatusIndex[api.Pending] {
			if task.SchGated || !task.HasSchedulingResourceRequests() {
				continue
			}
			sjWorksheet.tasks.Push(task)
		}
		if !sjWorksheet.tasks.Empty() {
			jWorksheet.subJobs.Push(subJob)
			jWorksheet.subJobWorksheets[subJobID] = sjWorksheet
		}
	}
	return jWorksheet
}

// gangSimulation holds only successful placements, in scheduling order. A failed
// gradient must leave both the job indexes and the replay sequence intact.
type gangSimulation struct {
	job     *api.JobInfo
	victims []*api.TaskInfo
	placed  []*api.TaskInfo
}

func (g *gangSimulation) placeSubJob(ssn *framework.Session, queue *api.QueueInfo, subJobID api.SubJobID,
	worksheet *evictionSubWorksheet, gradients [][]*api.HyperNodeInfo, enablePredCache bool) *api.HyperNodeInfo {
	for _, row := range gradients {
		for _, hn := range row {
			if hn != nil && g.runSimulateTrialAtHyperNode(ssn, queue, subJobID, worksheet, hn.Name, enablePredCache) {
				return hn
			}
		}
	}
	return nil
}

func (g *gangSimulation) runSimulateTrialAtHyperNode(ssn *framework.Session, queue *api.QueueInfo, subJobID api.SubJobID,
	sjWS *evictionSubWorksheet, hyperNodeKey string, enablePredCache bool) bool {
	candidate := ssn.RealNodesList[hyperNodeKey]
	if len(candidate) == 0 {
		return false
	}
	trial := *g
	trial.job = g.job.Clone()
	ctx := api.WithFullSimulation(context.Background())
	tasks := sjWS.tasks.Clone()
	for !tasks.Empty() {
		id := tasks.Pop().(*api.TaskInfo).UID
		task := trial.job.Tasks[id]
		// JobInfo.Clone clones TaskInfo but shares Pod pointers with the session.
		task.Pod = task.Pod.DeepCopy()
		eligible := ssn.FilterOutUnschedulableAndUnresolvableNodesForTask(task)
		if len(ssn.NodeList) > 0 && len(eligible) == 0 {
			return false
		}
		nodes := intersectNodesByName(candidate, eligible)
		if len(nodes) == 0 || ssn.PrePredicateFn(task) != nil {
			return false
		}
		// A preemption candidate may still fail device or inter-pod checks.
		// Limit the number of feasible nodes only after simulation.
		screening := util.NewPredicateHelperWithFeasibleNodeTarget(int32(len(nodes)))
		nodes, _ = screening.PredicateNodes(task, nodes, ssn.PredicateForPreemptAction, enablePredCache, ssn.NodesInShard)
		if len(nodes) == 0 {
			return false
		}
		state, copies, err := trial.replay(ctx, ssn, task)
		if err != nil {
			klog.V(4).InfoS("Failed to replay gang placements", "task", task.Name, "err", err)
			return false
		}
		if queue != nil && !ssn.SimulateAllocatableFn(ctx, state, queue, task) {
			return false
		}
		for i, node := range nodes {
			if copyNode := copies[node.Name]; copyNode != nil {
				nodes[i] = copyNode
			}
		}
		// Predicate errors are valid only for this particular placement prefix.
		feasible, _ := util.NewPredicateHelper().PredicateNodes(task, nodes, func(t *api.TaskInfo, n *api.NodeInfo) error {
			// Untouched nodes only need a copy if the predicate helper visits them.
			if copies[n.Name] == nil && n.Node != nil {
				n = n.Clone()
			}
			return simulatePredicate(ctx, ssn, state.Clone(), t, n)
		}, enablePredCache, ssn.NodesInShard)
		best := prioritizeNodesForSimulate(ssn, task, feasible)
		if best == nil || !task.InitResreq.LessEqual(best.FutureIdle(), api.Zero) {
			return false
		}
		task.NodeName = best.Name
		trial.job.UpdateTaskStatus(task, api.Pipelined)
		trial.placed = append(trial.placed, task)
	}
	subJob := trial.job.SubJobs[subJobID]
	if subJob == nil || (!ssn.SubJobReady(trial.job, subJob) && !ssn.SubJobPipelined(trial.job, subJob)) {
		return false
	}
	*g = trial
	return true
}

// Each task has its own prefilter state. Replay removals and placements on
// the same per-node copy, invoking each plugin before changing the pod set.
func (g *gangSimulation) replay(ctx context.Context, ssn *framework.Session, task *api.TaskInfo) (fwk.CycleState, map[string]*api.NodeInfo, error) {
	state := ssn.GetCycleState(task.UID).Clone()
	copies := make(map[string]*api.NodeInfo)
	nodeFor := func(name string) *api.NodeInfo {
		if copies[name] == nil && ssn.Nodes[name] != nil {
			copies[name] = ssn.Nodes[name].Clone()
		}
		return copies[name]
	}
	for _, victim := range g.victims {
		node := nodeFor(victim.NodeName)
		if node == nil || node.Tasks[api.PodKey(victim.Pod)] == nil {
			return nil, nil, fmt.Errorf("missing victim %s on %s", victim.UID, victim.NodeName)
		}
		removed := victim.Clone()
		removed.Pod = victim.Pod.DeepCopy()
		if err := ssn.SimulateRemoveTaskFn(ctx, state, task, removed, node); err != nil {
			return nil, nil, err
		}
		node.RemoveTask(removed)
	}
	for _, placed := range g.placed {
		node := nodeFor(placed.NodeName)
		if node == nil {
			return nil, nil, fmt.Errorf("missing placement node %s", placed.NodeName)
		}
		added := placed.Clone()
		added.Pod = placed.Pod.DeepCopy()
		// Account for concrete devices as well as scalar capacity on the copy.
		if added.Resreq.LessEqual(node.Idle, api.Zero) {
			added.Status = api.Allocated
		}
		if err := ssn.SimulateAddTaskFn(ctx, state, task, added, node); err != nil {
			return nil, nil, err
		}
		if err := node.AddTask(added); err != nil {
			return nil, nil, err
		}
	}
	return state, copies, nil
}

func simulatePredicate(ctx context.Context, ssn *framework.Session, state fwk.CycleState, task *api.TaskInfo, node *api.NodeInfo) error {
	if ok, resources := task.InitResreq.LessEqualWithResourcesName(node.FutureIdle(), api.Zero); !ok {
		return api.NewFitErrWithStatus(task, node, &api.Status{Code: api.Unschedulable, Reason: api.WrapInsufficientResourceReason(resources)})
	}
	return ssn.SimulatePredicateFn(ctx, state, task, node)
}

// intersectNodesByName returns nodes from primary whose names appear in filter (legacy reclaim/preempt
// intersect global schedulable nodes with a domain-specific list). When filter is empty, returns primary
// (e.g. session has no NodeList yet or FilterOut returned no restriction).
func intersectNodesByName(primary, filter []*api.NodeInfo) []*api.NodeInfo {
	if len(primary) == 0 {
		return nil
	}
	if len(filter) == 0 {
		return slices.Clone(primary)
	}
	allow := make(map[string]struct{}, len(filter))
	for _, n := range filter {
		if n != nil {
			allow[n.Name] = struct{}{}
		}
	}
	out := make([]*api.NodeInfo, 0, len(primary))
	for _, n := range primary {
		if n != nil {
			if _, ok := allow[n.Name]; ok {
				out = append(out, n)
			}
		}
	}
	return out
}

// prioritizeNodesForSimulate mirrors allocate.prioritizeNodes (idle / future-idle gradients and soft sharding).
func prioritizeNodesForSimulate(ssn *framework.Session, task *api.TaskInfo, predicateNodes []*api.NodeInfo) *api.NodeInfo {
	shardingMode := options.ServerOpts.ShardingMode
	var idleCandidateNodes []*api.NodeInfo
	var futureIdleCandidateNodes []*api.NodeInfo
	var idleCandidateNodesInOtherShards []*api.NodeInfo
	var futureIdleCandidateNodesInOtherShards []*api.NodeInfo
	for _, n := range predicateNodes {
		if task.InitResreq.LessEqual(n.Idle, api.Zero) {
			if shardingMode == commonutil.SoftShardingMode && !ssn.NodesInShard.Has(n.Name) {
				idleCandidateNodesInOtherShards = append(idleCandidateNodesInOtherShards, n)
			} else {
				idleCandidateNodes = append(idleCandidateNodes, n)
			}
		} else if task.InitResreq.LessEqual(n.FutureIdle(), api.Zero) {
			if shardingMode == commonutil.SoftShardingMode && !ssn.NodesInShard.Has(n.Name) {
				futureIdleCandidateNodesInOtherShards = append(futureIdleCandidateNodesInOtherShards, n)
			} else {
				futureIdleCandidateNodes = append(futureIdleCandidateNodes, n)
			}
		}
	}
	candidateNodes := [][]*api.NodeInfo{
		idleCandidateNodes,
		idleCandidateNodesInOtherShards,
		futureIdleCandidateNodes,
		futureIdleCandidateNodesInOtherShards,
	}
	var bestNode *api.NodeInfo
	for _, nodes := range candidateNodes {
		if len(nodes) == 0 {
			continue
		}
		switch {
		case len(nodes) == 1:
			bestNode = nodes[0]
		default:
			nodeScores := util.PrioritizeNodes(task, nodes, ssn.BatchNodeOrderFn, ssn.NodeOrderMapFn, ssn.NodeOrderReduceFn)
			bestNode = ssn.BestNodeFn(task, nodeScores)
			if bestNode == nil {
				bestNode, _ = util.SelectBestNodeAndScore(nodeScores)
			}
		}
		if bestNode != nil {
			break
		}
	}
	return bestNode
}

// CollectPendingTasksForGangEviction returns pending tasks for gang preempt/reclaim (demand + policyTask).
// If JobReady: first worksheet subJob with pending; else: all worksheet pending; nil if none.
func CollectPendingTasksForGangEviction(ssn *framework.Session, job *api.JobInfo) []*api.TaskInfo {
	if ssn == nil || job == nil {
		return nil
	}
	if ssn.JobReady(job) {
		return collectPendingTasksForRunningJob(ssn, job)
	}
	return collectPendingTasksForJobStartup(ssn, job)
}

func collectPendingTasksForJobStartup(ssn *framework.Session, job *api.JobInfo) []*api.TaskInfo {
	ws := organizeEvictionWorksheet(ssn, job)
	if ws.Empty() {
		return nil
	}
	out := make([]*api.TaskInfo, 0)
	q := ws.subJobs.Clone()
	for !q.Empty() {
		sj := q.Pop().(*api.SubJobInfo)
		sjWS := ws.subJobWorksheets[sj.UID]
		if sjWS == nil {
			continue
		}
		tq := sjWS.tasks.Clone()
		for !tq.Empty() {
			out = append(out, tq.Pop().(*api.TaskInfo))
		}
	}
	return out
}

func collectPendingTasksForRunningJob(ssn *framework.Session, job *api.JobInfo) []*api.TaskInfo {
	ws := organizeEvictionWorksheet(ssn, job)
	if ws.Empty() {
		return nil
	}
	q := ws.subJobs.Clone()
	for !q.Empty() {
		sj := q.Pop().(*api.SubJobInfo)
		sjWS := ws.subJobWorksheets[sj.UID]
		if sjWS == nil || sjWS.tasks.Empty() {
			continue
		}
		tq := sjWS.tasks.Clone()
		out := make([]*api.TaskInfo, 0, tq.Len())
		for !tq.Empty() {
			out = append(out, tq.Pop().(*api.TaskInfo))
		}
		return out
	}
	return nil
}
