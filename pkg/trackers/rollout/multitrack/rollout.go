package multitrack

import (
	"fmt"

	"k8s.io/client-go/kubernetes"

	"github.com/werf/kubedog/pkg/tracker/replicaset"
	"github.com/werf/kubedog/pkg/tracker/rollout"
)

func (mt *multitracker) TrackRollout(kube kubernetes.Interface, spec MultitrackSpec, opts MultitrackOptions) error {
	feed := rollout.NewFeed()

	feed.OnAdded(func(isReady bool) error {
		mt.mux.Lock()
		defer mt.mux.Unlock()

		mt.RolloutsStatuses[spec.ResourceName] = feed.GetStatus()

		return mt.rolloutAdded(spec, feed, isReady)
	})
	feed.OnReady(func() error {
		mt.mux.Lock()
		defer mt.mux.Unlock()

		mt.RolloutsStatuses[spec.ResourceName] = feed.GetStatus()

		return mt.rolloutReady(spec, feed)
	})
	feed.OnFailed(func(reason string) error {
		mt.mux.Lock()
		defer mt.mux.Unlock()

		mt.RolloutsStatuses[spec.ResourceName] = feed.GetStatus()

		return mt.rolloutFailed(spec, feed, reason)
	})
	feed.OnEventMsg(func(msg string) error {
		mt.mux.Lock()
		defer mt.mux.Unlock()

		mt.RolloutsStatuses[spec.ResourceName] = feed.GetStatus()

		return mt.rolloutEventMsg(spec, feed, msg)
	})
	feed.OnAddedReplicaSet(func(rs replicaset.ReplicaSet) error {
		mt.mux.Lock()
		defer mt.mux.Unlock()

		mt.RolloutsStatuses[spec.ResourceName] = feed.GetStatus()

		return mt.rolloutAddedReplicaSet(spec, feed, rs)
	})
	feed.OnAddedPod(func(pod replicaset.ReplicaSetPod) error {
		mt.mux.Lock()
		defer mt.mux.Unlock()

		mt.RolloutsStatuses[spec.ResourceName] = feed.GetStatus()

		return mt.rolloutAddedPod(spec, feed, pod)
	})
	feed.OnPodError(func(podError replicaset.ReplicaSetPodError) error {
		mt.mux.Lock()
		defer mt.mux.Unlock()

		mt.RolloutsStatuses[spec.ResourceName] = feed.GetStatus()

		return mt.rolloutPodError(spec, feed, podError)
	})
	feed.OnPodLogChunk(func(chunk *replicaset.ReplicaSetPodLogChunk) error {
		mt.mux.Lock()
		defer mt.mux.Unlock()

		mt.RolloutsStatuses[spec.ResourceName] = feed.GetStatus()

		return mt.rolloutPodLogChunk(spec, feed, chunk)
	})
	feed.OnStatus(func(status rollout.RolloutStatus) error {
		mt.mux.Lock()
		defer mt.mux.Unlock()

		mt.RolloutsStatuses[spec.ResourceName] = status

		if spec.StopOnPause && status.IsPaused {
			mt.displayResourceTrackerMessageF("rollout", spec.ResourceName, spec.ShowServiceMessages, "is PAUSED, stopping tracking")
			return mt.handleResourceReadyCondition(mt.TrackingRollouts, spec)
		}

		return nil
	})

	return feed.Track(spec.ResourceName, spec.Namespace, kube, opts.Options)
}

func (mt *multitracker) rolloutAdded(spec MultitrackSpec, feed rollout.Feed, isReady bool) error {
	if isReady {
		mt.displayResourceTrackerMessageF("rollout", spec.ResourceName, spec.ShowServiceMessages, "appears to be READY")

		return mt.handleResourceReadyCondition(mt.TrackingRollouts, spec)
	}

	status := mt.RolloutsStatuses[spec.ResourceName]
	if spec.StopOnPause && status.IsPaused {
		mt.displayResourceTrackerMessageF("rollout", spec.ResourceName, spec.ShowServiceMessages, "is PAUSED, stopping tracking")
		return mt.handleResourceReadyCondition(mt.TrackingRollouts, spec)
	}

	mt.displayResourceTrackerMessageF("rollout", spec.ResourceName, spec.ShowServiceMessages, "added")

	return nil
}

func (mt *multitracker) rolloutReady(spec MultitrackSpec, feed rollout.Feed) error {
	mt.displayResourceTrackerMessageF("rollout", spec.ResourceName, spec.ShowServiceMessages, "become READY")

	return mt.handleResourceReadyCondition(mt.TrackingRollouts, spec)
}

func (mt *multitracker) rolloutFailed(spec MultitrackSpec, feed rollout.Feed, reason string) error {
	mt.displayResourceErrorF("rollout", spec.ResourceName, "%s", reason)

	return mt.handleResourceFailure(mt.TrackingRollouts, "rollout", spec, reason)
}

func (mt *multitracker) rolloutEventMsg(spec MultitrackSpec, feed rollout.Feed, msg string) error {
	mt.displayResourceEventF("rollout", spec.ResourceName, spec.ShowServiceMessages, "%s", msg)
	return nil
}

func (mt *multitracker) rolloutAddedReplicaSet(spec MultitrackSpec, feed rollout.Feed, rs replicaset.ReplicaSet) error {
	if !rs.IsNew {
		return nil
	}

	mt.displayResourceTrackerMessageF("rollout", spec.ResourceName, spec.ShowServiceMessages, "rs/%s added", rs.Name)

	return nil
}

func (mt *multitracker) rolloutAddedPod(spec MultitrackSpec, feed rollout.Feed, pod replicaset.ReplicaSetPod) error {
	if !pod.ReplicaSet.IsNew {
		return nil
	}

	mt.displayResourceTrackerMessageF("rollout", spec.ResourceName, spec.ShowServiceMessages, "po/%s added", pod.Name)

	return nil
}

func (mt *multitracker) rolloutPodError(spec MultitrackSpec, feed rollout.Feed, podError replicaset.ReplicaSetPodError) error {
	if !podError.ReplicaSet.IsNew {
		return nil
	}

	reason := fmt.Sprintf("po/%s container/%s: %s", podError.PodName, podError.ContainerName, podError.Message)

	mt.displayResourceErrorF("rollout", spec.ResourceName, "%s", reason)

	return mt.handleResourceFailure(mt.TrackingRollouts, "rollout", spec, reason)
}

func (mt *multitracker) rolloutPodLogChunk(spec MultitrackSpec, feed rollout.Feed, chunk *replicaset.ReplicaSetPodLogChunk) error {
	if !chunk.ReplicaSet.IsNew {
		return nil
	}

	status := mt.RolloutsStatuses[spec.ResourceName]
	if podStatus, hasKey := status.Pods[chunk.PodName]; hasKey {
		if podStatus.IsReady {
			return nil
		}
	}

	mt.displayResourceLogChunk("rollout", spec, podContainerLogChunkHeader(chunk.PodName, chunk.ContainerLogChunk), chunk.ContainerLogChunk)

	return nil
}
