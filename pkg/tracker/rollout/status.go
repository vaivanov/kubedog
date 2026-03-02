package rollout

import (
	"fmt"
	"strings"

	"github.com/argoproj/argo-rollouts/pkg/apis/rollouts/v1alpha1"

	"github.com/werf/kubedog/pkg/tracker/indicators"
	"github.com/werf/kubedog/pkg/tracker/pod"
)

type RolloutStatus struct {
	StatusGeneration uint64

	Phase        RolloutPhase
	PhaseMessage string

	ReplicasIndicator  *indicators.Int32EqualConditionIndicator
	UpToDateIndicator  *indicators.Int32EqualConditionIndicator
	AvailableIndicator *indicators.Int32EqualConditionIndicator

	CurrentStepIndex       *int32
	TotalSteps             int32
	CurrentStepDescription string

	IsPaused     bool
	PauseReasons []string

	WaitingForMessages []string

	IsReady      bool
	IsFailed     bool
	FailedReason string

	Pods         map[string]pod.PodStatus
	NewPodsNames []string
}

func NewRolloutStatus(object *v1alpha1.Rollout, statusGeneration uint64, isTrackerFailed bool, trackerFailedReason string, podsStatuses map[string]pod.PodStatus, newPodsNames []string) RolloutStatus {
	var totalSteps int32
	if object.Spec.Strategy.Canary != nil {
		totalSteps = int32(len(object.Spec.Strategy.Canary.Steps))
	}

	res := RolloutStatus{
		StatusGeneration: statusGeneration,
		Phase:            RolloutPhase(object.Status.Phase),
		PhaseMessage:     object.Status.Message,
		Pods:             make(map[string]pod.PodStatus),
		NewPodsNames:     newPodsNames,
		TotalSteps:       totalSteps,
	}

	if object.Status.CurrentStepIndex != nil {
		res.CurrentStepIndex = object.Status.CurrentStepIndex
	}

processingPodsStatuses:
	for k, v := range podsStatuses {
		res.Pods[k] = v

		for _, newPodName := range newPodsNames {
			if newPodName == k {
				if v.StatusIndicator != nil {
					v.StatusIndicator.TargetValue = "Running"
				}
				continue processingPodsStatuses
			}
		}

		if v.StatusIndicator != nil {
			v.StatusIndicator.TargetValue = ""
		}
	}

	res.IsReady = false

	if object.Spec.Replicas != nil {
		targetReplicas := *object.Spec.Replicas

		res.ReplicasIndicator = &indicators.Int32EqualConditionIndicator{
			Value:       object.Status.Replicas,
			TargetValue: targetReplicas,
		}
		res.UpToDateIndicator = &indicators.Int32EqualConditionIndicator{
			Value:       object.Status.UpdatedReplicas,
			TargetValue: targetReplicas,
		}
		res.AvailableIndicator = &indicators.Int32EqualConditionIndicator{
			Value:       object.Status.AvailableReplicas,
			TargetValue: targetReplicas,
		}
	}

	phase := RolloutPhase(object.Status.Phase)

	switch phase {
	case RolloutPhaseHealthy:
		res.IsReady = true
		if object.Spec.Replicas != nil {
			target := *object.Spec.Replicas
			if object.Status.UpdatedReplicas != target || object.Status.AvailableReplicas != target || object.Status.Replicas != target {
				res.IsReady = false
			}
		}

	case RolloutPhaseDegraded:
		res.IsFailed = true
		res.FailedReason = degradedReason(object)

	case RolloutPhasePaused:
		res.IsPaused = true
		for _, pc := range object.Status.PauseConditions {
			res.PauseReasons = append(res.PauseReasons, string(pc.Reason))
		}
		if len(res.PauseReasons) > 0 {
			res.WaitingForMessages = append(res.WaitingForMessages, fmt.Sprintf("paused: %s", strings.Join(res.PauseReasons, ", ")))
		} else {
			res.WaitingForMessages = append(res.WaitingForMessages, "paused")
		}

	case RolloutPhaseProgressing:
		res.CurrentStepDescription = currentStepDescription(object)
		if res.CurrentStepDescription != "" {
			res.WaitingForMessages = append(res.WaitingForMessages, res.CurrentStepDescription)
		}
		if object.Spec.Replicas != nil {
			target := *object.Spec.Replicas
			if object.Status.UpdatedReplicas != target {
				res.WaitingForMessages = append(res.WaitingForMessages, fmt.Sprintf("up-to-date %d->%d", object.Status.UpdatedReplicas, target))
			}
			if object.Status.AvailableReplicas != target {
				res.WaitingForMessages = append(res.WaitingForMessages, fmt.Sprintf("available %d->%d", object.Status.AvailableReplicas, target))
			}
		}

	default:
		if object.Status.Phase != "" {
			res.WaitingForMessages = append(res.WaitingForMessages, fmt.Sprintf("phase: %s", object.Status.Phase))
		}
	}

	if !res.IsReady && !res.IsFailed {
		res.IsFailed = isTrackerFailed
		res.FailedReason = trackerFailedReason
	}

	return res
}

func degradedReason(object *v1alpha1.Rollout) string {
	if object.Status.Message != "" {
		return object.Status.Message
	}
	for _, c := range object.Status.Conditions {
		if string(c.Type) == "Progressing" && string(c.Status) == "False" {
			return c.Message
		}
	}
	return "rollout degraded"
}

func currentStepDescription(object *v1alpha1.Rollout) string {
	if object.Status.CurrentStepIndex == nil {
		return ""
	}
	if object.Spec.Strategy.Canary == nil {
		return ""
	}

	idx := int(*object.Status.CurrentStepIndex)
	steps := object.Spec.Strategy.Canary.Steps
	total := len(steps)
	if total == 0 {
		return ""
	}
	if idx >= total {
		return fmt.Sprintf("step %d/%d", idx, total)
	}

	step := steps[idx]
	var desc string
	switch {
	case step.SetWeight != nil:
		desc = fmt.Sprintf("setWeight: %d%%", *step.SetWeight)
	case step.Pause != nil:
		if step.Pause.Duration != nil {
			desc = fmt.Sprintf("pause: %s", step.Pause.Duration.String())
		} else {
			desc = "pause"
		}
	case step.Analysis != nil:
		var names []string
		for _, t := range step.Analysis.Templates {
			names = append(names, t.TemplateName)
		}
		desc = fmt.Sprintf("analysis: %s", strings.Join(names, ","))
	default:
		desc = "unknown"
	}

	return fmt.Sprintf("step %d/%d (%s)", idx+1, total, desc)
}
