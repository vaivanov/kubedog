package rollout

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/argoproj/argo-rollouts/pkg/apis/rollouts/v1alpha1"
	argoproj "github.com/argoproj/argo-rollouts/pkg/client/clientset/versioned"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	watchtools "k8s.io/client-go/tools/watch"

	"github.com/werf/kubedog/pkg/kube"
	"github.com/werf/kubedog/pkg/tracker"
	"github.com/werf/kubedog/pkg/tracker/debug"
	"github.com/werf/kubedog/pkg/tracker/event"
	"github.com/werf/kubedog/pkg/tracker/pod"
	"github.com/werf/kubedog/pkg/tracker/replicaset"
	"github.com/werf/kubedog/pkg/utils"
)

type ReplicaSetAddedReport struct {
	ReplicaSet    replicaset.ReplicaSet
	RolloutStatus RolloutStatus
}

type PodAddedReport struct {
	ReplicaSetPod replicaset.ReplicaSetPod
	RolloutStatus RolloutStatus
}

type PodErrorReport struct {
	ReplicaSetPodError replicaset.ReplicaSetPodError
	RolloutStatus      RolloutStatus
}

type Tracker struct {
	tracker.Tracker

	State             tracker.TrackerState
	Conditions        []string
	NewReplicaSetName string

	knownReplicaSets map[string]*appsv1.ReplicaSet
	lastObject       *v1alpha1.Rollout
	failedReason     string
	podStatuses      map[string]pod.PodStatus
	rsNameByPod      map[string]string

	ignoreReadinessProbeFailsByContainerName map[string]time.Duration

	TrackedPodsNames []string

	Added  chan RolloutStatus
	Ready  chan RolloutStatus
	Failed chan RolloutStatus
	Status chan RolloutStatus

	EventMsg        chan string
	AddedReplicaSet chan ReplicaSetAddedReport
	AddedPod        chan PodAddedReport
	PodLogChunk     chan *replicaset.ReplicaSetPodLogChunk
	PodError        chan PodErrorReport

	resourceAdded      chan *v1alpha1.Rollout
	resourceModified   chan *v1alpha1.Rollout
	resourceDeleted    chan *v1alpha1.Rollout
	resourceFailed     chan interface{}
	replicaSetAdded    chan *appsv1.ReplicaSet
	replicaSetModified chan *appsv1.ReplicaSet
	replicaSetDeleted  chan *appsv1.ReplicaSet
	errors             chan error

	podAddedRelay           chan *corev1.Pod
	podStatusesRelay        chan map[string]pod.PodStatus
	podLogChunksRelay       chan map[string]*pod.ContainerLogChunk
	podContainerErrorsRelay chan map[string]pod.ContainerErrorReport
	donePodsRelay           chan map[string]pod.PodStatus
}

func NewTracker(name, namespace string, kube kubernetes.Interface, opts tracker.Options) *Tracker {
	return &Tracker{
		Tracker: tracker.Tracker{
			Kube:             kube,
			Namespace:        namespace,
			FullResourceName: fmt.Sprintf("rollout/%s", name),
			ResourceName:     name,
			LogsFromTime:     opts.LogsFromTime,
		},

		Added:  make(chan RolloutStatus, 1),
		Ready:  make(chan RolloutStatus),
		Failed: make(chan RolloutStatus),
		Status: make(chan RolloutStatus, 100),

		EventMsg:        make(chan string, 1),
		AddedReplicaSet: make(chan ReplicaSetAddedReport, 10),
		AddedPod:        make(chan PodAddedReport, 10),
		PodLogChunk:     make(chan *replicaset.ReplicaSetPodLogChunk, 1000),
		PodError:        make(chan PodErrorReport),

		knownReplicaSets: make(map[string]*appsv1.ReplicaSet),
		podStatuses:      make(map[string]pod.PodStatus),
		rsNameByPod:      make(map[string]string),

		ignoreReadinessProbeFailsByContainerName: opts.IgnoreReadinessProbeFailsByContainerName,

		errors:             make(chan error, 1),
		resourceAdded:      make(chan *v1alpha1.Rollout, 1),
		resourceModified:   make(chan *v1alpha1.Rollout, 1),
		resourceDeleted:    make(chan *v1alpha1.Rollout, 1),
		resourceFailed:     make(chan interface{}, 1),
		replicaSetAdded:    make(chan *appsv1.ReplicaSet, 1),
		replicaSetModified: make(chan *appsv1.ReplicaSet, 1),
		replicaSetDeleted:  make(chan *appsv1.ReplicaSet, 1),

		podAddedRelay:           make(chan *corev1.Pod, 1),
		podStatusesRelay:        make(chan map[string]pod.PodStatus, 10),
		podLogChunksRelay:       make(chan map[string]*pod.ContainerLogChunk, 10),
		podContainerErrorsRelay: make(chan map[string]pod.ContainerErrorReport, 10),
		donePodsRelay:           make(chan map[string]pod.PodStatus, 10),
	}
}

func (d *Tracker) Track(ctx context.Context) (err error) {
	d.runRolloutInformer(ctx)

	for {
		select {
		case object := <-d.resourceAdded:
			if err := d.handleRolloutState(ctx, object); err != nil {
				return err
			}
		case object := <-d.resourceModified:
			if err := d.handleRolloutState(ctx, object); err != nil {
				return err
			}
		case <-d.resourceDeleted:
			d.State = tracker.ResourceDeleted
			d.lastObject = nil
			d.knownReplicaSets = make(map[string]*appsv1.ReplicaSet)
			d.podStatuses = make(map[string]pod.PodStatus)
			d.rsNameByPod = make(map[string]string)
			d.TrackedPodsNames = nil
			d.Status <- RolloutStatus{}

		case failure := <-d.resourceFailed:
			switch failure := failure.(type) {
			case string:
				d.State = tracker.ResourceFailed
				d.failedReason = failure

				var status RolloutStatus
				if d.lastObject != nil {
					d.StatusGeneration++
					newPodsNames := d.getNewPodsNames()
					status = NewRolloutStatus(d.lastObject, d.StatusGeneration, d.State == tracker.ResourceFailed, d.failedReason, d.podStatuses, newPodsNames)
				} else {
					status = RolloutStatus{IsFailed: true, FailedReason: failure}
				}
				d.Failed <- status
			default:
				panic(fmt.Errorf("unexpected type %T", failure))
			}

		case rs := <-d.replicaSetAdded:
			d.knownReplicaSets[rs.Name] = rs

			if d.lastObject != nil {
				rsNew := d.isReplicaSetNew(rs.Name)
				if len(d.knownReplicaSets) == 0 {
					rsNew = true
				}

				d.StatusGeneration++
				newPodsNames := d.getNewPodsNames()
				status := NewRolloutStatus(d.lastObject, d.StatusGeneration, d.State == tracker.ResourceFailed, d.failedReason, d.podStatuses, newPodsNames)

				d.AddedReplicaSet <- ReplicaSetAddedReport{
					ReplicaSet: replicaset.ReplicaSet{
						Name:  rs.Name,
						IsNew: rsNew,
					},
					RolloutStatus: status,
				}
			}

		case rs := <-d.replicaSetModified:
			d.knownReplicaSets[rs.Name] = rs

		case rs := <-d.replicaSetDeleted:
			delete(d.knownReplicaSets, rs.Name)

		case p := <-d.podAddedRelay:
			rsName := utils.GetPodReplicaSetName(p)
			d.rsNameByPod[p.Name] = rsName

			if d.lastObject != nil {
				d.StatusGeneration++
				newPodsNames := d.getNewPodsNames()
				rsNew := d.isReplicaSetNew(rsName)
				if len(d.knownReplicaSets) == 0 {
					rsNew = true
				}
				status := NewRolloutStatus(d.lastObject, d.StatusGeneration, d.State == tracker.ResourceFailed, d.failedReason, d.podStatuses, newPodsNames)

				d.AddedPod <- PodAddedReport{
					ReplicaSetPod: replicaset.ReplicaSetPod{
						Name: p.Name,
						ReplicaSet: replicaset.ReplicaSet{
							Name:  rsName,
							IsNew: rsNew,
						},
					},
					RolloutStatus: status,
				}
			}

			if err := d.runPodTracker(ctx, p.Name, rsName); err != nil {
				return err
			}

		case donePods := <-d.donePodsRelay:
			var trackedPodsNames []string

		trackedPodsIteration:
			for _, name := range d.TrackedPodsNames {
				for donePodName, status := range donePods {
					if name == donePodName {
						if _, hasKey := d.podStatuses[name]; hasKey {
							d.podStatuses[name] = status
						}
						continue trackedPodsIteration
					}
				}

				trackedPodsNames = append(trackedPodsNames, name)
			}
			d.TrackedPodsNames = trackedPodsNames

			if d.lastObject != nil {
				if err := d.handleRolloutState(ctx, d.lastObject); err != nil {
					return err
				}
			}

		case podStatuses := <-d.podStatusesRelay:
			for podName, podStatus := range podStatuses {
				d.podStatuses[podName] = podStatus
			}
			if d.lastObject != nil {
				if err := d.handleRolloutState(ctx, d.lastObject); err != nil {
					return err
				}
			}

		case podLogChunks := <-d.podLogChunksRelay:
			for podName, chunk := range podLogChunks {
				if d.lastObject != nil {
					rsName, hasKey := d.rsNameByPod[podName]
					if !hasKey {
						continue
					}

					rsNew := d.isReplicaSetNew(rsName)
					if len(d.knownReplicaSets) == 0 {
						rsNew = true
					}

					rsChunk := &replicaset.ReplicaSetPodLogChunk{
						PodLogChunk: &pod.PodLogChunk{
							ContainerLogChunk: chunk,
							PodName:           podName,
						},
						ReplicaSet: replicaset.ReplicaSet{
							Name:  rsName,
							IsNew: rsNew,
						},
					}
					d.PodLogChunk <- rsChunk
				}
			}

		case podContainerErrors := <-d.podContainerErrorsRelay:
			for podName, containerError := range podContainerErrors {
				d.podStatuses[podName] = containerError.PodStatus
			}
			if d.lastObject != nil {
				d.StatusGeneration++
				newPodsNames := d.getNewPodsNames()
				status := NewRolloutStatus(d.lastObject, d.StatusGeneration, d.State == tracker.ResourceFailed, d.failedReason, d.podStatuses, newPodsNames)

				for podName, containerError := range podContainerErrors {
					rsName, hasKey := d.rsNameByPod[podName]
					if !hasKey {
						continue
					}

					rsNew := d.isReplicaSetNew(rsName)
					if len(d.knownReplicaSets) == 0 {
						rsNew = true
					}

					d.PodError <- PodErrorReport{
						ReplicaSetPodError: replicaset.ReplicaSetPodError{
							PodError: pod.PodError{
								ContainerError: containerError.ContainerError,
								PodName:        podName,
							},
							ReplicaSet: replicaset.ReplicaSet{
								Name:  rsName,
								IsNew: rsNew,
							},
						},
						RolloutStatus: status,
					}
				}
			}

		case <-ctx.Done():
			if debug.Debug() {
				fmt.Printf("Rollout `%s` tracker context canceled: %s\n", d.ResourceName, context.Cause(ctx))
			}

			return context.Cause(ctx)
		case err := <-d.errors:
			return err
		}
	}
}

// isReplicaSetNew checks if a ReplicaSet belongs to the current rollout revision
// by comparing its rollouts-pod-template-hash label with the rollout's currentPodHash.
func (d *Tracker) isReplicaSetNew(rsName string) bool {
	if d.lastObject == nil || d.lastObject.Status.CurrentPodHash == "" {
		return false
	}

	rs, ok := d.knownReplicaSets[rsName]
	if !ok {
		return false
	}

	hash := rs.Labels["rollouts-pod-template-hash"]
	return hash != "" && hash == d.lastObject.Status.CurrentPodHash
}

func (d *Tracker) getNewPodsNames() []string {
	var res []string

	for podName := range d.podStatuses {
		if rsName, hasKey := d.rsNameByPod[podName]; hasKey {
			if d.lastObject != nil {
				rsNew := d.isReplicaSetNew(rsName)
				if len(d.knownReplicaSets) == 0 {
					rsNew = true
				}
				if rsNew {
					res = append(res, podName)
				}
			}
		}
	}

	return res
}

func (d *Tracker) runRolloutInformer(ctx context.Context) {

	config, err := kube.GetKubeConfig(kube.KubeConfigOptions{})
	if err != nil {
		fmt.Print(err)
	}

	client, err := argoproj.NewForConfig(config.Config)
	if err != nil {
		fmt.Print(err)
	}

	tweakListOptions := func(options metav1.ListOptions) metav1.ListOptions {
		options.FieldSelector = fields.OneTermEqualSelector("metadata.name", d.ResourceName).String()
		return options
	}

	lw := &cache.ListWatch{
		ListFunc: func(options metav1.ListOptions) (runtime.Object, error) {
			return client.ArgoprojV1alpha1().Rollouts(d.Namespace).List(ctx, tweakListOptions(options))
		},
		WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
			return client.ArgoprojV1alpha1().Rollouts(d.Namespace).Watch(ctx, tweakListOptions(options))
		},
	}

	go func() {
		_, err := watchtools.UntilWithSync(ctx,
			lw,
			&v1alpha1.Rollout{},
			nil,
			func(e watch.Event) (bool, error) {
				if debug.Debug() {
					fmt.Printf("    rollout/%s event: %#v\n", d.ResourceName, e.Type)
				}

				var object *v1alpha1.Rollout

				if e.Type != watch.Error {
					var ok bool
					object, ok = e.Object.(*v1alpha1.Rollout)
					if !ok {
						return true, fmt.Errorf("expected %s to be a *v1alpha1.Rollout, got %T", d.ResourceName, e.Object)
					}
				}
				switch e.Type {
				case watch.Added:
					d.resourceAdded <- object
				case watch.Modified:
					d.resourceModified <- object
				case watch.Deleted:
					d.resourceDeleted <- nil
				}

				return false, nil
			},
		)

		if err := tracker.AdaptInformerError(err); err != nil {
			d.errors <- err
		}

		if debug.Debug() {
			fmt.Printf("      rollout/%s informer DONE\n", d.ResourceName)
		}
	}()
}

func (d *Tracker) runReplicaSetsInformer(ctx context.Context, object *v1alpha1.Rollout) {
	controller := &rolloutControllerMetadata{object: object}
	rsInformer := replicaset.NewReplicaSetInformer(&d.Tracker, controller)
	rsInformer.WithChannels(d.replicaSetAdded, d.replicaSetModified, d.replicaSetDeleted, d.errors)
	rsInformer.Run(ctx)
}

func (d *Tracker) runPodsInformer(ctx context.Context, object *v1alpha1.Rollout) {
	controller := &rolloutControllerMetadata{object: object}
	podsInformer := pod.NewPodsInformer(&d.Tracker, controller)
	podsInformer.WithChannels(d.podAddedRelay, d.errors)
	podsInformer.Run(ctx)
}

func (d *Tracker) runPodTracker(_ctx context.Context, podName, rsName string) error {
	errorChan := make(chan error, 1)
	doneChan := make(chan struct{})

	newCtx, cancelPodCtx := context.WithCancelCause(_ctx)
	podTracker := pod.NewTracker(podName, d.Namespace, d.Kube, pod.Options{
		IgnoreReadinessProbeFailsByContainerName: d.ignoreReadinessProbeFailsByContainerName,
	})
	if !d.LogsFromTime.IsZero() {
		podTracker.LogsFromTime = d.LogsFromTime
	}
	d.TrackedPodsNames = append(d.TrackedPodsNames, podName)

	go func() {
		err := podTracker.Start(newCtx)
		if err != nil {
			errorChan <- err
		} else {
			doneChan <- struct{}{}
		}
	}()

	go func() {
		for {
			select {
			case status := <-podTracker.Added:
				d.podStatusesRelay <- map[string]pod.PodStatus{podTracker.ResourceName: status}
			case status := <-podTracker.Succeeded:
				d.podStatusesRelay <- map[string]pod.PodStatus{podTracker.ResourceName: status}
				cancelPodCtx(fmt.Errorf("context canceled: got succeeded event for %q", podTracker.FullResourceName))
			case status := <-podTracker.Deleted:
				d.podStatusesRelay <- map[string]pod.PodStatus{podTracker.ResourceName: status}
				cancelPodCtx(fmt.Errorf("context canceled: got deleted event for %q", podTracker.FullResourceName))
			case report := <-podTracker.Failed:
				d.podStatusesRelay <- map[string]pod.PodStatus{podTracker.ResourceName: report.PodStatus}
			case status := <-podTracker.Ready:
				d.podStatusesRelay <- map[string]pod.PodStatus{podTracker.ResourceName: status}
			case status := <-podTracker.Status:
				d.podStatusesRelay <- map[string]pod.PodStatus{podTracker.ResourceName: status}

			case msg := <-podTracker.EventMsg:
				d.EventMsg <- fmt.Sprintf("po/%s %s", podTracker.ResourceName, msg)
			case chunk := <-podTracker.ContainerLogChunk:
				d.podLogChunksRelay <- map[string]*pod.ContainerLogChunk{podTracker.ResourceName: chunk}
			case report := <-podTracker.ContainerError:
				d.podContainerErrorsRelay <- map[string]pod.ContainerErrorReport{podTracker.ResourceName: report}

			case err := <-errorChan:
				if debug.Debug() {
					fmt.Printf("received pod %q error chan %v\n", podTracker.ResourceName, err)
				}

				d.errors <- err
				return
			case <-doneChan:
				d.donePodsRelay <- map[string]pod.PodStatus{podTracker.ResourceName: podTracker.LastStatus}
				return
			}
		}
	}()

	return nil
}

func (d *Tracker) handleRolloutState(ctx context.Context, object *v1alpha1.Rollout) error {
	d.lastObject = object
	d.StatusGeneration++

	newPodsNames := d.getNewPodsNames()
	status := NewRolloutStatus(object, d.StatusGeneration, d.State == tracker.ResourceFailed, d.failedReason, d.podStatuses, newPodsNames)

	switch d.State {
	case tracker.Initial:
		d.runReplicaSetsInformer(ctx, object)

		// TODO: If pod events handled before any replicasets found, then during the handling we can't determine whether the pod is for the new or for the old replicaset. Needs some proper solution instead of time.Sleep.
		time.Sleep(1500 * time.Millisecond)

		d.runPodsInformer(ctx, object)

		if os.Getenv("KUBEDOG_DISABLE_EVENTS") != "1" {
			d.runEventsInformer(ctx, object)
		}

		switch {
		case status.IsReady:
			d.State = tracker.ResourceReady
			d.Ready <- status
		case status.IsFailed:
			d.State = tracker.ResourceFailed
			d.Failed <- status
		default:
			d.State = tracker.ResourceAdded
			d.Added <- status
		}
	case tracker.ResourceAdded, tracker.ResourceFailed:
		switch {
		case status.IsReady:
			d.State = tracker.ResourceReady
			d.Ready <- status
		case status.IsFailed:
			d.State = tracker.ResourceFailed
			d.Failed <- status
		default:
			d.Status <- status
		}
	case tracker.ResourceSucceeded:
		d.Status <- status
	case tracker.ResourceDeleted:
		switch {
		case status.IsReady:
			d.State = tracker.ResourceReady
			d.Ready <- status
		case status.IsFailed:
			d.State = tracker.ResourceFailed
			d.Failed <- status
		default:
			d.State = tracker.ResourceAdded
			d.Added <- status
		}
	}

	return nil
}

func (d *Tracker) runEventsInformer(ctx context.Context, resource *v1alpha1.Rollout) {
	eventInformer := event.NewEventInformer(&d.Tracker, resource)
	eventInformer.WithChannels(d.EventMsg, d.resourceFailed, d.errors)
	eventInformer.Run(ctx)
}

// rolloutControllerMetadata implements utils.ControllerMetadata for ArgoRollout objects.
type rolloutControllerMetadata struct {
	object *v1alpha1.Rollout
}

func (r *rolloutControllerMetadata) NewReplicaSetTemplate() corev1.PodTemplateSpec {
	return r.object.Spec.Template
}

func (r *rolloutControllerMetadata) LabelSelector() *metav1.LabelSelector {
	return r.object.Spec.Selector
}

func (r *rolloutControllerMetadata) Namespace() string {
	return r.object.GetNamespace()
}

func (r *rolloutControllerMetadata) Name() string {
	return r.object.GetName()
}

func (r *rolloutControllerMetadata) UID() types.UID {
	return r.object.GetUID()
}
