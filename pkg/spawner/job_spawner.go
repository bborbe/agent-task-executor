// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package spawner

import (
	"context"
	stderrors "errors"
	"maps"
	"strings"
	"time"

	lib "github.com/bborbe/agent"
	"github.com/bborbe/errors"
	k8s "github.com/bborbe/k8s"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"
	"gopkg.in/yaml.v3"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/metrics"
)

// taskIDLabelKey labels a spawned Job with the task UUID so IsJobActive
// can look it up. Must match the selector used in IsJobActive.
const taskIDLabelKey = "agent.benjamin-borbe.de/task-id"

// assigneeLabelKey labels a spawned Job with the agent assignee so
// CountActiveJobs can size concurrency per agent rather than globally.
// Different agents have very different runtimes and resource profiles, so a
// single fleet-wide limit would throttle cheap agents to protect expensive ones.
const assigneeLabelKey = "agent.benjamin-borbe.de/assignee"

// volumeNameAgentData is the Pod volume name for the optional PVC mount.
const volumeNameAgentData = "agent-data"

// volumeNameAgentConfig is the Pod volume name for the optional ConfigMap mount.
const volumeNameAgentConfig = "agent-config"

// LockInfo carries the task-file lock values a Job created under lock mode
// must carry: the pre-computed Job name, the lock identity, the deadline the
// Job may run, and the vault-api check endpoint the Job reports against.
type LockInfo struct {
	JobName         string
	ID              string
	ValidUntil      time.Time
	TakeStatus      string
	TakePhase       string
	CheckURL        string
	SecretName      string
	DeadlineSeconds int64
}

// Lock annotation keys stamped onto a Job created under lock mode. They alias
// the shared constants in pkg so the job watcher reads the same strings.
const (
	LockIDAnnotationKey         = pkg.LockIDAnnotationKey
	LockValidUntilAnnotationKey = pkg.LockValidUntilAnnotationKey
	LockTakeStatusAnnotationKey = pkg.LockTakeStatusAnnotationKey
	LockTakePhaseAnnotationKey  = pkg.LockTakePhaseAnnotationKey
)

// Lock environment variable names stamped onto a Job created under lock mode.
const (
	LockCheckURLEnvKey = "LOCK_CHECK_URL"
	LockIDEnvKey       = "LOCK_ID"
	//nolint:gosec // this is the env var name, not a credential value.
	LockCheckSecretEnvKey = "LOCK_CHECK_SECRET"
	// LockCheckEnabledEnvKey is the per-agent Config env opt-in: only agents
	// whose Config carries LOCK_CHECK_ENABLED=true receive the three lock check
	// variables (and the gateway secret reference). Other agents never see the
	// secret, because it allows writes to the openclaw vault.
	LockCheckEnabledEnvKey = "LOCK_CHECK_ENABLED"
)

// lockCheckSecretDataKey is the data key inside the gateway secret the Job's
// LOCK_CHECK_SECRET secretKeyRef points at.
const lockCheckSecretDataKey = "gateway-secret"

//counterfeiter:generate -o ../../mocks/job_spawner.go --fake-name FakeJobSpawner . JobSpawner

// JobSpawner creates a K8s Job for a task.
type JobSpawner interface {
	// SpawnJob creates a K8s Job for the task and returns the job name.
	// Returns the job name even when the job already exists (idempotent).
	// sessionID is stamped onto the Job as CLAUDE_SESSION_ID so the agent CLI
	// runs under the same id the caller recorded in the task frontmatter.
	// When lock is non-nil the Job is created under lock.JobName with the lock
	// deadline, environment and annotations; nil keeps the claim-ref behaviour.
	SpawnJob(
		ctx context.Context,
		task lib.Task,
		config pkg.AgentConfiguration,
		sessionID string,
		lock *LockInfo,
	) (string, error)
	// IsJobActive returns true if an active (not completed/failed) K8s Job exists
	// for the given task identifier in namespace. Uses the
	// agent.benjamin-borbe.de/task-id label set by SpawnJob.
	IsJobActive(
		ctx context.Context,
		namespace k8s.Namespace,
		taskIdentifier lib.TaskIdentifier,
	) (bool, error)
	// CountActiveJobs returns the number of non-terminal K8s Jobs currently
	// running for the given assignee in namespace. Uses the
	// agent.benjamin-borbe.de/assignee label set by SpawnJob. Jobs spawned before
	// that label existed are not counted, so the cap under-counts during the
	// rollout and never over-counts.
	CountActiveJobs(ctx context.Context, namespace k8s.Namespace, assignee string) (int, error)
	// ListActiveJobs returns the set of task identifiers that currently have an
	// active (not completed/failed) Job for the assignee in namespace, from ONE
	// list call. IsJobActive and CountActiveJobs are both answered from it, so a
	// reconcile pass that evaluates N tasks costs one call per assignee instead
	// of 2N.
	// Added 2026-10-19: the per-task path issued two list calls each, and a pass
	// over ~70 eligible tasks consumed its whole budget in client-go's default
	// 5 QPS rate limiter before reaching the spawn.
	ListActiveJobs(
		ctx context.Context,
		namespace k8s.Namespace,
		assignee string,
	) (map[lib.TaskIdentifier]bool, error)
	// JobExists reports whether a Job with this name still exists in namespace.
	// It answers the question IsJobActive cannot: a Job that finished and was
	// garbage-collected is gone from here, while one another cluster created was
	// never here at all. The spawn guard uses it to tell a live foreign Job from
	// a stale entry in this executor's own store.
	JobExists(ctx context.Context, namespace k8s.Namespace, jobName string) (bool, error)
}

// NewJobSpawner creates a new JobSpawner backed by the K8s batch/v1 API.
// jobTTLSecondsAfterFinished controls how long completed Job pods survive
// before Kubernetes' TTL controller garbage-collects them.
// jobKafkaClientCertSecret and jobKafkaCaCertSecret are the names of K8s secrets
// to mount into spawned Jobs for Kafka mTLS; empty strings mean no cert mounting.
// jobFsGroup is the pod-level fsGroup stamped onto spawned Jobs when cert
// mounting is active (see applyKafkaCertVolumes); 0 disables it.
func NewJobSpawner(
	kubeClient kubernetes.Interface,
	namespace k8s.Namespace,
	kafkaBrokers string,
	branch string,
	topicPrefix string,
	currentDateTimeGetter libtime.CurrentDateTimeGetter,
	jobTTLSecondsAfterFinished int32,
	jobKafkaClientCertSecret string,
	jobKafkaCaCertSecret string,
	jobFsGroup int64,
) JobSpawner {
	return &jobSpawner{
		kubeClient:                 kubeClient,
		namespace:                  namespace,
		kafkaBrokers:               kafkaBrokers,
		branch:                     branch,
		topicPrefix:                topicPrefix,
		currentDateTimeGetter:      currentDateTimeGetter,
		jobTTLSecondsAfterFinished: jobTTLSecondsAfterFinished,
		jobKafkaClientCertSecret:   jobKafkaClientCertSecret,
		jobKafkaCaCertSecret:       jobKafkaCaCertSecret,
		jobFsGroup:                 jobFsGroup,
	}
}

// jobSpawner implements JobSpawner by creating batch/v1 Jobs via the K8s client.
type jobSpawner struct {
	kubeClient                 kubernetes.Interface
	namespace                  k8s.Namespace
	kafkaBrokers               string
	branch                     string
	topicPrefix                string
	currentDateTimeGetter      libtime.CurrentDateTimeGetter
	jobTTLSecondsAfterFinished int32
	jobKafkaClientCertSecret   string
	jobKafkaCaCertSecret       string
	jobFsGroup                 int64
}

func (s *jobSpawner) SpawnJob(
	ctx context.Context,
	task lib.Task,
	config pkg.AgentConfiguration,
	sessionID string,
	lock *LockInfo,
) (string, error) {
	jobNamespace, err := pkg.ResolveJobNamespace(ctx, s.namespace, config.JobNamespace)
	if err != nil {
		return "", err
	}

	assignee := task.Frontmatter.Assignee().String()
	now := s.currentDateTimeGetter.Now()
	jobName := jobNameForSpawn(assignee, task.TaskIdentifier, now, lock)

	envBuilder, err := s.buildJobEnvBuilder(ctx, task, config, sessionID)
	if err != nil {
		return "", err
	}

	containerBuilder := k8s.NewContainerBuilder()
	containerBuilder.SetName(k8s.Name("agent"))
	containerBuilder.SetImage(config.Image)
	containerBuilder.SetEnvBuilder(envBuilder)
	applyCPUMemoryResources(config, containerBuilder)

	podSpecBuilder := k8s.NewPodSpecBuilder()

	if err := applyVolumeMounts(ctx, config, containerBuilder, podSpecBuilder); err != nil {
		return "", err
	}

	containersBuilder := k8s.NewContainersBuilder()
	containersBuilder.SetContainerBuilders([]k8s.HasBuildContainer{containerBuilder})

	podSpecBuilder.SetContainersBuilder(containersBuilder)
	podSpecBuilder.SetRestartPolicy(corev1.RestartPolicyNever)
	podSpecBuilder.SetImagePullSecrets([]string{imagePullSecretName(config)})

	objectMetaBuilder := k8s.NewObjectMetaBuilder()
	objectMetaBuilder.SetName(k8s.Name(jobName))
	objectMetaBuilder.SetNamespace(jobNamespace)

	jobBuilder := k8s.NewJobBuilder()
	jobBuilder.SetObjectMetaBuild(objectMetaBuilder)
	jobBuilder.SetPodSpecBuilder(podSpecBuilder)
	jobBuilder.SetBackoffLimit(0)
	jobBuilder.SetTTLSecondsAfterFinished(s.jobTTLSecondsAfterFinished)
	jobBuilder.SetApp("agent")
	jobBuilder.SetComponent(string(task.TaskIdentifier))

	job, err := jobBuilder.Build(ctx)
	if err != nil {
		return "", errors.Wrapf(ctx, err, "build job for task %s", task.TaskIdentifier)
	}

	applyTaskIDLabel(task.TaskIdentifier, job)
	applyAssigneeLabel(config.Assignee, job)
	applyTaskPhaseAnnotation(taskPhaseString(task.Frontmatter), job)
	applyLockAnnotations(lock, job)
	applyLockCheckEnv(lock, config, job)
	applySecretEnvFrom(config, job)
	applyEphemeralStorage(config, job)
	s.applyKafkaCertVolumes(job)
	applyScheduling(config, job)
	applySpawnDeadline(
		lock,
		config,
		jobName,
		task.TaskIdentifier,
		job,
		s.currentDateTimeGetter.Now().Time(),
	)

	if err := s.createJob(ctx, jobNamespace, job, jobName, task.TaskIdentifier, config.Image); err != nil {
		return "", err
	}
	return jobName, nil
}

// createJob submits the built Job to the resolved namespace. An AlreadyExists
// response is treated as success, keeping the spawn idempotent across
// concurrent callers and retries.
func (s *jobSpawner) createJob(
	ctx context.Context,
	jobNamespace k8s.Namespace,
	job *batchv1.Job,
	jobName string,
	taskID lib.TaskIdentifier,
	image string,
) error {
	_, err := s.kubeClient.BatchV1().
		Jobs(jobNamespace.String()).
		Create(ctx, job, metav1.CreateOptions{})
	if err != nil {
		if k8serrors.IsAlreadyExists(err) {
			glog.V(2).
				Infof("job %s already exists for task %s, treating as success", jobName, taskID)
			return nil
		}
		return errors.Wrapf(ctx, err, "create job %s for task %s failed", jobName, taskID)
	}
	glog.V(2).
		Infof("created job %s for task %s with image %s", jobName, taskID, image)
	return nil
}

func (s *jobSpawner) IsJobActive(
	ctx context.Context,
	namespace k8s.Namespace,
	taskIdentifier lib.TaskIdentifier,
) (bool, error) {
	labelSelector := taskIDLabelKey + "=" + string(taskIdentifier)
	jobs, err := s.kubeClient.BatchV1().Jobs(namespace.String()).List(ctx, metav1.ListOptions{
		LabelSelector: labelSelector,
	})
	if err != nil {
		return false, errors.Wrapf(ctx, err, "list jobs for task %s", taskIdentifier)
	}
	for _, job := range jobs.Items {
		// Terminal conditions first. An activeDeadlineSeconds kill sets the
		// JobFailed condition but leaves .status.failed and .status.active at
		// zero, so the counter checks below never fire for it. Without this the
		// Job reads as active until it is garbage-collected, and every retry
		// spawn in that window is silently skipped as "active job exists" —
		// which wedged 26 github-update-go tasks on 2026-08-10.
		if pkg.IsJobFailed(&job) || pkg.IsJobSucceeded(&job) {
			continue
		}
		if job.Status.Succeeded > 0 {
			continue
		}
		if job.Status.Failed > 0 && job.Status.Active == 0 {
			continue
		}
		return true, nil
	}
	return false, nil
}

// JobExists reports whether the named Job still exists in this namespace.
//
// A Get rather than a list, because the caller already knows the name, and it
// runs only for a task whose frontmatter names a Job this cluster does not
// consider active — a rare, transient state. NotFound is a plain false; any
// other error is returned so the caller can keep suppressing rather than risk
// spawning a duplicate on a failed read.
func (s *jobSpawner) JobExists(
	ctx context.Context,
	namespace k8s.Namespace,
	jobName string,
) (bool, error) {
	if jobName == "" {
		return false, nil
	}
	_, err := s.kubeClient.BatchV1().Jobs(namespace.String()).
		Get(ctx, jobName, metav1.GetOptions{})
	if err == nil {
		return true, nil
	}
	if k8serrors.IsNotFound(err) {
		return false, nil
	}
	return false, errors.Wrapf(ctx, err, "get job %s", jobName)
}

// CountActiveJobs returns how many non-terminal Jobs are running for the assignee.
// Terminal detection matches IsJobActive exactly — conditions first, counters as a
// fallback — so the two cannot disagree about whether a Job has finished.
func (s *jobSpawner) CountActiveJobs(
	ctx context.Context,
	namespace k8s.Namespace,
	assignee string,
) (int, error) {
	if assignee == "" {
		// Not an error: an unlabelled agent simply has nothing to count. Warn
		// loudly though, because reaching here with a cap configured means the
		// cap silently never fires — the exact silent-no-op class of bug this
		// whole change exists to remove.
		glog.Warningf("CountActiveJobs called with empty assignee; concurrency cap cannot apply")
		return 0, nil
	}
	labelSelector := assigneeLabelKey + "=" + assignee
	jobs, err := s.kubeClient.BatchV1().Jobs(namespace.String()).List(ctx, metav1.ListOptions{
		LabelSelector: labelSelector,
	})
	if err != nil {
		return 0, errors.Wrapf(ctx, err, "list jobs for assignee %s", assignee)
	}
	count := 0
	for _, job := range jobs.Items {
		if pkg.IsJobFailed(&job) || pkg.IsJobSucceeded(&job) {
			continue
		}
		if job.Status.Succeeded > 0 {
			continue
		}
		if job.Status.Failed > 0 && job.Status.Active == 0 {
			continue
		}
		count++
	}
	return count, nil
}

// ListActiveJobs returns the task identifiers with an active Job for the
// assignee, from a single list call. One list answers both the concurrency-cap
// count and the per-task active check; the two dedicated methods each issue
// their own list, which is what made a large reconcile pass exceed its budget.
//
// Terminal detection matches IsJobActive and CountActiveJobs exactly —
// conditions first, counters as a fallback — so the three cannot disagree about
// whether a Job has finished.
func (s *jobSpawner) ListActiveJobs(
	ctx context.Context,
	namespace k8s.Namespace,
	assignee string,
) (map[lib.TaskIdentifier]bool, error) {
	active := make(map[lib.TaskIdentifier]bool)
	if assignee == "" {
		// Not an error: an unlabelled agent simply has nothing to count. Warn
		// loudly though, because reaching here with a cap configured means the
		// cap silently never fires.
		glog.Warningf("ListActiveJobs called with empty assignee; concurrency cap cannot apply")
		return active, nil
	}
	labelSelector := assigneeLabelKey + "=" + assignee
	jobs, err := s.kubeClient.BatchV1().Jobs(namespace.String()).List(ctx, metav1.ListOptions{
		LabelSelector: labelSelector,
	})
	if err != nil {
		return nil, errors.Wrapf(ctx, err, "list jobs for assignee %s", assignee)
	}
	for i := range jobs.Items {
		job := &jobs.Items[i]
		if pkg.IsJobFailed(job) || pkg.IsJobSucceeded(job) {
			continue
		}
		if job.Status.Succeeded > 0 {
			continue
		}
		if job.Status.Failed > 0 && job.Status.Active == 0 {
			continue
		}
		taskID := lib.TaskIdentifier(job.Labels[taskIDLabelKey])
		if taskID == "" {
			continue
		}
		active[taskID] = true
	}
	return active, nil
}

// applyVolumeMounts configures the optional PVC and ConfigMap mounts on the
// container and pod spec builders.
//
// Both mounts are collected into a single slice before SetVolumes is called,
// because k8s.PodSpecBuilder exposes only SetVolumes (replace) and no AddVolumes
// (append) — applying the two mounts through separate SetVolumes calls would
// silently drop the first volume for any agent that configures both.
func applyVolumeMounts(
	ctx context.Context,
	config pkg.AgentConfiguration,
	containerBuilder k8s.ContainerBuilder,
	podSpecBuilder k8s.PodSpecBuilder,
) error {
	var volumes []corev1.Volume

	if config.VolumeClaim != "" {
		if config.VolumeMountPath == "" {
			return errors.Errorf(ctx, "VolumeMountPath required when VolumeClaim is set")
		}
		containerBuilder.AddVolumeMounts(corev1.VolumeMount{
			Name:      volumeNameAgentData,
			MountPath: config.VolumeMountPath,
		})
		volumes = append(volumes, corev1.Volume{
			Name: volumeNameAgentData,
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: config.VolumeClaim,
				},
			},
		})
	}

	if config.ConfigMapName != "" {
		if config.ConfigMapMountPath == "" {
			return errors.Errorf(ctx, "ConfigMapMountPath required when ConfigMapName is set")
		}
		containerBuilder.AddVolumeMounts(corev1.VolumeMount{
			Name:      volumeNameAgentConfig,
			MountPath: config.ConfigMapMountPath,
		})
		cmSource := &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{
				Name: config.ConfigMapName,
			},
		}
		// items: ConfigMap keys cannot contain slashes, so delivering nested
		// paths (e.g. .claude/CLAUDE.md) requires explicit key -> path mapping.
		for _, item := range config.ConfigMapItems {
			cmSource.Items = append(cmSource.Items, corev1.KeyToPath{
				Key:  item.Key,
				Path: item.Path,
			})
		}
		volumes = append(volumes, corev1.Volume{
			Name: volumeNameAgentConfig,
			VolumeSource: corev1.VolumeSource{
				ConfigMap: cmSource,
			},
		})
	}

	if len(volumes) == 0 {
		return nil
	}
	podSpecBuilder.SetVolumes(volumes)
	return nil
}

// imagePullSecretName returns the image pull secret name from the config,
// falling back to "docker" when not set.
func imagePullSecretName(config pkg.AgentConfiguration) string {
	if config.ImagePullSecret != "" {
		return config.ImagePullSecret
	}
	return "docker"
}

// applyCPUMemoryResources sets CPU and memory requests/limits on the container builder
// when the corresponding config values are non-empty. Empty values leave builder defaults untouched.
func applyCPUMemoryResources(config pkg.AgentConfiguration, containerBuilder k8s.ContainerBuilder) {
	if config.Resources == nil {
		return
	}
	if v := config.Resources.Requests.CPU; v != "" {
		containerBuilder.SetCpuRequest(v)
	}
	if v := config.Resources.Limits.CPU; v != "" {
		containerBuilder.SetCpuLimit(v)
	}
	if v := config.Resources.Requests.Memory; v != "" {
		containerBuilder.SetMemoryRequest(v)
	}
	if v := config.Resources.Limits.Memory; v != "" {
		containerBuilder.SetMemoryLimit(v)
	}
}

// applySecretEnvFrom appends an envFrom secretRef to the first container of the job
// when config.SecretName is non-empty.
func applySecretEnvFrom(config pkg.AgentConfiguration, job *batchv1.Job) {
	if config.SecretName == "" {
		return
	}
	job.Spec.Template.Spec.Containers[0].EnvFrom = append(
		job.Spec.Template.Spec.Containers[0].EnvFrom,
		corev1.EnvFromSource{
			SecretRef: &corev1.SecretEnvSource{
				LocalObjectReference: corev1.LocalObjectReference{
					Name: config.SecretName,
				},
			},
		},
	)
}

// applyEphemeralStorage sets ephemeral-storage as Requests and/or Limits on the
// first container of the job based on config.Resources.
// Each value is applied independently — empty means "leave unset".
// The bborbe/k8s container builder does not expose setters for ephemeral-storage,
// so we patch the built job directly.
func applyEphemeralStorage(config pkg.AgentConfiguration, job *batchv1.Job) {
	if config.Resources == nil {
		return
	}
	c := &job.Spec.Template.Spec.Containers[0]
	if v := config.Resources.Requests.EphemeralStorage; v != "" {
		if c.Resources.Requests == nil {
			c.Resources.Requests = corev1.ResourceList{}
		}
		c.Resources.Requests[corev1.ResourceEphemeralStorage] = resource.MustParse(v)
	}
	if v := config.Resources.Limits.EphemeralStorage; v != "" {
		if c.Resources.Limits == nil {
			c.Resources.Limits = corev1.ResourceList{}
		}
		c.Resources.Limits[corev1.ResourceEphemeralStorage] = resource.MustParse(v)
	}
}

// applyTaskIDLabel sets the agent.benjamin-borbe.de/task-id label on the Job and its pod template
// so the job informer can look up the owning task by label selector.
func applyTaskIDLabel(taskID lib.TaskIdentifier, job *batchv1.Job) {
	if job.Labels == nil {
		job.Labels = map[string]string{}
	}
	job.Labels[taskIDLabelKey] = string(taskID)
	if job.Spec.Template.Labels == nil {
		job.Spec.Template.Labels = map[string]string{}
	}
	job.Spec.Template.Labels[taskIDLabelKey] = string(taskID)
}

// applyAssigneeLabel sets the agent.benjamin-borbe.de/assignee label on the Job
// and its pod template so CountActiveJobs can size concurrency per agent.
func applyAssigneeLabel(assignee string, job *batchv1.Job) {
	if assignee == "" {
		return
	}
	if job.Labels == nil {
		job.Labels = map[string]string{}
	}
	job.Labels[assigneeLabelKey] = assignee
	if job.Spec.Template.Labels == nil {
		job.Spec.Template.Labels = map[string]string{}
	}
	job.Spec.Template.Labels[assigneeLabelKey] = assignee
}

// jobNameForSpawn returns the Job name: the pre-computed lock name when a lock
// is present, otherwise the name derived from the task and spawn instant.
func jobNameForSpawn(
	assignee string,
	taskID lib.TaskIdentifier,
	now libtime.DateTime,
	lock *LockInfo,
) string {
	if lock != nil {
		return lock.JobName
	}
	return jobNameFromTask(assignee, taskID, now)
}

// applySpawnDeadline stamps the Job deadline: the lock's capped deadline when a
// lock is present, otherwise the effective zombie-timeout deadline.
func applySpawnDeadline(
	lock *LockInfo,
	config pkg.AgentConfiguration,
	jobName string,
	taskID lib.TaskIdentifier,
	job *batchv1.Job,
	now time.Time,
) {
	if lock != nil {
		deadline := lock.DeadlineSeconds
		job.Spec.ActiveDeadlineSeconds = &deadline
		return
	}
	applyActiveDeadlineSeconds(config, jobName, taskID, job, now)
}

// applyTaskPhaseAnnotation stamps the task phase the Job was spawned for.
func applyTaskPhaseAnnotation(phase string, job *batchv1.Job) {
	if phase == "" {
		return
	}
	if job.Annotations == nil {
		job.Annotations = map[string]string{}
	}
	job.Annotations[pkg.TaskPhaseAnnotationKey] = phase
}

// applyLockAnnotations stamps the task-file lock identity, end time and
// take-time state onto the Job so the job watcher can release the lock when
// the Job ends, including after an executor restart.
func applyLockAnnotations(lock *LockInfo, job *batchv1.Job) {
	if lock == nil {
		return
	}
	if job.Annotations == nil {
		job.Annotations = map[string]string{}
	}
	job.Annotations[LockIDAnnotationKey] = lock.ID
	job.Annotations[LockValidUntilAnnotationKey] = lock.ValidUntil.UTC().Format(time.RFC3339)
	job.Annotations[LockTakeStatusAnnotationKey] = lock.TakeStatus
	job.Annotations[LockTakePhaseAnnotationKey] = lock.TakePhase
}

// applyLockCheckEnv appends the lock check endpoint, lock id and optional
// gateway-secret reference to the container env. Only an agent whose Config
// opts in with LOCK_CHECK_ENABLED=true receives them, and the secret reference
// is optional so a missing Secret never blocks the pod. The secret is always a
// secretKeyRef, never a literal value.
func applyLockCheckEnv(lock *LockInfo, config pkg.AgentConfiguration, job *batchv1.Job) {
	if lock == nil || !lockCheckEnabled(config) {
		return
	}
	container := &job.Spec.Template.Spec.Containers[0]
	container.Env = append(container.Env,
		corev1.EnvVar{Name: LockCheckURLEnvKey, Value: lock.CheckURL},
		corev1.EnvVar{Name: LockIDEnvKey, Value: lock.ID},
	)
	if lock.SecretName == "" {
		return
	}
	optional := true
	container.Env = append(container.Env, corev1.EnvVar{
		Name: LockCheckSecretEnvKey,
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: lock.SecretName},
				Key:                  lockCheckSecretDataKey,
				Optional:             &optional,
			},
		},
	})
}

// lockCheckEnabled reports whether the agent's Config opts in to the lock check
// environment. Only agents that understand the variables should receive the
// gateway secret reference.
func lockCheckEnabled(config pkg.AgentConfiguration) bool {
	return strings.EqualFold(strings.TrimSpace(config.Env[LockCheckEnabledEnvKey]), "true")
}

// applyScheduling stamps the config's scheduling constraints — priorityClassName,
// nodeSelector and tolerations — onto the Job PodTemplate. Unset fields leave the
// PodTemplate untouched.
func applyScheduling(config pkg.AgentConfiguration, job *batchv1.Job) {
	podSpec := &job.Spec.Template.Spec
	if config.PriorityClassName != "" {
		podSpec.PriorityClassName = config.PriorityClassName
	}
	if len(config.NodeSelector) > 0 {
		podSpec.NodeSelector = maps.Clone(config.NodeSelector)
	}
	if len(config.Tolerations) > 0 {
		podSpec.Tolerations = append(podSpec.Tolerations, config.Tolerations...)
	}
}

// applyActiveDeadlineSeconds stamps Job.Spec.ActiveDeadlineSeconds from the config's
// effective zombie job timeout so Kubernetes enforces a hard deadline on every spawned Job.
func applyActiveDeadlineSeconds(
	config pkg.AgentConfiguration,
	jobName string,
	taskID lib.TaskIdentifier,
	job *batchv1.Job,
	now time.Time,
) {
	deadline := int64(config.EffectiveRunDeadlineSeconds())
	// A run admitted late in the window must not outlive it. Capping the deadline
	// at the window's remaining time is what makes "stopped at window end" true
	// for the whole run, not only for spawns that arrive after it — the budget
	// alone would let a 05:50 start run two hours into business hours.
	if remaining, ok := pkg.SecondsUntilRunWindowClose(now, config.RunWindow); ok &&
		int64(remaining) < deadline {
		deadline = int64(remaining)
		glog.V(2).Infof(
			"run window closes before the budget; deadline=%d on job %s for task %s",
			deadline, jobName, taskID,
		)
	}
	job.Spec.ActiveDeadlineSeconds = &deadline
	glog.V(2).Infof("set activeDeadlineSeconds=%d on job %s for task %s", deadline, jobName, taskID)
}

// applyKafkaCertVolumes appends three secret volumes (client-cert, client-key, server-cert)
// to the job's pod spec when BOTH jobKafkaClientCertSecret and jobKafkaCaCertSecret are non-empty.
// This implements the Kafka mTLS cert mount contract:
// Each secret volume is mounted at its directory (/client-cert, /client-key,
// /server-cert) and the KeyToPath item path "file" projects the key to the
// file the bborbe/kafka lib reads (/client-cert/file, /client-key/file,
// /server-cert/file). Mounting directly at /client-cert/file would make that
// path a directory containing "file" — matches the executor's own cert mount.
//   - client-cert: secret=<jobKafkaClientCertSecret>, key=user.crt → /client-cert/file
//   - client-key:  secret=<jobKafkaClientCertSecret>, key=user.key → /client-key/file
//   - server-cert: secret=<jobKafkaCaCertSecret>,   key=ca.crt   → /server-cert/file
//
// When either secret name is empty, the method adds nothing — the spawned Job is unchanged,
// supporting plaintext-Kafka deployments.
func (s *jobSpawner) applyKafkaCertVolumes(job *batchv1.Job) {
	if s.jobKafkaClientCertSecret == "" || s.jobKafkaCaCertSecret == "" {
		return
	}
	// The cert files are projected with defaultMode 0440 and owned by root, so a
	// non-root agent image can only read them when the pod fsGroup is added to
	// the container's supplementary groups. Without this, any agent image that
	// runs as a non-root USER crashes on `open /client-cert/file: permission
	// denied` — the first occurrence was the cloud-build-watcher Pattern B Job
	// on octopus dev (2026-09-08), which deliberately runs as USER app to hold
	// CDB basic-auth credentials.
	if s.jobFsGroup != 0 {
		// Only set when absent — never clobber a SecurityContext a future
		// caller may have attached before applyKafkaCertVolumes runs.
		if job.Spec.Template.Spec.SecurityContext == nil {
			job.Spec.Template.Spec.SecurityContext = &corev1.PodSecurityContext{}
		}
		job.Spec.Template.Spec.SecurityContext.FSGroup = &s.jobFsGroup
	}
	mode := int32(0o440) // decimal 288; owner+group read only
	job.Spec.Template.Spec.Volumes = append(job.Spec.Template.Spec.Volumes,
		corev1.Volume{
			Name: "client-cert",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName:  s.jobKafkaClientCertSecret,
					Items:       []corev1.KeyToPath{{Key: "user.crt", Path: "file"}},
					DefaultMode: &mode,
				},
			},
		},
		corev1.Volume{
			Name: "client-key",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName:  s.jobKafkaClientCertSecret,
					Items:       []corev1.KeyToPath{{Key: "user.key", Path: "file"}},
					DefaultMode: &mode,
				},
			},
		},
		corev1.Volume{
			Name: "server-cert",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName:  s.jobKafkaCaCertSecret,
					Items:       []corev1.KeyToPath{{Key: "ca.crt", Path: "file"}},
					DefaultMode: &mode,
				},
			},
		},
	)
	container := &job.Spec.Template.Spec.Containers[0]
	container.VolumeMounts = append(container.VolumeMounts,
		corev1.VolumeMount{Name: "client-cert", MountPath: "/client-cert"},
		corev1.VolumeMount{Name: "client-key", MountPath: "/client-key"},
		corev1.VolumeMount{Name: "server-cert", MountPath: "/server-cert"},
	)
}

// taskPhaseString returns the string value of the task's phase, or "" when absent.
func taskPhaseString(f lib.TaskFrontmatter) string {
	if p := f.Phase(); p != nil {
		return string(*p)
	}
	return ""
}

// taskTypeString returns the string value of the task's task_type, or "" when absent.
func taskTypeString(f lib.TaskFrontmatter) string {
	return f.TaskType().String()
}

// jobNameFromTask returns the K8s Job name for a task: "{assignee}-{taskID8}-{YYYYMMDDHHMMSS}".
// taskID8 is the first 8 chars of the task UUID, included to prevent name collisions
// between concurrent spawns of different tasks sharing the same assignee and second.
// If assignee is empty, "agent" is used as the default prefix.
// The whole name is lowercased because task identifiers may be uppercase UUIDs
// and Kubernetes rejects a metadata.name that is not a lowercase RFC 1123 label
// ([a-z0-9]([-a-z0-9]*[a-z0-9])?). Job names are DNS-compliant
// (<=63 chars, [a-z0-9]([-a-z0-9]*[a-z0-9])?).
// Assignees should be short strings (e.g. "claude", "backtest-agent") so the
// name stays within 63 chars.
func jobNameFromTask(assignee string, taskID lib.TaskIdentifier, now libtime.DateTime) string {
	if assignee == "" {
		assignee = "agent"
	}
	id := string(taskID)
	if len(id) > 8 {
		id = id[:8]
	}
	return strings.ToLower(assignee + "-" + id + "-" + now.UTC().Format("20060102150405"))
}

// JobName returns the K8s Job name for a task at now. It is exported so the
// handler can compute the name once, before the lock take, and send it as
// lock_job while the created Job carries the same name.
func JobName(task lib.Task, now time.Time) string {
	return jobNameFromTask(
		task.Frontmatter.Assignee().String(),
		task.TaskIdentifier,
		libtime.DateTime(now),
	)
}

// buildJobEnvBuilder constructs the env var set for the spawned Job's container.
// It renders the full markdown for TASK_CONTENT so agents can parse frontmatter
// fields like clone_url, ref, and base_ref.
func (s *jobSpawner) buildJobEnvBuilder(
	ctx context.Context,
	task lib.Task,
	config pkg.AgentConfiguration,
	sessionID string,
) (k8s.EnvBuilder, error) {
	taskContent, err := renderTaskContent(ctx, task)
	if err != nil {
		return nil, err
	}
	taskContentValue := stripControlBytes(taskContent)
	// execve rejects any single argv/envp string over MAX_ARG_STRLEN, and the
	// kernel counts the whole "KEY=value" entry including its NUL terminator —
	// so the budget is not len(value) <= 131072. An oversized entry fails before
	// the container's entrypoint runs, leaving a Job with no log line the agent
	// ever wrote and a re-drive that fails identically, so refuse it here.
	taskContentEntryBytes := len(taskContentEnvKey) + 1 + len(taskContentValue) + 1
	if taskContentEntryBytes > maxEnvStringBytes {
		metrics.TaskContentTooLargeTotal.Inc()
		return nil, errors.Wrapf(
			ctx,
			ErrTaskContentTooLarge,
			"task %s renders a %d-byte %s env entry, over the %d-byte MAX_ARG_STRLEN limit",
			task.TaskIdentifier,
			taskContentEntryBytes,
			taskContentEnvKey,
			maxEnvStringBytes,
		)
	}
	envBuilder := k8s.NewEnvBuilder()
	envBuilder.Add(taskContentEnvKey, taskContentValue)
	envBuilder.Add("TASK_ID", string(task.TaskIdentifier))
	envBuilder.Add("CLAUDE_SESSION_ID", sessionID)
	envBuilder.Add("KAFKA_BROKERS", s.kafkaBrokers)
	envBuilder.Add("BRANCH", s.branch)
	envBuilder.Add("TOPIC_PREFIX", s.topicPrefix)
	envBuilder.Add("PHASE", taskPhaseString(task.Frontmatter))
	envBuilder.Add("TASK_TYPE", taskTypeString(task.Frontmatter))
	for key, value := range config.Env {
		envBuilder.Add(key, value)
	}
	return envBuilder, nil
}

// stripControlBytes removes ASCII control bytes (except \t, \n, \r) and DEL
// from s. Kubernetes rejects env values containing NUL, so a single corrupt
// task file would otherwise fail every Job at container init.
func stripControlBytes(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\t' || r == '\n' || r == '\r' {
			return r
		}
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, s)
}

// maxEnvStringBytes is the kernel's per-string limit for a single argv/envp
// entry: MAX_ARG_STRLEN, which is 32 * PAGE_SIZE. execve fails with E2BIG —
// surfaced as "argument list too long" — before the container's entrypoint runs,
// so an oversized value kills the Job with no log line the agent ever wrote.
//
// Pinned to the 4 KiB page size, not derived from os.Getpagesize(): this is the
// conservative floor. On a larger-page node the real limit is higher, so the
// executor may refuse a body the kernel would have accepted, but it can never
// pass one the kernel rejects. Deriving it locally would also be wrong, because
// the executor pod's kernel need not be the kernel the Job schedules onto.
const maxEnvStringBytes = 32 * 4096

// taskContentEnvKey names the env var carrying the rendered task markdown.
const taskContentEnvKey = "TASK_CONTENT"

// ErrTaskContentTooLarge marks a task whose rendered TASK_CONTENT env entry
// exceeds MAX_ARG_STRLEN. The condition is deterministic — no redelivery can
// shrink the body — so the consumer must classify it as a permanent spawn error,
// dead-letter the event and skip it once. Retrying instead would return the error
// from the consume loop, restart the executor with the Kafka offset unmarked, and
// redeliver the identical message forever: one oversized task would become an
// executor-wide crash loop rather than a single failed task.
var ErrTaskContentTooLarge = stderrors.New("task_content_too_large")

// renderTaskContent serializes task into the markdown form an agent expects:
// "---\n<yaml-frontmatter>---\n<body>". When task.Frontmatter is empty, the
// body is returned unchanged (no empty "{}" wrapper).
//
// The agent side (lib.ParseMarkdown) reads frontmatter fields like
// clone_url / ref / base_ref directly from this string — keep the wrapper
// shape byte-compatible with controller/pkg/result.WriteResult.
func renderTaskContent(ctx context.Context, task lib.Task) (string, error) {
	if len(task.Frontmatter) == 0 {
		return string(task.Content), nil
	}
	fmBytes, err := yaml.Marshal(map[string]any(task.Frontmatter))
	if err != nil {
		return "", errors.Wrapf(ctx, err, "marshal frontmatter for task %s", task.TaskIdentifier)
	}
	return "---\n" + string(fmBytes) + "---\n" + string(task.Content), nil
}
