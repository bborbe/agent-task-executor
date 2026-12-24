// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package handler

import (
	"context"
	stderrors "errors"

	lib "github.com/bborbe/agent"
	"github.com/bborbe/errors"
	libk8s "github.com/bborbe/k8s"
	"github.com/golang/glog"
	batchv1 "k8s.io/api/batch/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"

	pkg "github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/claim"
)

// claimTaskIDLabel is the Job label SpawnJob stamps with the task identifier.
// It is the only key the claim JobControl looks jobs up by.
const claimTaskIDLabel = "agent.benjamin-borbe.de/task-id"

// kubeJobControl is the production claim.JobControl: the fence deletes the Job
// of a claim whose renewals keep failing, and restart recovery asks whether a
// held claim's Job still runs. Both resolve jobs by the task-id label, so a
// claim can only ever act on its own task's Job.
type kubeJobControl struct {
	kubeClient kubernetes.Interface
	namespace  libk8s.Namespace
	resolver   pkg.ConfigResolver
	view       TaskView
}

// NewKubeJobControl returns the JobControl the lease manager needs before a
// claim-taking mode may run its fence. Without it a claim that cannot renew
// keeps its Job running unclaimed, which is the duplicate the claims exist to
// prevent.
//
// resolver and view let the fence find a Job a Config has placed outside the
// executor's namespace; either may be nil, in which case every lookup targets
// the executor's namespace — today's behaviour, and the only behaviour possible
// before a Config sets jobNamespace.
//
// The task comes from the TaskView, never from the spawn-time TaskStore: the
// store is empty after a restart, and startup recovery asks about Jobs this pod
// was running BEFORE it restarted. Reading the store released the claims of
// sandboxed Jobs that were still running, so a peer could run the same task
// twice. The view replays the compacted task event topic instead.
func NewKubeJobControl(
	kubeClient kubernetes.Interface,
	namespace libk8s.Namespace,
	resolver pkg.ConfigResolver,
	view TaskView,
) claim.JobControl {
	return &kubeJobControl{
		kubeClient: kubeClient,
		namespace:  namespace,
		resolver:   resolver,
		view:       view,
	}
}

// namespaceFor resolves the namespace taskID's Job lives in. Every failure path
// falls back to the executor's namespace: the fence must never be the reason a
// claim cannot be released, and before a Config sets jobNamespace that fallback
// is also the correct answer.
//
// ⚠️ That fallback is fail-safe for releasing a claim and fail-open for
// duplicate prevention: a Job the lookup cannot place is a Job IsJobRunning
// reads as absent, so after JoblessGrace the lease manager releases a claim
// whose Job is still running and a peer cluster can start the same task id. It
// must therefore never fire for a task the executor can still route.
//
// The assignee is not a reliable routing key. A task whose assignee was cleared
// resolves to no Config by assignee, and the executor's own restore loop keeps
// re-publishing such a task until the vault accepts the assignee — measured
// 2026-11-04, `bb0d817e` and `8e0eb923` both sat with an empty assignee while
// their Jobs ran in development-sandbox, both were read as jobless, both had
// their claim released, and both were started again by the peer cluster. The
// task's own task_type survives a cleared assignee and still names exactly one
// Config, which is the lookup startup recovery already uses for this shape.
func (c *kubeJobControl) namespaceFor(ctx context.Context, taskID string) libk8s.Namespace {
	if c.resolver == nil || c.view == nil {
		return c.namespace
	}
	task, ok := c.view.Get(lib.TaskIdentifier(taskID))
	if !ok {
		return c.namespace
	}
	config, err := c.resolver.Resolve(ctx, task.Frontmatter.Assignee().String())
	if err != nil {
		// Only an absent Config routes by task_type. A provider failure or a
		// cancelled context is not evidence that the assignee is unusable, and
		// falling through on it would spend a second Config scan and log a
		// fallback that did not happen — resolveConfigForReconcile draws the same
		// line. ErrConfigNotFound covers the cleared-assignee shape too: an empty
		// assignee composes to "-{vaultName}", which matches no Config.
		if !stderrors.Is(err, pkg.ErrConfigNotFound) {
			return c.namespace
		}
		// ResolveByTaskType is vault-agnostic (it scans every Config the informer
		// holds), so the Config it returns may belong to another vault. That is
		// bounded rather than dangerous here: the namespace only decides WHERE the
		// lookup runs, while both the list and the delete are keyed on this task's
		// own id label, so a foreign namespace can only answer "absent" — never act
		// on another task's Job.
		config, err = c.resolver.ResolveByTaskType(
			ctx,
			string(task.Frontmatter.TaskType()),
			task.Frontmatter.Assignee().String(),
		)
		if err != nil {
			glog.Warningf(
				"event=claim_job_namespace_fallback task=%s assignee=%q task_type=%q "+
					"namespace=%s reason=%s error=%v",
				taskID,
				task.Frontmatter.Assignee().String(),
				task.Frontmatter.TaskType(),
				c.namespace,
				namespaceFallbackReason(err),
				err,
			)
			return c.namespace
		}
	}
	namespace, err := pkg.ResolveJobNamespace(ctx, c.namespace, config.JobNamespace)
	if err != nil {
		glog.Warningf(
			"event=claim_job_namespace_fallback task=%s job_namespace=%q "+
				"namespace=%s reason=invalid_job_namespace error=%v",
			taskID,
			config.JobNamespace,
			c.namespace,
			err,
		)
		return c.namespace
	}
	return namespace
}

// namespaceFallbackReason labels a namespace fallback with the cause an operator
// needs. An ambiguous task_type and an absent Config are different fleet
// problems — one needs the Configs narrowed, the other needs one added — so they
// must not both read as "no_config".
func namespaceFallbackReason(err error) string {
	switch {
	case stderrors.Is(err, pkg.ErrConfigAmbiguous):
		return "ambiguous_config"
	case stderrors.Is(err, pkg.ErrConfigNotFound):
		return "no_config"
	default:
		return "resolve_error"
	}
}

// IsJobRunning reports whether a non-terminal Job exists for taskID.
func (c *kubeJobControl) IsJobRunning(ctx context.Context, taskID string) (bool, error) {
	jobs, err := c.jobsForTask(ctx, c.namespaceFor(ctx, taskID), taskID)
	if err != nil {
		return false, err
	}
	for _, job := range jobs {
		if !pkg.IsJobFailed(&job) && !pkg.IsJobSucceeded(&job) {
			return true, nil
		}
	}
	return false, nil
}

// DeleteJob deletes every Job for taskID. Deleting an absent Job is not an
// error: the fence is the last resort and must not report a Job already gone.
func (c *kubeJobControl) DeleteJob(ctx context.Context, taskID string) error {
	namespace := c.namespaceFor(ctx, taskID)
	jobs, err := c.jobsForTask(ctx, namespace, taskID)
	if err != nil {
		return err
	}
	propagation := metav1.DeletePropagationBackground
	for _, job := range jobs {
		if delErr := c.kubeClient.BatchV1().Jobs(string(namespace)).Delete(
			ctx,
			job.Name,
			metav1.DeleteOptions{PropagationPolicy: &propagation},
		); delErr != nil && !k8serrors.IsNotFound(delErr) {
			return errors.Wrapf(ctx, delErr, "delete job %s for task %s", job.Name, taskID)
		}
	}
	return nil
}

// jobsForTask lists the Jobs carrying taskID's label.
func (c *kubeJobControl) jobsForTask(
	ctx context.Context,
	namespace libk8s.Namespace,
	taskID string,
) ([]batchv1.Job, error) {
	// A task id that is not a valid label value (longer than 63 bytes, or outside
	// the label alphabet) cannot label a Job: the API server rejects the label on
	// create and rejects this selector with a 400 on every list. The fence reads
	// a failed list as "the Job may be running" and the pending-deletion retry
	// counts it as an error on every tick, so one such claim stayed pending for
	// good (measured on nuke dev 2026-12-24: the 65-byte task id
	// verify-the-strategy-prototype-agent-opens-a-pr-via-its-github-app). No Job
	// can carry the label, so there is no Job to find.
	if len(validation.IsValidLabelValue(taskID)) > 0 {
		glog.V(2).Infof(
			"event=claim_job_task_id_unlabelable task=%s: task id is not a valid label value, no Job can carry it",
			taskID,
		)
		return nil, nil
	}
	jobs, err := c.kubeClient.BatchV1().Jobs(string(namespace)).List(
		ctx,
		metav1.ListOptions{LabelSelector: claimTaskIDLabel + "=" + taskID},
	)
	if err != nil {
		return nil, errors.Wrapf(ctx, err, "list jobs for task %s", taskID)
	}
	return jobs.Items, nil
}
