// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package pkg

import (
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	agentv1 "github.com/bborbe/agent-task-executor/k8s/apis/agent.benjamin-borbe.de/v1"
)

// appendBranchTag appends ":"+branch to image as a tag, UNLESS image already
// carries a tag (or digest). An image is considered already-tagged when a ":"
// appears in its final path segment — i.e. after the last "/". This excludes
// registry-port colons (e.g. "reg:443/repo" is untagged) but catches both
// "repo:tag" and digest refs "repo@sha256:...". Pinning an image to an immutable
// semver tag (e.g. "reg/bborbe/agent-claude:v0.1.1") therefore leaves it
// untouched instead of producing an invalid "…:v0.1.1:dev".
func appendBranchTag(image string, branch string) string {
	if strings.LastIndex(image, ":") > strings.LastIndex(image, "/") {
		return image
	}
	return image + ":" + branch
}

// AgentConfiguration defines the container image and environment for one agent type.
type AgentConfiguration struct {
	// Assignee is the task frontmatter assignee value that routes to this agent.
	Assignee string
	// Type is how the executor runs this agent, from ConfigSpec.Type. Empty means
	// AgentTypeJob, so a Config predating the field behaves exactly as before. An
	// AgentTypeService agent is reconciled as a long-running workload rather than
	// spawned per task.
	Type agentv1.AgentType
	// TaskType is the singular task_type value from ConfigSpec.TaskType.
	// Deprecated in favour of TaskTypes; stays functional.
	TaskType string
	// TaskTypes is the list of task_type values from ConfigSpec.TaskTypes.
	// Nil when the CRD only sets the singular TaskType field.
	TaskTypes []string
	// DefaultForTaskTypes is the list of task_type values from
	// ConfigSpec.DefaultForTaskTypes: the types this Config declares itself the
	// designated default for. Routing metadata, carried so a resolved
	// configuration reports the declaration it was picked by.
	DefaultForTaskTypes []string
	// Image is the container image base name (without tag). Tag is appended at runtime from branch.
	Image string
	// Env holds per-agent environment variables (e.g. API keys, config).
	// These are merged with shared env vars (TASK_CONTENT, TASK_ID, KAFKA_BROKERS, BRANCH)
	// when spawning the K8s Job.
	Env map[string]string
	// VolumeClaim is the name of an existing PVC to mount into the container.
	// Empty means no volume mount.
	VolumeClaim string
	// VolumeMountPath is the container path where the PVC is mounted.
	// Required when VolumeClaim is set.
	VolumeMountPath string
	// ConfigMapName is the name of an existing ConfigMap to mount as files.
	// Empty means no ConfigMap mount.
	ConfigMapName string
	// ConfigMapMountPath is the container path where the ConfigMap is mounted.
	// Required when ConfigMapName is set.
	ConfigMapMountPath string
	// ConfigMapItems maps ConfigMap keys to file paths inside the mount.
	// Empty means the whole ConfigMap is mounted as-is.
	ConfigMapItems []agentv1.ConfigMapItem
	// SecretName is the name of a K8s Secret to mount as envFrom on the container.
	// Empty means no secret is mounted.
	SecretName string
	// Resources declares optional resource requests and limits for the agent container.
	// Nil means "do not set, keep the k8s builder default".
	Resources *agentv1.AgentResources
	// MaxConcurrentJobs caps how many Jobs this agent may run at once.
	// 0 means unlimited.
	MaxConcurrentJobs int
	// PriorityClassName is stamped on Job PodTemplates and on a service StatefulSet pod template.
	PriorityClassName string
	// NodeSelector is stamped on Job PodTemplates. Empty leaves scheduling unconstrained.
	NodeSelector map[string]string
	// Tolerations are stamped on Job PodTemplates. Empty adds none.
	Tolerations []corev1.Toleration
	// JobNamespace is the namespace this Config's Jobs must be created in, from
	// ConfigSpec.JobNamespace. Empty means the executor's own namespace. Resolve
	// it with ResolveJobNamespace before use.
	JobNamespace string
	// ServiceNamespace is the namespace this Config's service StatefulSet must be
	// deployed in, from ConfigSpec.ServiceNamespace. Empty means the executor's
	// own namespace. Resolve it with ResolveServiceNamespace before use.
	ServiceNamespace string
	// ImagePullSecret is the name of the K8s Secret used for image pulls.
	// Empty uses the cluster default (typically "docker").
	ImagePullSecret string
	// Trigger declares the per-agent phase and status conditions under which the executor spawns a Job.
	Trigger *agentv1.Trigger
	// RerunOnLostClaim mirrors ConfigSpec.RerunOnLostClaim. After another
	// executor takes over this agent's expired claim, false parks the task at
	// phase human_review instead of re-dispatching it; nil means the Config did
	// not set the field and parks too. Resolve it with LostClaimAction.
	RerunOnLostClaim *bool
	// ZombieJobTimeoutSeconds mirrors ConfigSpec.ZombieJobTimeoutSeconds. The
	// spawner stamps this value onto Job.Spec.ActiveDeadlineSeconds; the sweeper
	// uses it as the elapsed-time threshold. nil means "use the default
	// DefaultZombieJobTimeoutSeconds from the CRD types package".
	ZombieJobTimeoutSeconds *int32
	// ZombieSweeperIntervalSeconds mirrors ConfigSpec.ZombieSweeperIntervalSeconds:
	// how often the sweeper ticks. nil means the default
	// DefaultZombieSweeperIntervalSeconds.
	ZombieSweeperIntervalSeconds *int32
	// RunWindow mirrors ConfigSpec.RunWindow. nil means no window: spawns are
	// admitted at any hour.
	RunWindow *agentv1.RunWindow
	// RunBudgetSeconds mirrors ConfigSpec.RunBudgetSeconds. 0 means no separate
	// budget; the zombie timeout is the only deadline.
	RunBudgetSeconds int32
	// TokenCeiling mirrors ConfigSpec.TokenCeiling. nil or 0 means no ceiling.
	TokenCeiling *int64
}

// EffectiveRunDeadlineSeconds returns the hard deadline stamped on a spawned
// Job: the run budget when it is set and stricter than the zombie timeout,
// otherwise the effective zombie timeout.
func (a AgentConfiguration) EffectiveRunDeadlineSeconds() int32 {
	deadline := a.EffectiveZombieJobTimeoutSeconds()
	if a.RunBudgetSeconds > 0 && a.RunBudgetSeconds < deadline {
		return a.RunBudgetSeconds
	}
	return deadline
}

// LostClaimAction maps RerunOnLostClaim to the action to take after another
// executor takes over this agent's expired claim. It delegates to the CRD type
// so the mapping has exactly one implementation.
func (a AgentConfiguration) LostClaimAction() agentv1.LostClaimAction {
	return agentv1.ConfigSpec{RerunOnLostClaim: a.RerunOnLostClaim}.LostClaimAction()
}

// EffectiveZombieJobTimeoutSeconds returns the effective deadline in seconds:
// the configured value when non-nil, else agentv1.DefaultZombieJobTimeoutSeconds.
func (a AgentConfiguration) EffectiveZombieJobTimeoutSeconds() int32 {
	if a.ZombieJobTimeoutSeconds != nil {
		return *a.ZombieJobTimeoutSeconds
	}
	return agentv1.DefaultZombieJobTimeoutSeconds
}

// AgentConfigurations is a list of agent configurations.
type AgentConfigurations []AgentConfiguration

// FindByAssignee returns the configuration for the given assignee name.
// Returns the config and true if found, zero value and false otherwise.
func (a AgentConfigurations) FindByAssignee(assignee string) (AgentConfiguration, bool) {
	for _, c := range a {
		if c.Assignee == assignee {
			return c, true
		}
	}
	return AgentConfiguration{}, false
}

// TaggedConfigurations returns a new AgentConfigurations with the branch appended
// to each untagged image as a tag (e.g. "registry/image" + ":" + "dev" →
// "registry/image:dev"). Images that already carry a tag or digest are left as-is
// (see appendBranchTag), so semver-pinned images are not double-tagged.
func (a AgentConfigurations) TaggedConfigurations(branch string) AgentConfigurations {
	result := make(AgentConfigurations, len(a))
	for i, c := range a {
		result[i] = AgentConfiguration{
			Assignee:                c.Assignee,
			TaskType:                c.TaskType,
			TaskTypes:               append([]string(nil), c.TaskTypes...),
			Image:                   appendBranchTag(c.Image, branch),
			Env:                     c.Env,
			VolumeClaim:             c.VolumeClaim,
			VolumeMountPath:         c.VolumeMountPath,
			ConfigMapName:           c.ConfigMapName,
			ConfigMapMountPath:      c.ConfigMapMountPath,
			ConfigMapItems:          c.ConfigMapItems,
			SecretName:              c.SecretName,
			Resources:               c.Resources.DeepCopy(),
			MaxConcurrentJobs:       c.MaxConcurrentJobs,
			PriorityClassName:       c.PriorityClassName,
			NodeSelector:            maps.Clone(c.NodeSelector),
			Tolerations:             slices.Clone(c.Tolerations),
			JobNamespace:            c.JobNamespace,
			ServiceNamespace:        c.ServiceNamespace,
			ImagePullSecret:         c.ImagePullSecret,
			Trigger:                 c.Trigger,
			RerunOnLostClaim:        c.RerunOnLostClaim,
			ZombieJobTimeoutSeconds: c.ZombieJobTimeoutSeconds,
		}
	}
	return result
}
