// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package main

import (
	"context"
	"net/http"
	"net/http/pprof"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/bborbe/cqrs/base"
	libcron "github.com/bborbe/cron"
	"github.com/bborbe/errors"
	libhttp "github.com/bborbe/http"
	libk8s "github.com/bborbe/k8s"
	libkafka "github.com/bborbe/kafka"
	"github.com/bborbe/log"
	libmetrics "github.com/bborbe/metrics"
	"github.com/bborbe/run"
	libsentry "github.com/bborbe/sentry"
	"github.com/bborbe/service"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"
	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/bborbe/agent-task-executor/pkg"
	"github.com/bborbe/agent-task-executor/pkg/claim"
	"github.com/bborbe/agent-task-executor/pkg/factory"
	"github.com/bborbe/agent-task-executor/pkg/handler"
	"github.com/bborbe/agent-task-executor/pkg/lock"
	"github.com/bborbe/agent-task-executor/pkg/memlimit"
	"github.com/bborbe/agent-task-executor/pkg/probe"
)

func main() {
	app := &application{}
	os.Exit(service.Main(context.Background(), app, &app.SentryDSN, &app.SentryProxy))
}

type application struct {
	SentryDSN                  string            `required:"true"  arg:"sentry-dsn"                     env:"SENTRY_DSN"                     usage:"SentryDSN"                                                                                                                                                                                                                                                         display:"length"`
	SentryProxy                string            `required:"false" arg:"sentry-proxy"                   env:"SENTRY_PROXY"                   usage:"Sentry Proxy"`
	Listen                     string            `required:"true"  arg:"listen"                         env:"LISTEN"                         usage:"address to listen to"`
	KafkaBrokers               string            `required:"true"  arg:"kafka-brokers"                  env:"KAFKA_BROKERS"                  usage:"comma-separated Kafka broker addresses"`
	Branch                     base.Branch       `required:"true"  arg:"branch"                         env:"BRANCH"                         usage:"Kafka topic prefix branch (develop/live)"`
	Cluster                    string            `required:"false" arg:"cluster"                        env:"CLUSTER"                        usage:"Name of the cluster this executor runs in (e.g. nukedev, nukeprod, sun); tasks whose cluster frontmatter names another cluster are skipped. Empty runs only tasks without a cluster field"`
	StageFilter                bool              `required:"false" arg:"stage-filter"                   env:"STAGE_FILTER"                   usage:"Skip tasks whose stage frontmatter (default prod) differs from BRANCH; keep true on every pool member, sun included, because false runs tasks of every stage. A task pinned to this cluster whose stage is outside its pool is logged as event=pin_outside_pool"                    default:"true"`
	RunUntagged                bool              `required:"false" arg:"run-untagged"                   env:"RUN_UNTAGGED"                   usage:"Run tasks without a cluster frontmatter field; set false on a cluster whose controller publishes no untagged tasks (sun, PUBLISH_UNTAGGED=false), so an untagged task never runs there"                                                                                             default:"true"`
	ConsumerGroup              string            `required:"false" arg:"consumer-group"                 env:"CONSUMER_GROUP"                 usage:"Kafka consumer group for the task event topic; give each cluster its own group so every cluster sees every event"                                                                                                                                                                   default:"agent-task-executor"`
	TopicPrefix                base.TopicPrefix  `required:"false" arg:"topic-prefix"                   env:"TOPIC_PREFIX"                   usage:"Explicit Kafka topic prefix; empty means unprefixed topics"`
	Namespace                  libk8s.Namespace  `required:"true"  arg:"namespace"                      env:"NAMESPACE"                      usage:"K8s namespace to spawn Jobs in"`
	VaultName                  string            `required:"true"  arg:"vault-name"                     env:"VAULT_NAME"                     usage:"Obsidian vault name this executor instance serves; Config CRs are resolved by the composed {assignee}-{vaultName} assignee"`
	TaskVault                  string            `required:"false" arg:"task-vault"                     env:"TASK_VAULT"                     usage:"Vault slug this executor owns tasks for; empty means VAULT_NAME. A task is owned when its stamped vault equals this value or is one of its aliases"`
	VaultAliases               string            `required:"false" arg:"vault-aliases"                  env:"VAULT_ALIASES"                  usage:"Comma-separated vault slugs this executor also owns, in addition to TASK_VAULT; overrides the built-in alias set for this vault. Empty uses the built-in set, which is empty for a vault that is not mid-rename"`
	GitRestURL                 string            `required:"false" arg:"gitrest-url"                    env:"GITREST_URL"                    usage:"git-rest HTTP API base URL the claim ref client writes leased claim refs through"`
	GitRestGatewaySecret       string            `required:"false" arg:"gitrest-gateway-secret"         env:"GITREST_GATEWAY_SECRET"         usage:"NAME of the K8s Secret carrying the git-rest gateway secret (data key gateway-secret) — never the secret value; empty disables gateway auth"`
	VaultAPIURL                string            `required:"false" arg:"vault-api-url"                  env:"VAULT_API_URL"                  usage:"vault-api base URL the lease manager acquires, renews and releases claims through. REQUIRED when CLAIM_MODE takes a claim, so a claim-taking deployment without it fails closed at startup instead of holding nothing"`
	VaultAPIGatewaySecret      string            `required:"false" arg:"vault-api-gateway-secret"       env:"VAULT_API_GATEWAY_SECRET"       usage:"NAME of the K8s Secret carrying the vault-api gateway secret (data key gateway-secret) — never the secret value; empty disables gateway auth"`
	BuildGitVersion            string            `required:"false" arg:"build-git-version"              env:"BUILD_GIT_VERSION"              usage:"Build Git version (git describe --tags --always --dirty)"                                                                                                                                                                                                                           default:"dev"`
	BuildGitCommit             string            `required:"false" arg:"build-git-commit"               env:"BUILD_GIT_COMMIT"               usage:"Build Git commit hash"                                                                                                                                                                                                                                                              default:"none"`
	BuildDate                  *libtime.DateTime `required:"false" arg:"build-date"                     env:"BUILD_DATE"                     usage:"Build timestamp (RFC3339)"`
	HealthcheckCronExpression  string            `required:"true"  arg:"healthcheck-cron-expression"    env:"HEALTHCHECK_CRON_EXPRESSION"    usage:"Cron expression for agent liveness health checks"                                                                                                                                                                                                                                   default:"0 0 8 * * 1"`
	JobTTLSecondsAfterFinished int32             `required:"false" arg:"job-ttl-seconds-after-finished" env:"JOB_TTL_SECONDS_AFTER_FINISHED" usage:"K8s Job TTL after completion (seconds) — completed Job pods are GCed after this delay"                                                                                                                                                                                              default:"1800"`
	ServiceStorageClass        string            `required:"false" arg:"service-storage-class"          env:"SERVICE_STORAGE_CLASS"          usage:"StorageClass for a service agent's session volume; empty uses the cluster default"`
	// JobKafkaClientCertSecret holds the NAME of the K8s Secret carrying the
	// Kafka client cert/key — not the cert material itself. The value is a
	// resource reference (already public in the Deployment manifest), so no
	// display:"length" guard is needed.
	JobKafkaClientCertSecret string `required:"false" arg:"job-kafka-client-cert-secret"   env:"JOB_KAFKA_CLIENT_CERT_SECRET"   usage:"Name of the existing K8s secret holding the Kafka client cert/key (keys user.crt/user.key) to mount into spawned Jobs; empty disables cert mounting. Must be a valid K8s Secret name (RFC 1123: lowercase alphanumeric or '-', <=253 chars) or Job creation fails"`
	// JobKafkaCaCertSecret holds the NAME of the K8s Secret carrying the Kafka
	// CA cert — not the cert material itself. Same reasoning as
	// JobKafkaClientCertSecret: a resource reference, not secret-shaped.
	JobKafkaCaCertSecret string `required:"false" arg:"job-kafka-ca-cert-secret"       env:"JOB_KAFKA_CA_CERT_SECRET"       usage:"Name of the existing K8s secret holding the Kafka CA cert (key ca.crt) to mount into spawned Jobs; empty disables cert mounting. Must be a valid K8s Secret name (RFC 1123: lowercase alphanumeric or '-', <=253 chars) or Job creation fails"`
	// JobFsGroup is the pod-level fsGroup stamped onto spawned Jobs when Kafka
	// cert mounting is active (both cert secrets set). Cert files are projected
	// with defaultMode 0440 (owner+group read, root-owned), so a non-root agent
	// image can only read them if the pod fsGroup is added to its supplementary
	// groups. 65534 (nobody) is the fleet convention (watcher-github-pr StatefulSet).
	// Ignored when cert mounting is disabled — the produced pod spec stays
	// byte-identical to pre-fsGroup behavior for plaintext (quant) deployments.
	JobFsGroup int64 `required:"false" arg:"job-fs-group"                   env:"JOB_FS_GROUP"                   usage:"Pod fsGroup stamped onto spawned Jobs when Kafka cert mounting is active (0 disables); 65534 is the fleet convention"                                                                                                                                                               default:"65534"`
	// ReconcilePassTimeout and ReconcileInterval bound and pace the reconcile
	// loop. A non-positive value is rejected at startup.
	ReconcilePassTimeout time.Duration `required:"false" arg:"reconcile-pass-timeout"         env:"RECONCILE_PASS_TIMEOUT"         usage:"Deadline for one reconcile pass over the in-memory task view"                                                                                                                                                                                                                       default:"45s"`
	ReconcileInterval    time.Duration `required:"false" arg:"reconcile-interval"             env:"RECONCILE_INTERVAL"             usage:"Interval between reconcile passes"                                                                                                                                                                                                                                                  default:"60s"`
	// JobEndWorkers is the number of workers that handle finished Jobs outside
	// the Job informer callback goroutine. At least 1; an invalid value is
	// rejected at startup.
	JobEndWorkers int `required:"false" arg:"job-end-workers"                env:"JOB_END_WORKERS"                usage:"Number of workers that handle finished Jobs outside the Job informer callback (>= 1)"                                                                                                                                                                                               default:"4"`
	// StartWorkers is the bounded starter pool size: the Kafka consumer only
	// queues a task and this many starters run the claim and Job create outside
	// the consumer. 0 keeps the inline start in the consumer. Default 1 until
	// pkg/claim is safe for concurrent claims; raise it then.
	StartWorkers int `required:"false" arg:"start-workers"                  env:"START_WORKERS"                  usage:"Number of starter workers that run the spawn path outside the Kafka consumer (0 = inline start)"                                                                                                                                                                                    default:"1"`
	// ReconcileCandidateTimeout bounds one candidate drive. It is deliberately
	// separate from ReconcilePassTimeout: the pass deadline must not cancel an
	// in-flight claim read.
	ReconcileCandidateTimeout time.Duration `required:"false" arg:"reconcile-candidate-timeout"    env:"RECONCILE_CANDIDATE_TIMEOUT"    usage:"Deadline for one candidate drive"                                                                                                                                                                                                                                                   default:"60s"`
	// SkipCRCCorruption makes the task-view reader step over a corrupt record
	// batch instead of exiting. It is off by default because a skipped batch is
	// lost data: turn it on only for a topic whose compacted log carries bytes
	// that will never age out (retention.ms=-1), where the alternative is a
	// crash-loop that blocks every task on the cluster.
	SkipCRCCorruption bool `required:"false" arg:"skip-crc-corruption"            env:"SKIP_CRC_CORRUPTION"            usage:"Skip corrupt Kafka record batches in the task-view reader instead of crashing; the skipped messages are lost"                                                                                                                                                                       default:"false"`

	LockEnabled bool `required:"false" arg:"lock-enabled" env:"LOCK_ENABLED" usage:"Take the task-file lock through vault-api before a Job; off uses the claim-ref path" default:"false"`
}

// vaultSlugRegexp mirrors the controller's VAULT_NAME validation (pkg/routing):
// a lowercase letter, then lowercase letters, digits, or hyphens. The composed
// {assignee}-{vaultName} lookup key depends on a well-formed vault slug — a
// malformed value would silently never match a Config CR.
var vaultSlugRegexp = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)

// claimModeEnv is the environment variable carrying the executor's claim mode.
const claimModeEnv = "CLAIM_MODE"

// parseClaimModeFromEnv reads CLAIM_MODE, distinguishing an absent variable
// (off) from an explicitly empty one (invalid).
func parseClaimModeFromEnv(ctx context.Context) (pkg.ClaimMode, error) {
	value, present := os.LookupEnv(claimModeEnv)
	return pkg.ParseClaimMode(ctx, value, present)
}

// effectiveTaskVault returns TASK_VAULT, defaulting to VAULT_NAME when unset.
// VAULT_NAME keeps its meaning for Config CR resolution; this setting only
// decides which tasks this executor owns.
func (a *application) effectiveTaskVault() string {
	if a.TaskVault != "" {
		return a.TaskVault
	}
	return a.VaultName
}

// resolvedVaultAliases returns the vault slugs this executor owns besides its
// own: VAULT_ALIASES when set, else the built-in set for its task vault.
//
// The built-in set makes the common case zero-config — no deployment has to
// carry the value — while the override covers a rename the built-in map does not
// know about yet.
func (a *application) resolvedVaultAliases() []string {
	if a.VaultAliases == "" {
		return handler.DefaultVaultAliases(a.effectiveTaskVault())
	}
	aliases := make([]string, 0, 2)
	for alias := range strings.SplitSeq(a.VaultAliases, ",") {
		if trimmed := strings.TrimSpace(alias); trimmed != "" {
			aliases = append(aliases, trimmed)
		}
	}
	return aliases
}

// validate checks the startup configuration before any client is constructed.
func (a *application) validate(ctx context.Context) error {
	if a.StartWorkers < 0 {
		return errors.Errorf(
			ctx,
			"start-workers (START_WORKERS) must be >= 0 (0 keeps the inline start), got %d",
			a.StartWorkers,
		)
	}
	if a.JobTTLSecondsAfterFinished < 0 {
		return errors.Errorf(
			ctx,
			"job-ttl-seconds-after-finished must be >= 0 (0 deletes immediately), got %d",
			a.JobTTLSecondsAfterFinished,
		)
	}
	if a.JobEndWorkers < 1 {
		return errors.Errorf(
			ctx,
			"job-end-workers must be >= 1, got %d",
			a.JobEndWorkers,
		)
	}
	if !vaultSlugRegexp.MatchString(a.VaultName) {
		return errors.Errorf(
			ctx,
			"vault-name must match ^[a-z][a-z0-9-]*$ (lowercase letter, then lowercase/digits/hyphens), got %q",
			a.VaultName,
		)
	}
	if !vaultSlugRegexp.MatchString(a.effectiveTaskVault()) {
		return errors.Errorf(
			ctx,
			"task-vault (TASK_VAULT) must match ^[a-z][a-z0-9-]*$ (lowercase letter, then lowercase/digits/hyphens), got %q",
			a.effectiveTaskVault(),
		)
	}
	for _, alias := range a.resolvedVaultAliases() {
		if !vaultSlugRegexp.MatchString(alias) {
			return errors.Errorf(
				ctx,
				"vault-aliases (VAULT_ALIASES) entry must match ^[a-z][a-z0-9-]*$ (lowercase letter, then lowercase/digits/hyphens), got %q",
				alias,
			)
		}
	}
	if a.ReconcilePassTimeout <= 0 {
		return errors.Errorf(
			ctx,
			"reconcile-pass-timeout (RECONCILE_PASS_TIMEOUT) must be > 0, got %s",
			a.ReconcilePassTimeout,
		)
	}
	if a.ReconcileInterval <= 0 {
		return errors.Errorf(
			ctx,
			"reconcile-interval (RECONCILE_INTERVAL) must be > 0, got %s",
			a.ReconcileInterval,
		)
	}
	return nil
}

// validateClaimTransport checks the settings the claim transport needs, in the
// modes that take a claim. off builds no client and reads no secret, so its
// transport settings stay unused and unvalidated — but a claim-taking mode with
// no git-rest URL would otherwise fail on its first dispatch instead of here.
func (a *application) validateClaimTransport(
	ctx context.Context,
	claimMode pkg.ClaimMode,
) error {
	if a.LockEnabled || !claimMode.TakesClaim() {
		// Lock mode does not use the claim transport; validateLockTransport
		// checks the settings the lock path needs instead.
		return nil
	}
	if a.GitRestURL == "" {
		return errors.Errorf(
			ctx,
			"gitrest-url (GITREST_URL) must be set when CLAIM_MODE is %q",
			claimMode,
		)
	}
	if err := validateHTTPBaseURL(ctx, "gitrest-url", "GITREST_URL", a.GitRestURL); err != nil {
		return err
	}
	// The claim ref key is scoped by cluster and the lease manager refuses an
	// empty one, so a claim-taking mode with no CLUSTER could never take a claim.
	if a.Cluster == "" {
		return errors.Errorf(
			ctx,
			"cluster (CLUSTER) must be set when CLAIM_MODE is %q",
			claimMode,
		)
	}
	return nil
}

// validateLockTransport checks the settings the task-file lock transport needs
// when LOCK_ENABLED is true. Off builds no lock client and reads no secret, so
// its settings stay unused and unvalidated.
func (a *application) validateLockTransport(ctx context.Context) error {
	if !a.LockEnabled {
		return nil
	}
	if a.Cluster == "" {
		return errors.Errorf(
			ctx,
			"cluster (CLUSTER) must be set when LOCK_ENABLED is true",
		)
	}
	if a.VaultAPIURL == "" {
		return errors.Errorf(
			ctx,
			"vault-api-url (VAULT_API_URL) must be set when LOCK_ENABLED is true",
		)
	}
	return validateHTTPBaseURL(ctx, "vault-api-url", "VAULT_API_URL", a.VaultAPIURL)
}

// validateHTTPBaseURL validates that raw is an http or https URL with a host,
// never echoing userinfo in the returned error.
func validateHTTPBaseURL(
	ctx context.Context,
	setting string,
	envName string,
	raw string,
) error {
	// A non-empty but malformed URL would otherwise pass startup and fail on the
	// first call, which is the failure this function exists to prevent.
	parsed, err := url.Parse(raw)
	if err != nil {
		// Never echo the raw value: a malformed URL can still carry userinfo.
		return errors.Errorf(ctx, "%s (%s) is not a valid URL", setting, envName)
	}
	// Drop userinfo before the value reaches an error string or a log line.
	parsed.User = nil
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return errors.Errorf(
			ctx,
			"%s (%s) must use http or https, got scheme %q",
			setting, envName, parsed.Scheme,
		)
	}
	// Hostname() is empty for a port-only authority such as "http://:9090",
	// which Host alone would accept and the client could not use.
	if parsed.Hostname() == "" {
		return errors.Errorf(
			ctx,
			"%s (%s) must carry a host, got host %q",
			setting, envName, parsed.Hostname(),
		)
	}
	return nil
}

//nolint:funlen // Initialization sequence; wiring is linear with no branching.
func (a *application) Run(ctx context.Context, sentryClient libsentry.Client) error {
	// Apply the container's memory ceiling before anything meaningful allocates,
	// so the runtime's GC target is set against the limit the pod actually has
	// rather than GOGC's 2x-live default. It must run here, not in main(): glog
	// is not initialised until service.Main has parsed its flags, and logging
	// before that makes glog fatal on a log file it has no directory for.
	memlimit.ApplyFromCgroup()
	if err := a.validate(ctx); err != nil {
		return err
	}
	libmetrics.NewBuildInfoMetrics().SetBuildInfo(a.BuildGitVersion, a.BuildGitCommit, a.BuildDate)
	glog.V(1).
		Infof("agent-task-executor started version=%s commit=%s", a.BuildGitVersion, a.BuildGitCommit)

	claimMode, err := parseClaimModeFromEnv(ctx)
	if err != nil {
		return errors.Wrapf(ctx, err, "parse claim mode")
	}
	if err := a.validateClaimTransport(ctx, claimMode); err != nil {
		return err
	}
	if err := a.validateLockTransport(ctx); err != nil {
		return err
	}

	kubeConfig, err := rest.InClusterConfig()
	if err != nil {
		return errors.Wrapf(ctx, err, "get in-cluster k8s config")
	}
	kubeClient, err := kubernetes.NewForConfig(kubeConfig)
	if err != nil {
		return errors.Wrapf(ctx, err, "create k8s client")
	}

	connector := factory.CreateK8sConnector(kubeConfig)
	if err := connector.SetupCustomResourceDefinition(ctx); err != nil {
		return errors.Wrapf(ctx, err, "setup Config CRD")
	}
	eventHandlerConfig := factory.CreateEventHandlerConfig()
	resourceEventHandler := factory.CreateResourceEventHandlerConfig(
		ctx,
		eventHandlerConfig,
	)
	resolver := factory.CreateConfigResolver(eventHandlerConfig, a.Branch, a.VaultName)

	// Service (identity) agents are reconciled as StatefulSets, alongside the
	// per-task Jobs the rest of this binary spawns. Both read the same Config CR;
	// spec.type picks the shape.
	serviceReconcileLoop := factory.CreateServiceReconcileLoop(
		eventHandlerConfig,
		resolver,
		factory.CreateServiceReconciler(kubeClient, a.Namespace, a.ServiceStorageClass),
		0,
	)

	saramaClient, err := libkafka.CreateSaramaClient(
		ctx,
		libkafka.ParseBrokersFromString(a.KafkaBrokers),
	)
	if err != nil {
		return errors.Wrapf(ctx, err, "create sarama client")
	}
	defer saramaClient.Close()
	// The task-view reader gets a Kafka client of its own, so its connection to
	// the broker is not shared with the live task-event consumer: Kafka answers
	// the requests on a connection in request order, and the live consumer's
	// 500 ms long-poll at the head of the topic otherwise holds the reader's
	// fetch responses behind it (measured on nuke prod 2026-12-23: 1.05 MB/s and
	// 17 m 20 s with a shared client against 36 MB/s and 33 s without).
	taskViewSaramaClient, err := factory.CreateTaskViewClient(
		ctx,
		libkafka.ParseBrokersFromString(a.KafkaBrokers),
	)
	if err != nil {
		return errors.Wrapf(ctx, err, "create task view sarama client")
	}
	defer taskViewSaramaClient.Close()
	currentDateTimeGetter := libtime.NewCurrentDateTime()
	syncProducer, err := libkafka.NewSyncProducerFromSaramaClient(ctx, saramaClient)
	if err != nil {
		return errors.Wrapf(ctx, err, "create kafka sync producer")
	}
	defer syncProducer.Close()

	// The claim transport wiring reads its gateway secrets by NAME from K8s
	// (never logged, never in env) only in the modes that take a claim.
	claimWiring, err := a.createClaimWiring(ctx, kubeClient, claimMode)
	if err != nil {
		return err
	}
	claimRefClientFactory := claimWiring.claimRefClientFactory
	claimClientFactory := claimWiring.claimClientFactory
	vaultAPIIndexClient := claimWiring.vaultAPIIndexClient

	// The task-file lock path builds its own client when LOCK_ENABLED is true.
	// When off, no lock client is constructed and nothing about the claim path
	// changes.
	lockManager, err := a.createLockManager(ctx, kubeClient, currentDateTimeGetter)
	if err != nil {
		return err
	}

	logCapture := pkg.NewLogCapture(kubeClient)
	// In lock mode no claim ref is written: the publisher's redrive reason and
	// streak stores are the only remaining claim-ref writers, so its factory is
	// nil while the lock is on.
	publisherClaimRefClientFactory := claimRefClientFactory
	if a.LockEnabled {
		publisherClaimRefClientFactory = nil
	}
	resultPublisher := pkg.NewResultPublisher(
		syncProducer,
		a.TopicPrefix,
		currentDateTimeGetter,
		publisherClaimRefClientFactory,
		pkg.NewPodLogReader(kubeClient),
		pkg.WithResultPublisherLogCapture(logCapture),
		pkg.WithResultPublisherCluster(a.Cluster),
	)
	taskStore := pkg.NewTaskStore()

	healthcheckRunner := factory.CreateHealthcheckRunner(
		eventHandlerConfig,
		syncProducer,
		a.TopicPrefix,
		a.Branch,
		a.effectiveTaskVault(),
	)
	healthcheckCron := factory.CreateHealthcheckCron(
		libcron.Expression(a.HealthcheckCronExpression),
		healthcheckRunner,
	)

	taskView, runTaskView := factory.CreateTaskView(
		taskViewSaramaClient,
		a.TopicPrefix,
		currentDateTimeGetter,
		a.SkipCRCCorruption,
		handler.NewVaultMatcher(a.effectiveTaskVault(), a.resolvedVaultAliases()).Accepts,
	)

	consumer, taskEventHandler := factory.CreateConsumer(
		saramaClient,
		syncProducer,
		a.Branch,
		a.Cluster,
		a.StageFilter,
		a.RunUntagged,
		a.ConsumerGroup,
		a.TopicPrefix,
		kubeClient,
		a.Namespace,
		a.KafkaBrokers,
		resolver,
		eventHandlerConfig,
		log.DefaultSamplerFactory,
		currentDateTimeGetter,
		resultPublisher,
		taskStore,
		a.JobTTLSecondsAfterFinished,
		a.JobKafkaClientCertSecret,
		a.JobKafkaCaCertSecret,
		a.JobFsGroup,
		taskView,
		a.effectiveTaskVault(),
		a.resolvedVaultAliases(),
		a.ReconcilePassTimeout,
		a.ReconcileInterval,
		claimMode,
		claimRefClientFactory,
		claimClientFactory,
		vaultAPIIndexClient,
		a.StartWorkers,
		a.ReconcileCandidateTimeout,
		a.LockEnabled,
		lockManager,
		a.VaultAPIURL,
		a.VaultAPIGatewaySecret,
	)

	// Built after the handler: a terminal Job releases the claim taken before it
	// was created, so the watcher needs the handler's release handle.
	jobWatcher := factory.CreateJobWatcher(
		kubeClient,
		a.Namespace,
		eventHandlerConfig,
		taskStore,
		resultPublisher,
		taskEventHandler,
		currentDateTimeGetter,
		logCapture,
		a.JobEndWorkers,
	)

	zombieSweeper := factory.CreateZombieSweeper(
		jobWatcher,
		a.Namespace,
		taskStore,
		resultPublisher,
		resolver,
		taskEventHandler,
		currentDateTimeGetter,
	)

	// The lease loop is one more run func: a claim taken at dispatch must be
	// renewed while its Job runs and retried when a release fails. off adds
	// nothing, because no lease manager is constructed in that mode. The mode
	// decision lives here at boot, not in the factory.
	runFuncs := make([]run.Func, 0, 11+a.StartWorkers)
	runFuncs = append(
		runFuncs,
		func(ctx context.Context) error {
			return connector.Listen(ctx, a.Namespace, resourceEventHandler)
		},
		consumer.Consume,
		runTaskView,
		taskEventHandler.RunDeferredRespawnLoop,
		taskEventHandler.RunReconcileLoop,
		serviceReconcileLoop.Run,
		jobWatcher.Run,
		zombieSweeper.Run,
		a.createHTTPServer(eventHandlerConfig, healthcheckRunner),
		healthcheckCron.Run,
	)
	runFuncs = append(
		runFuncs,
		a.claimLeaseRunFuncs(ctx, claimMode, taskEventHandler, taskView.Ready)...,
	)
	if lockManager != nil {
		runFuncs = append(runFuncs, lockManager.Run)
	}
	runFuncs = append(runFuncs, taskEventHandler.RunStartWorkers)

	return service.Run(ctx, runFuncs...)
}

// claimWiring carries the claim transport factories CreateConsumer needs. It is
// built once at boot; when the claim mode takes no claim every field is nil.
type claimWiring struct {
	claimRefClientFactory pkg.ClaimRefClientFactory
	claimClientFactory    pkg.ClaimClientFactory
	vaultAPIIndexClient   claim.VaultAPIIndexClient
}

// createClaimWiring builds the claim ref client factory, the typed vault-api
// claim client factory and the vault-api index client in the modes that take a
// claim. off builds no client and reads no secret.
func (a *application) createClaimWiring(
	ctx context.Context,
	kubeClient kubernetes.Interface,
	claimMode pkg.ClaimMode,
) (claimWiring, error) {
	if !claimMode.TakesClaim() {
		return claimWiring{}, nil
	}
	if a.LockEnabled {
		// Lock mode needs no claim ref or claim client factories; the vault-api
		// index client stays because the terminal gate and view-divergence checks
		// use it in every mode. No git-rest secret is read in lock mode.
		vaultAPIGatewaySecretValue, err := pkg.ReadVaultAPIGatewaySecret(
			ctx,
			kubeClient,
			a.Namespace,
			a.VaultAPIGatewaySecret,
		)
		if err != nil {
			return claimWiring{}, errors.Wrapf(ctx, err, "read vault-api gateway secret")
		}
		return claimWiring{
			vaultAPIIndexClient: claim.NewVaultAPIIndexClient(
				a.VaultAPIURL,
				vaultAPIGatewaySecretValue,
				"agent-task-executor",
			),
		}, nil
	}
	gitRestGatewaySecretValue, err := pkg.ReadGitRestGatewaySecret(
		ctx,
		kubeClient,
		a.Namespace,
		a.GitRestGatewaySecret,
	)
	if err != nil {
		return claimWiring{}, errors.Wrapf(ctx, err, "read git-rest gateway secret")
	}
	claimRefClientFactory := factory.CreateClaimRefClientFactory(
		a.GitRestURL,
		gitRestGatewaySecretValue,
	)
	// The lease manager holds every claim through vault-api. Without a URL
	// there is nothing to hold them through, and the manager deliberately has
	// no fallback, so this fails at startup rather than at the first spawn.
	if a.VaultAPIURL == "" {
		return claimWiring{}, errors.Errorf(
			ctx,
			"vault-api-url is required when claim mode %q takes a claim",
			claimMode,
		)
	}
	vaultAPIGatewaySecretValue, err := pkg.ReadVaultAPIGatewaySecret(
		ctx,
		kubeClient,
		a.Namespace,
		a.VaultAPIGatewaySecret,
	)
	if err != nil {
		return claimWiring{}, errors.Wrapf(ctx, err, "read vault-api gateway secret")
	}
	return claimWiring{
		claimRefClientFactory: claimRefClientFactory,
		claimClientFactory: factory.CreateClaimClientFactory(
			a.VaultAPIURL,
			vaultAPIGatewaySecretValue,
		),
		vaultAPIIndexClient: claim.NewVaultAPIIndexClient(
			a.VaultAPIURL,
			vaultAPIGatewaySecretValue,
			"agent-task-executor",
		),
	}, nil
}

// createLockManager builds the task-file lock manager when LOCK_ENABLED is
// true, reading the vault-api gateway secret by name. When lock mode is off it
// constructs nothing and returns nil.
func (a *application) createLockManager(
	ctx context.Context,
	kubeClient kubernetes.Interface,
	currentDateTimeGetter libtime.CurrentDateTimeGetter,
) (lock.Manager, error) {
	if !a.LockEnabled {
		return nil, nil
	}
	lockGatewaySecretValue, err := pkg.ReadVaultAPIGatewaySecret(
		ctx,
		kubeClient,
		a.Namespace,
		a.VaultAPIGatewaySecret,
	)
	if err != nil {
		return nil, errors.Wrapf(ctx, err, "read vault-api gateway secret for lock")
	}
	lockClient := lock.NewClient(
		a.VaultAPIURL,
		lockGatewaySecretValue,
		"agent-task-executor",
	)
	return factory.CreateLockManager(lockClient, currentDateTimeGetter), nil
}

// claimLeaseRunFuncs returns the claim lease loop run funcs when the claim mode
// takes a claim. A manager that cannot be built is not fatal: the mode's own
// dispatch decision (shadow proceeds, on fails closed) stays authoritative, and
// killing the executor here would stop every task on the cluster over a claim
// fault the mode already tolerates.
func (a *application) claimLeaseRunFuncs(
	ctx context.Context,
	claimMode pkg.ClaimMode,
	taskEventHandler handler.ClaimLifecycleEventHandler,
	ready func() bool,
) []run.Func {
	if a.LockEnabled || !claimMode.TakesClaim() {
		return nil
	}
	manager, managerErr := taskEventHandler.ClaimLeaseManager(ctx)
	switch {
	case managerErr != nil:
		glog.Warningf("claim lease loop disabled: %v", managerErr)
	case manager != nil:
		return factory.CreateClaimLifecycleRunFuncs(manager, ready)
	}
	return nil
}

// pprofHandler returns the /debug/pprof surface, or nil when no auth secret is
// configured.
//
// The listener it would share with /metrics and /gc is unauthenticated, and the
// agent namespace carries no NetworkPolicy, so any pod in the cluster can reach
// it. A heap profile discloses far more than a metric: the sampled objects carry
// the task bodies the view retains. Refusing to mount the routes without a
// secret is the safe default — an operator who wants to profile a deployment
// sets AGENTS_AUTH_SECRET, the same credential /agents already uses.
func pprofHandler(authSecret string) http.Handler {
	if authSecret == "" {
		return nil
	}
	// A private mux rather than http.DefaultServeMux: the profiles then exist
	// only on this listener, and only behind the check below.
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Agent-Auth") != authSecret {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (a *application) createHTTPServer(
	configProvider pkg.EventHandlerConfig,
	runner probe.HealthcheckRunner,
) run.Func {
	return func(ctx context.Context) error {
		router := mux.NewRouter()
		router.Path("/healthz").Handler(libhttp.NewPrintHandler("OK"))
		router.Path("/readiness").Handler(libhttp.NewPrintHandler("OK"))
		router.Path("/metrics").Handler(promhttp.Handler())
		router.Path("/setloglevel/{level}").
			Handler(log.NewSetLoglevelHandler(ctx, log.NewLogLevelSetter(2, 5*time.Minute)))
		router.Path("/gc").Handler(libhttp.NewGarbageCollectorHandler())
		// /debug/pprof shares the cluster-internal listener with /metrics and /gc.
		// It is the only way to ask the running process which types hold its live
		// heap: /gc proves whether memory is reclaimable, never what is retained.
		// pprof.Index is mounted explicitly rather than serving DefaultServeMux, so
		// the profiles exist only on this listener and nowhere a blank import would
		// have registered them (gosec G108).
		if pprofHandler := pprofHandler(os.Getenv("AGENTS_AUTH_SECRET")); pprofHandler != nil {
			router.PathPrefix("/debug/pprof/").Handler(pprofHandler)
		}

		router.Path("/agents").
			Handler(handler.NewAgentsHandler(configProvider, os.Getenv("AGENTS_AUTH_SECRET")))
		router.Path("/healthcheck-trigger").Handler(
			handler.NewHealthcheckTriggerHandler(runner),
		)

		glog.V(2).Infof("starting http server listen on %s", a.Listen)
		// Using libhttp defaults: ReadTimeout=30s, WriteTimeout=30s, IdleTimeout=60s,
		// ReadHeaderTimeout=10s, MaxHeaderBytes=1MB — appropriate for task-executor API.
		return libhttp.NewServer(
			a.Listen,
			router,
		).Run(ctx)
	}
}
