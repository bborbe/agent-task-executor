// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package claim

import (
	"bytes"
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/bborbe/errors"
	libtime "github.com/bborbe/time"
	"github.com/golang/glog"
)

// maxResponseBytes caps a response body read. A claim body is a few hundred
// bytes; the cap exists so a misbehaving API, or a proxy returning an HTML
// error page, cannot stream an unbounded value into memory. It matches the
// 10 MiB cap ref_client.go applies to every read.
const maxResponseBytes = 10 * 1024 * 1024

// Typed-claim errors. Each names a distinct server answer, so a caller can act
// on them without parsing a body: a held claim is retryable later, a lost
// lease must be re-acquired, and a free claim is the ordinary idle state.
var (
	// ErrClaimHeld is returned when another holder owns the claim. The returned
	// *ClaimHeldError carries who holds it and until when.
	ErrClaimHeld = stderrors.New("claim held")
	// ErrClaimFree is returned by Read when nothing holds the claim.
	ErrClaimFree = stderrors.New("claim free")
	// ErrLeaseUnreadable is returned by Read when the stored lease_until is not
	// RFC3339. The single-claim route cannot represent such a claim, so a caller
	// that must still fence it (startup recovery) falls back to the listing,
	// which returns it with LeaseUnreadable set.
	ErrLeaseUnreadable = stderrors.New("lease unreadable")
	// ErrLeaseLost is returned by Renew when the token is no longer current.
	// The caller must re-acquire rather than retry the renew.
	ErrLeaseLost = stderrors.New("lease lost")
	// ErrClaimTargetInvalid is returned when a ClaimTarget names neither a task
	// nor a repository, or names both. It is refused locally: sending an empty
	// path segment would be a server-side 404 that reads like a missing task,
	// and an ambiguous target would silently act on one of two objects.
	ErrClaimTargetInvalid = stderrors.New("claim target invalid")
)

// StatusError is returned for a status no route-specific branch claims. It
// exposes the code as a field so a caller can tell a retryable 5xx from a
// terminal 4xx without parsing the message.
type StatusError struct {
	Action string
	Target string
	Status int
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s %s answered %d", e.Action, e.Target, e.Status)
}

// Retryable reports whether the status suggests a transient failure.
func (e *StatusError) Retryable() bool { return e.Status >= 500 }

// ClaimHeldError names the holder of a claim that could not be acquired.
// It wraps ErrClaimHeld so callers can test with errors.Is and still report
// who blocked them.
type ClaimHeldError struct {
	Holder     string
	LeaseUntil libtime.DateTime
}

func (e *ClaimHeldError) Error() string {
	return "claim held by " + e.Holder + " until " + e.LeaseUntil.String()
}

// Unwrap makes errors.Is(err, ErrClaimHeld) true for every held answer.
func (e *ClaimHeldError) Unwrap() error { return ErrClaimHeld }

// ClaimTarget is what a claim is held ON: a task identifier or a repository.
// It is the typed replacement for git-rest's free-form ref key — a caller
// never spells a path. Exactly one addressing form must be set; a target that
// sets both, or neither, is refused rather than silently resolved.
type ClaimTarget struct {
	// TaskID addresses a task claim. Mutually exclusive with Owner/Repo.
	TaskID string
	// Owner and Repo address a repository claim.
	Owner string
	Repo  string
	// Number narrows a repository claim to one pull request. Only meaningful
	// together with Owner and Repo; a number on its own addresses nothing.
	Number string
}

// NewTaskClaim returns a target addressed by task identifier.
func NewTaskClaim(taskID string) ClaimTarget { return ClaimTarget{TaskID: taskID} }

// NewRepoClaim returns a target addressed by repository.
func NewRepoClaim(owner, repo string) ClaimTarget {
	return ClaimTarget{Owner: owner, Repo: repo}
}

// NewPRClaim returns a target addressed by one pull request.
//
// A per-PR claim exists because the repository claim serialises every review of
// a repository: pr-reviewer takes the repo key, so a second PR's review waits
// behind the first for as long as it renews. The narrower key lets two reviews
// of the same repository run at once, and the executor holds both — recovering
// the pair by task id.
func NewPRClaim(owner, repo, number string) ClaimTarget {
	return ClaimTarget{Owner: owner, Repo: repo, Number: number}
}

// isRepo reports whether this target names a repository rather than a task.
func (t ClaimTarget) isRepo() bool { return t.Owner != "" || t.Repo != "" }

// isPR reports whether this target names one pull request.
func (t ClaimTarget) isPR() bool { return t.Number != "" }

// isAmbiguous reports whether this target sets two addressing forms at once.
//
// Number counts as an addressing form on its own here, even though isRepo() is
// false for a target that carries only a Number. Missing that is how
// ClaimTarget{TaskID: "t-1", Number: "7"} slipped through: it failed the
// TaskID+repo guard, then matched the task branch, and was silently claimed as a
// task — exactly the silent resolution this type promises never to do.
func (t ClaimTarget) isAmbiguous() bool {
	return t.TaskID != "" && (t.isRepo() || t.isPR())
}

// validPRNumber reports whether a pull-request number can be a path segment.
//
// Digits only, deliberately. url.PathEscape does not escape ".", so a number of
// ".." would survive as /pulls/../claim and a server that cleans paths could
// resolve that to the repository route — claiming a different object than the
// caller named. Refusing non-digits locally costs nothing: a pull-request number
// is always digits, and the server's own component validator rejects "." and
// ".." anyway, so this refuses only inputs that could never be served.
func validPRNumber(number string) bool {
	if number == "" {
		return false
	}
	for _, r := range number {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// path returns the vault-api path for this target, or "" when the target is
// not addressable. An ambiguous target (both forms set) is NOT addressable:
// picking one silently would act on a different object than the caller named.
func (t ClaimTarget) path() string {
	if t.isAmbiguous() {
		return ""
	}
	if t.TaskID != "" {
		return "/api/v1/tasks/" + url.PathEscape(t.TaskID) + "/claim"
	}
	// A number without a repository addresses nothing: the route has no shape
	// for it, and inventing one would claim a key the server never serves.
	if t.isPR() && (t.Owner == "" || t.Repo == "" || !validPRNumber(t.Number)) {
		return ""
	}
	if t.Owner != "" && t.Repo != "" {
		if t.isPR() {
			return "/api/v1/repos/" + url.PathEscape(t.Owner) + "/" + url.PathEscape(t.Repo) +
				"/pulls/" + url.PathEscape(t.Number) + "/claim"
		}
		return "/api/v1/repos/" + url.PathEscape(t.Owner) + "/" + url.PathEscape(t.Repo) + "/claim"
	}
	return ""
}

// renewPath returns the renew route, or "" when the target is not addressable.
// It must NOT be written as path() + "/renew": for an empty ClaimTarget path()
// is "", so that spelling yields the non-empty "/renew", the empty-path guard
// never fires, and the client would send a request to baseURL+"/renew" instead
// of refusing locally.
func (t ClaimTarget) renewPath() string {
	if p := t.path(); p != "" {
		return p + "/renew"
	}
	return ""
}

// String renders the target for a log line or an error, never as a path.
func (t ClaimTarget) String() string { return t.describe() }

// describe renders the target for a log line or error, never as a path.
func (t ClaimTarget) describe() string {
	if t.isAmbiguous() {
		if t.isPR() {
			return "ambiguous target (task " + t.TaskID + ", pull request " +
				t.Owner + "/" + t.Repo + "#" + t.Number + ")"
		}
		return "ambiguous target (task " + t.TaskID + ", repo " + t.Owner + "/" + t.Repo + ")"
	}
	if t.TaskID != "" {
		return "task " + t.TaskID
	}
	if t.isPR() && (t.Owner == "" || t.Repo == "") {
		return "pull request " + t.Number + " without a repository"
	}
	if t.isPR() {
		return "pull request " + t.Owner + "/" + t.Repo + "#" + t.Number
	}
	if t.isRepo() {
		return "repo " + t.Owner + "/" + t.Repo
	}
	return "no target"
}

// Claim is the server's view of a held lease.
//
// TaskID is the claiming run's own task identifier, as the transport stores it.
// It is what makes a listed claim groupable: a repository claim belongs to no
// task of its own, so recovery pairs a repository claim with its per-PR claim by
// this field rather than by key shape.
type Claim struct {
	Scope       string
	ID          string
	Holder      string
	TaskID      string
	LeaseUntil  libtime.DateTime
	RenewBefore libtime.DateTime
	LeaseToken  string
	// SpawnedAt is the instant the holder recorded that it created this claim's
	// Job, or empty when it has not — or when the claim predates the marker. It is
	// the evidence a takeover uses to tell a holder that ran the task from one that
	// only held the key, without reading the peer's own vault copy.
	SpawnedAt string
	// LeaseUnreadable reports that the stored lease_until was not RFC3339. It is
	// not an error: a claim whose lease nobody can read must still be visible to
	// a restarting executor so it can be fenced, and dropping it from the
	// listing would leave a claim that can never be renewed, released or fenced.
	// A caller that needs an instant must treat this as already past.
	LeaseUnreadable bool
}

// claimantTaskIDError names a caller error in the claimant-task-id contract, or
// "" when the contract is satisfied.
//
// The rule has two halves and the server only enforces one of them: it answers
// 400 missing_task_id when a repository or per-PR write omits the id, but it
// cannot tell that a task claim carrying one is wrong — it would derive the task
// id from the address and ignore the supplied value, or worse, accept it. So the
// task-claim half is refused here or nowhere.
func claimantTaskIDError(target ClaimTarget, claimantTaskID string) string {
	if target.TaskID != "" {
		if claimantTaskID != "" {
			return "a task claim must not carry a claimant task id"
		}
		return ""
	}
	if claimantTaskID == "" {
		return "a repository or pull-request claim requires a claimant task id"
	}
	return ""
}

//counterfeiter:generate -o ../../mocks/vault_api_claim_client.go --fake-name FakeVaultAPIClaimClient . ClaimClient

// ClaimClient is the typed vault-api claim contract. It replaces the
// key/SHA-shaped ClaimRefClient for lease work: a claim is acquired on a
// target with a holder and a TTL, and released with the lease token the
// acquire returned. There is no key, no expected-SHA and no prefix listing —
// those are git-rest's vocabulary, not the claim's.
//
// ⚠️ ClaimRefClient stays: RedriveStreakStore uses the same git-rest refs as a
// counter, which is not a lease and has no typed home yet.
type ClaimClient interface {
	// Acquire takes the claim for holder with the given TTL in seconds. A held
	// claim returns a *ClaimHeldError. An expired lease is taken over, so a
	// dead holder cannot block the target forever.
	//
	// claimantTaskID is the claiming run's own task identifier. The server
	// requires it for a repository or per-PR claim and answers 400
	// missing_task_id without it; for a task claim it must be empty, because the
	// server derives the task id from the address and a caller-supplied one
	// would let a run claim under a task it did not address.
	Acquire(
		ctx context.Context,
		target ClaimTarget,
		holder string,
		claimantTaskID string,
		ttlSeconds int,
	) (*Claim, error)
	// Renew extends an existing lease. It never takes over: a stale token
	// returns ErrLeaseLost and the caller re-acquires.
	//
	// holder is required and is not carried over from the acquire: the route
	// writes the holder it is given, so a renew that omits it both erases the
	// holder a recovery listing filters on and is refused outright — the server
	// answers 400 invalid_holder to an empty one.
	//
	// spawnedAt carries the claim's spawn marker forward. Every renew passes the
	// value the manager holds — empty before the Job exists, the spawn instant
	// after — so the marker survives the renewal loop rather than being erased by
	// the next tick.
	Renew(
		ctx context.Context,
		target ClaimTarget,
		holder string,
		leaseToken string,
		claimantTaskID string,
		spawnedAt string,
		ttlSeconds int,
	) (*Claim, error)
	// List returns every claim, optionally narrowed to one holder. This is what
	// a restarting executor needs and what a key-at-a-time read cannot express:
	// Recover must see the claims it left behind before it can re-adopt, fence or
	// release them. holder empty lists all.
	List(ctx context.Context, holder string) ([]Claim, error)
	// Release drops the claim. A token that is no longer current is
	// ErrLeaseLost, not a silent success.
	Release(ctx context.Context, target ClaimTarget, leaseToken string) error
	// Read returns the current claim, or ErrClaimFree when there is none.
	Read(ctx context.Context, target ClaimTarget) (*Claim, error)
}

// NewVaultAPIClaimClient creates a ClaimClient for the vault API at baseURL.
// gatewaySecret empty means no auth headers are sent. The secret is held in
// memory only and must never appear in a log line or an error string.
func NewVaultAPIClaimClient(baseURL, gatewaySecret, gatewayInitiator string) ClaimClient {
	return &vaultAPIClaimClient{
		baseURL:          strings.TrimRight(baseURL, "/"),
		httpClient:       &http.Client{Timeout: 30 * time.Second},
		gatewaySecret:    gatewaySecret,
		gatewayInitiator: gatewayInitiator,
	}
}

type vaultAPIClaimClient struct {
	baseURL          string
	httpClient       *http.Client
	gatewaySecret    string
	gatewayInitiator string
}

// claimRequestBody is the acquire/renew/release body. The omitempty tags are
// load-bearing, not tidiness: the routes share one struct, and the server
// REFUSES an acquire that carries a lease_token (400 unexpected_lease_token)
// just as a release must not carry a holder. Omitting the empty fields is what
// keeps each route's body to its own vocabulary.
type claimRequestBody struct {
	Holder     string `json:"holder,omitempty"`
	TTLSeconds int    `json:"ttl_seconds,omitempty"`
	LeaseToken string `json:"lease_token,omitempty"`
	// TaskID is the claiming run's own task identifier. The server REQUIRES it
	// on a repository or per-PR write and answers 400 missing_task_id without
	// it, because the transport stores a task id on every ref. A task claim
	// omits it: the server derives it from the address, and sending one would
	// let a caller claim under a task other than the one it addressed.
	TaskID string `json:"task_id,omitempty"`
	// SpawnedAt marks the instant the holder created the claim's Job. It is sent
	// on a renew only: the server drops it from an acquire, because a claim whose
	// Job does not exist yet cannot carry the marker.
	SpawnedAt string `json:"spawned_at,omitempty"`
}

// claimResponseBody is the server's claim representation.
type claimResponseBody struct {
	Scope       string `json:"scope"`
	ID          string `json:"id"`
	Holder      string `json:"holder"`
	TaskID      string `json:"task_id"`
	LeaseUntil  string `json:"lease_until"`
	RenewBefore string `json:"renew_before"`
	LeaseToken  string `json:"lease_token"`
	SpawnedAt   string `json:"spawned_at"`
}

// claimListResponseBody is GET /api/v1/claims. It carries no index_age_seconds:
// claims are read live from git-rest and no index describes them.
type claimListResponseBody struct {
	Items   []claimResponseBody `json:"items"`
	Total   int                 `json:"total"`
	Skipped int                 `json:"skipped"`
}

// errorResponseBody is the flat error envelope every existing vault-api route
// answers with.
type errorResponseBody struct {
	Error      string `json:"error"`
	Holder     string `json:"holder"`
	LeaseUntil string `json:"lease_until"`
}

func (c *vaultAPIClaimClient) setAuthHeaders(req *http.Request) {
	setVaultAPIAuthHeaders(req, c.gatewaySecret, c.gatewayInitiator)
}

// setVaultAPIAuthHeaders applies the gateway header pair every vault-api
// request carries. The initiator header is misspelled "X-Gateway-Initator"
// on purpose: the server compares that exact name, and "correcting" it makes
// every request a 401. Both vault-api clients share this function so the pair
// cannot drift.
func setVaultAPIAuthHeaders(req *http.Request, secret, initiator string) {
	if secret == "" {
		return
	}
	req.Header.Set("X-Gateway-Secret", secret)
	req.Header.Set("X-Gateway-Initator", initiator)
}

// Acquire takes the claim for holder.
func (c *vaultAPIClaimClient) Acquire(
	ctx context.Context,
	target ClaimTarget,
	holder string,
	claimantTaskID string,
	ttlSeconds int,
) (*Claim, error) {
	if problem := claimantTaskIDError(target, claimantTaskID); problem != "" {
		return nil, errors.Wrapf(ctx, ErrClaimTargetInvalid, "acquire %s: %s",
			target.describe(), problem)
	}
	body := claimRequestBody{Holder: holder, TTLSeconds: ttlSeconds, TaskID: claimantTaskID}
	status, raw, err := c.do(ctx, http.MethodPost, target, body)
	if err != nil {
		return nil, err
	}
	if status == http.StatusConflict {
		return nil, heldError(ctx, raw)
	}
	if status != http.StatusCreated {
		return nil, statusError("acquire", target, status)
	}
	return decodeClaim(ctx, raw)
}

// Renew extends an existing lease.
func (c *vaultAPIClaimClient) Renew(
	ctx context.Context,
	target ClaimTarget,
	holder string,
	leaseToken string,
	claimantTaskID string,
	spawnedAt string,
	ttlSeconds int,
) (*Claim, error) {
	if holder == "" {
		return nil, errors.Wrapf(ctx, ErrClaimTargetInvalid, "renew %s: holder must not be empty",
			target.describe())
	}
	if problem := claimantTaskIDError(target, claimantTaskID); problem != "" {
		return nil, errors.Wrapf(ctx, ErrClaimTargetInvalid, "renew %s: %s",
			target.describe(), problem)
	}
	body := claimRequestBody{
		Holder:     holder,
		LeaseToken: leaseToken,
		TTLSeconds: ttlSeconds,
		TaskID:     claimantTaskID,
		SpawnedAt:  spawnedAt,
	}
	status, raw, err := c.doPath(ctx, http.MethodPost, target.renewPath(), target, body)
	if err != nil {
		return nil, err
	}
	if status == http.StatusConflict {
		return nil, errors.Wrapf(ctx, ErrLeaseLost, "renew %s", target.describe())
	}
	if status != http.StatusOK {
		return nil, statusError("renew", target, status)
	}
	return decodeClaim(ctx, raw)
}

// Release drops the claim.
func (c *vaultAPIClaimClient) Release(
	ctx context.Context,
	target ClaimTarget,
	leaseToken string,
) error {
	body := claimRequestBody{LeaseToken: leaseToken}
	status, _, err := c.do(ctx, http.MethodDelete, target, body)
	if err != nil {
		return err
	}
	if status == http.StatusConflict {
		return errors.Wrapf(ctx, ErrLeaseLost, "release %s", target.describe())
	}
	if status != http.StatusNoContent {
		return statusError("release", target, status)
	}
	return nil
}

// Read returns the current claim.
func (c *vaultAPIClaimClient) Read(ctx context.Context, target ClaimTarget) (*Claim, error) {
	status, raw, err := c.do(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound {
		return nil, errors.Wrapf(ctx, ErrClaimFree, "read %s", target.describe())
	}
	if status != http.StatusOK {
		return nil, statusError("read", target, status)
	}
	return decodeClaim(ctx, raw)
}

// List returns every claim, optionally narrowed to one holder.
//
// It is the one operation that has no target: it asks the server what exists
// rather than what is held on a named object. That is what a restarting
// executor needs — Recover must see the claims it left behind before it can
// re-adopt, fence or release them, and a key-at-a-time read cannot enumerate.
//
// holder empty lists every claim. The narrowing is a convenience the server
// applies; it is not an access boundary, which is the gateway secret's job.
func (c *vaultAPIClaimClient) List(ctx context.Context, holder string) ([]Claim, error) {
	path := "/api/v1/claims"
	if holder != "" {
		path += "?holder=" + url.QueryEscape(holder)
	}
	status, raw, err := c.doPath(ctx, http.MethodGet, path, ClaimTarget{}, nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		// The shared StatusError type, not a bespoke error: a caller matching
		// *StatusError to decide whether to retry must see a listing failure the
		// same way it sees an acquire failure.
		return nil, &StatusError{Action: "list", Target: "claims", Status: status}
	}
	var parsed claimListResponseBody
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, errors.Wrapf(ctx, err, "decode claim list response")
	}
	// Neither of these is fatal, and both are worth saying out loud.
	//
	// skipped counts refs under the claims prefix that are NOT addressable
	// claims. In practice these are the redrive streak keys
	// (claims/redrive/<taskid>/<phase>/<n>), which share the prefix but are
	// counters — the server is right to leave them out and they are not lost
	// leases. A non-zero count is therefore normal. It can also mean a claim key
	// whose shape this client cannot parse, and that IS worth knowing about,
	// which is why it is logged rather than dropped.
	//
	// total is the number of items in the response, so a mismatch with the
	// decoded length means the body did not arrive whole. Failing hard would
	// brick recovery on a heuristic; staying silent would let a partial listing
	// read as "this holder holds nothing", which is the one conclusion a
	// restarting executor must never draw by accident.
	if parsed.Skipped > 0 {
		glog.V(2).Infof(
			"claim list: %d refs under the claims prefix are not addressable claims "+
				"(redrive streak keys are expected here; any other shape is not)",
			parsed.Skipped,
		)
	}
	if parsed.Total != len(parsed.Items) {
		glog.Warningf(
			"claim list: server reported total=%d but sent %d items; treating the "+
				"listing as partial",
			parsed.Total,
			len(parsed.Items),
		)
	}
	claims := make([]Claim, 0, len(parsed.Items))
	for _, item := range parsed.Items {
		claim, err := claimFromResponse(ctx, item, false)
		if err != nil {
			return nil, err
		}
		claims = append(claims, *claim)
	}
	return claims, nil
}

// do issues one request against the target's own path.
func (c *vaultAPIClaimClient) do(
	ctx context.Context,
	method string,
	target ClaimTarget,
	body any,
) (int, []byte, error) {
	return c.doPath(ctx, method, target.path(), target, body)
}

// doPath issues one request and RETURNS THE BODY BYTES, not the response.
//
// ⚠️ This shape is deliberate and was a bug once. A per-request timeout
// context controls the entire lifetime of the request AND its response body,
// so returning *http.Response to a caller that reads it after this function
// returns means the deferred cancel() has already fired — every body not
// already buffered by the transport then fails with context.Canceled. Reading
// here, inside the context's lifetime, is what makes the cancel safe. A
// httptest server cannot reproduce the failure, because it buffers small
// bodies before Do returns; the bug would only have appeared in production.
func (c *vaultAPIClaimClient) doPath(
	ctx context.Context,
	method string,
	path string,
	target ClaimTarget,
	body any,
) (int, []byte, error) {
	if path == "" {
		return 0, nil, errors.Wrapf(
			ctx,
			ErrClaimTargetInvalid,
			"claim target %s",
			target.describe(),
		)
	}
	ctx, cancel := context.WithTimeout(ctx, RequestTimeout.Duration())
	defer cancel()

	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, nil, errors.Wrapf(ctx, err, "marshal %s body", target.describe())
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return 0, nil, errors.Wrapf(ctx, err, "create %s request for %s", method, target.describe())
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	c.setAuthHeaders(req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, errors.Wrapf(ctx, err, "%s %s", method, target.describe())
	}
	defer resp.Body.Close()
	glog.V(3).Infof(
		"vault-api claim %s %s status=%d", method, target.describe(), resp.StatusCode,
	)

	// LimitReader at cap+1 so an oversized body is detected rather than
	// silently truncated into a parse error that names the wrong cause.
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return resp.StatusCode, nil, errors.Wrapf(ctx, err, "read %s response", target.describe())
	}
	if len(raw) > maxResponseBytes {
		return resp.StatusCode, nil, errors.Wrapf(
			ctx,
			stderrors.New("response too large"),
			"%s %s exceeded %d bytes",
			method,
			target.describe(),
			maxResponseBytes,
		)
	}
	return resp.StatusCode, raw, nil
}

// heldError decodes a 409 claim_held body into a *ClaimHeldError. An
// unparsable lease_until FAILS rather than leaving the zero value: a zero
// LeaseUntil reads as "already expired" to any caller comparing against the
// clock, which is the opposite of what a held claim means.
func heldError(ctx context.Context, raw []byte) error {
	var parsed errorResponseBody
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return errors.Wrapf(ctx, ErrClaimHeld, "decode held body")
	}
	until, err := libtime.ParseDateTime(ctx, parsed.LeaseUntil)
	if err != nil {
		return errors.Wrapf(ctx, err, "parse held lease_until %q", parsed.LeaseUntil)
	}
	return &ClaimHeldError{Holder: parsed.Holder, LeaseUntil: *until}
}

// statusError builds a *StatusError naming the action, the target and the
// status. The body is not echoed: a server body can carry a holder or a token.
func statusError(action string, target ClaimTarget, status int) error {
	return &StatusError{Action: action, Target: target.describe(), Status: status}
}

// decodeClaim turns a claim response body into a Claim. Both lease_until and
// lease_token are REQUIRED: a response that omits either is schema drift or a
// truncated body, and returning a Claim with a zero lease or an empty token
// would hand the caller something that cannot be renewed or released.
func decodeClaim(ctx context.Context, raw []byte) (*Claim, error) {
	var parsed claimResponseBody
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, errors.Wrapf(ctx, err, "decode claim response")
	}
	return claimFromResponse(ctx, parsed, true)
}

// claimFromResponse validates one wire claim and converts it. It is shared by
// the single-claim routes and the listing, so both apply the same required-field
// rules — a listing item that silently defaulted a missing lease would be a
// claim a caller could neither renew nor trust.
func claimFromResponse(
	ctx context.Context,
	parsed claimResponseBody,
	strictLease bool,
) (*Claim, error) {
	if parsed.LeaseUntil == "" {
		return nil, errors.Wrapf(ctx, stderrors.New("missing lease_until"), "decode claim response")
	}
	if parsed.LeaseToken == "" {
		return nil, errors.Wrapf(ctx, stderrors.New("missing lease_token"), "decode claim response")
	}
	result := &Claim{
		Scope:      parsed.Scope,
		ID:         parsed.ID,
		Holder:     parsed.Holder,
		TaskID:     parsed.TaskID,
		LeaseToken: parsed.LeaseToken,
		SpawnedAt:  parsed.SpawnedAt,
	}
	until, err := libtime.ParseDateTime(ctx, parsed.LeaseUntil)
	if err != nil {
		// A single-claim route answers the caller about one claim it is about to
		// renew or release, so an unreadable lease is fatal there. A listing is
		// different: a restarting executor must still SEE a claim whose lease
		// nobody can read, because fencing it is the only way to clear it.
		if strictLease {
			return nil, errors.Wrapf(
				ctx,
				ErrLeaseUnreadable,
				"parse lease_until %q: %v",
				parsed.LeaseUntil,
				err,
			)
		}
		result.LeaseUnreadable = true
		return result, nil
	}
	result.LeaseUntil = *until
	if parsed.RenewBefore != "" {
		before, err := libtime.ParseDateTime(ctx, parsed.RenewBefore)
		if err != nil {
			return nil, errors.Wrapf(ctx, err, "parse renew_before %q", parsed.RenewBefore)
		}
		result.RenewBefore = *before
	}
	return result, nil
}
