// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package lock

import (
	"bytes"
	"context"
	"encoding/json"
	stderrors "errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/bborbe/errors"
	"github.com/golang/glog"
)

// maxResponseBytes caps a response body read. A lock response is a few hundred
// bytes; the cap exists so a misbehaving API, or a proxy returning an HTML
// error page, cannot stream an unbounded value into memory.
const maxResponseBytes = 1024 * 1024

// Typed lock errors. Each names a distinct server answer, so a caller can act
// on them without parsing a body.
var (
	// ErrLockHeld is returned when another holder owns the task-file lock. The
	// returned *HeldError carries the holder's lock id, end time and keys.
	ErrLockHeld = stderrors.New("lock held")
	// ErrLockConflict is returned when the lock write conflicts with a
	// concurrent change, or a 409 carries an unknown or unparsable code.
	ErrLockConflict = stderrors.New("lock conflict")
	// ErrLockIDMismatch is returned when a release names a lock id that is no
	// longer the lock in the task file.
	ErrLockIDMismatch = stderrors.New("lock id mismatch")
	// ErrLockNotFound is returned when the task file does not exist.
	ErrLockNotFound = stderrors.New("lock not found")
	// ErrLockBadRequest is returned when the server refuses the request shape.
	ErrLockBadRequest = stderrors.New("lock bad request")
	// ErrLockUnavailable is returned on a 503, a timeout, a transport error, an
	// unparseable response body, or any other unexpected status.
	ErrLockUnavailable = stderrors.New("lock unavailable")
)

// HeldError names the holder of a lock that could not be taken. It wraps
// ErrLockHeld so callers can test with errors.Is and still report who blocked
// them.
type HeldError struct {
	LockID         string
	LockValidUntil string
	LockKeys       []string
}

func (e *HeldError) Error() string {
	return "lock held by " + e.LockID + " until " + e.LockValidUntil
}

// Unwrap makes errors.Is(err, ErrLockHeld) true for every held answer.
func (e *HeldError) Unwrap() error { return ErrLockHeld }

//counterfeiter:generate -o ../../mocks/lock_client.go --fake-name FakeLockClient . Client

// Client is the vault-api lock contract: take, check and release a task-file lock.
type Client interface {
	Take(ctx context.Context, taskID string, lock Lock) (*State, error)
	Check(ctx context.Context, taskID string) (*State, error)
	Release(ctx context.Context, taskID string, lockID string) error
}

// NewClient creates a Client for the vault API at baseURL. gatewaySecret empty
// means no auth headers are sent. The secret is held in memory only and must
// never appear in a log line or an error string.
func NewClient(baseURL, gatewaySecret, gatewayInitiator string) Client {
	return &lockClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		// Never follow a redirect: the gateway headers (X-Gateway-Secret and
		// X-Gateway-Initator) would otherwise be copied to another host. A 3xx
		// is returned to the caller as ErrLockUnavailable.
		httpClient: &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		gatewaySecret:    gatewaySecret,
		gatewayInitiator: gatewayInitiator,
	}
}

type lockClient struct {
	baseURL          string
	httpClient       *http.Client
	gatewaySecret    string
	gatewayInitiator string
}

type takeRequestBody struct {
	LockCluster    string   `json:"lock_cluster"`
	LockJob        string   `json:"lock_job"`
	LockID         string   `json:"lock_id"`
	LockValidUntil string   `json:"lock_valid_until"`
	LockKeys       []string `json:"lock_keys"`
}

type stateResponseBody struct {
	TaskID         string `json:"task_id"`
	Path           string `json:"path"`
	LockID         string `json:"lock_id"`
	LockValidUntil string `json:"lock_valid_until"`
	LockJob        string `json:"lock_job"`
	Status         string `json:"status"`
	Phase          string `json:"phase"`
	HeadSHA        string `json:"head_sha"`
}

type lockConflictBody struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	LockID         string   `json:"lock_id"`
	LockValidUntil string   `json:"lock_valid_until"`
	LockKeys       []string `json:"lock_keys"`
}

func (c *lockClient) setAuthHeaders(req *http.Request) {
	if c.gatewaySecret == "" {
		return
	}
	req.Header.Set("X-Gateway-Secret", c.gatewaySecret)
	// The initiator header is misspelled on purpose: the server compares this
	// exact name, and "correcting" it makes every request a 401.
	req.Header.Set("X-Gateway-Initator", c.gatewayInitiator)
}

func lockPath(taskID string) string {
	return "/api/v1/tasks/" + url.PathEscape(taskID) + "/lock"
}

// validateLockTaskID refuses task ids that url.PathEscape leaves as a path
// segment resolving elsewhere ("." and "..").
func validateLockTaskID(ctx context.Context, taskID string) error {
	if taskID == "." || taskID == ".." {
		return errors.Wrapf(ctx, ErrLockBadRequest, "invalid task id %q", taskID)
	}
	return nil
}

// Take takes the task-file lock.
func (c *lockClient) Take(ctx context.Context, taskID string, lock Lock) (*State, error) {
	if err := validateLockTaskID(ctx, taskID); err != nil {
		return nil, err
	}
	keys := lock.Keys
	if keys == nil {
		keys = []string{}
	}
	body := takeRequestBody{
		LockCluster:    lock.Cluster,
		LockJob:        lock.Job,
		LockID:         lock.ID,
		LockValidUntil: lock.ValidUntil.UTC().Format(time.RFC3339),
		LockKeys:       keys,
	}
	status, raw, err := c.doRequest(ctx, http.MethodPost, lockPath(taskID), body, TakeTimeout)
	if err != nil {
		return nil, err
	}
	switch status {
	case http.StatusOK:
		state, err := decodeState(ctx, raw)
		if err != nil {
			return nil, err
		}
		if state.LockID == "" {
			return nil, errors.Wrapf(
				ctx, ErrLockUnavailable,
				"take lock task %s answered 200 without lock_id", taskID,
			)
		}
		return state, nil
	case http.StatusConflict:
		return nil, decodeTakeConflict(ctx, raw)
	case http.StatusUnprocessableEntity, http.StatusBadRequest:
		return nil, errors.Wrapf(
			ctx, ErrLockBadRequest, "take lock task %s answered %d", taskID, status,
		)
	case http.StatusNotFound:
		return nil, errors.Wrapf(
			ctx, ErrLockNotFound, "take lock task %s answered %d", taskID, status,
		)
	default:
		return nil, errors.Wrapf(
			ctx, ErrLockUnavailable, "take lock task %s answered %d", taskID, status,
		)
	}
}

// Check reads the task file's lock and task state.
func (c *lockClient) Check(ctx context.Context, taskID string) (*State, error) {
	if err := validateLockTaskID(ctx, taskID); err != nil {
		return nil, err
	}
	status, raw, err := c.doRequest(ctx, http.MethodGet, lockPath(taskID), nil, CheckTimeout)
	if err != nil {
		return nil, err
	}
	switch status {
	case http.StatusOK:
		return decodeState(ctx, raw)
	case http.StatusNotFound:
		return nil, errors.Wrapf(
			ctx, ErrLockNotFound, "check lock task %s answered %d", taskID, status,
		)
	case http.StatusBadRequest:
		return nil, errors.Wrapf(
			ctx, ErrLockBadRequest, "check lock task %s answered %d", taskID, status,
		)
	default:
		return nil, errors.Wrapf(
			ctx, ErrLockUnavailable, "check lock task %s answered %d", taskID, status,
		)
	}
}

// Release releases the task-file lock by id.
func (c *lockClient) Release(ctx context.Context, taskID string, lockID string) error {
	if err := validateLockTaskID(ctx, taskID); err != nil {
		return err
	}
	path := lockPath(taskID) + "?lock_id=" + url.QueryEscape(lockID)
	status, raw, err := c.doRequest(ctx, http.MethodDelete, path, nil, TakeTimeout)
	if err != nil {
		return errors.Wrapf(ctx, err, "release lock task %s lock_id %s", taskID, lockID)
	}
	switch status {
	case http.StatusOK:
		return nil
	case http.StatusConflict:
		return decodeReleaseConflict(ctx, raw)
	case http.StatusBadRequest:
		return errors.Wrapf(
			ctx, ErrLockBadRequest,
			"release lock task %s lock_id %s answered %d", taskID, lockID, status,
		)
	case http.StatusNotFound:
		return errors.Wrapf(
			ctx, ErrLockNotFound,
			"release lock task %s lock_id %s answered %d", taskID, lockID, status,
		)
	default:
		return errors.Wrapf(
			ctx, ErrLockUnavailable,
			"release lock task %s lock_id %s answered %d", taskID, lockID, status,
		)
	}
}

// doRequest issues one request and returns the status and body bytes. The body
// is read inside the per-request context's lifetime so the deferred cancel
// cannot cancel a caller's later read.
func (c *lockClient) doRequest(
	ctx context.Context,
	method string,
	path string,
	body any,
	timeout time.Duration,
) (int, []byte, error) {
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, nil, errors.Wrapf(
				reqCtx, ErrLockUnavailable, "marshal %s body: %v", method, err,
			)
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(reqCtx, method, c.baseURL+path, reader)
	if err != nil {
		return 0, nil, errors.Wrapf(
			reqCtx, ErrLockUnavailable, "create %s request: %v", method, err,
		)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	c.setAuthHeaders(req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, errors.Wrapf(
			reqCtx, ErrLockUnavailable, "%s lock request failed: %v", method, err,
		)
	}
	defer resp.Body.Close()
	glog.V(3).Infof("vault-api lock %s %s status=%d", method, path, resp.StatusCode)

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return resp.StatusCode, nil, errors.Wrapf(
			reqCtx, ErrLockUnavailable, "read %s response: %v", method, err,
		)
	}
	if len(raw) > maxResponseBytes {
		return resp.StatusCode, nil, errors.Wrapf(
			reqCtx, ErrLockUnavailable, "%s response exceeded %d bytes", method, maxResponseBytes,
		)
	}
	return resp.StatusCode, raw, nil
}

func decodeState(ctx context.Context, raw []byte) (*State, error) {
	var parsed stateResponseBody
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, errors.Wrapf(ctx, ErrLockUnavailable, "decode lock response: %v", err)
	}
	return &State{
		TaskID:         parsed.TaskID,
		Path:           parsed.Path,
		LockID:         parsed.LockID,
		LockValidUntil: parsed.LockValidUntil,
		LockJob:        parsed.LockJob,
		Status:         parsed.Status,
		Phase:          parsed.Phase,
		HeadSHA:        parsed.HeadSHA,
	}, nil
}

func decodeTakeConflict(ctx context.Context, raw []byte) error {
	var parsed lockConflictBody
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return errors.Wrapf(ctx, ErrLockConflict, "decode lock conflict body")
	}
	if parsed.Error.Code == "LOCK_HELD" {
		return &HeldError{
			LockID:         parsed.LockID,
			LockValidUntil: parsed.LockValidUntil,
			LockKeys:       parsed.LockKeys,
		}
	}
	return errors.Wrapf(ctx, ErrLockConflict, "lock conflict code %q", parsed.Error.Code)
}

func decodeReleaseConflict(ctx context.Context, raw []byte) error {
	var parsed lockConflictBody
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return errors.Wrapf(ctx, ErrLockConflict, "decode release conflict body")
	}
	if parsed.Error.Code == "LOCK_ID_MISMATCH" {
		return errors.Wrapf(ctx, ErrLockIDMismatch, "release lock answered LOCK_ID_MISMATCH")
	}
	return errors.Wrapf(ctx, ErrLockConflict, "release lock conflict code %q", parsed.Error.Code)
}
