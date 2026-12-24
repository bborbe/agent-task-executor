// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package lock

import (
	"context"
	"regexp"
	"strconv"
	"strings"

	"github.com/bborbe/errors"
)

// repoKeyedTaskTypes are the task types that share one lock key per repository
// instead of one key per task id. A pr-review is deliberately absent: it is
// keyed per pull request when its body names one, and by its task id when it
// does not.
var repoKeyedTaskTypes = map[string]bool{
	"update-go": true,
	"release":   true,
	"build-fix": true,
}

// pullRequestLinePattern matches a standalone pull-request URL line for any
// owner/repo. The owner and repo are compared case-insensitively afterwards,
// exactly as the claim-key derivation does.
var pullRequestLinePattern = regexp.MustCompile(
	`^https://github\.com/([^/]+)/([^/]+)/pull/([0-9]{1,10})$`,
)

// DeriveKeys maps a task to the lock keys it covers. The first key is always
// the task key; a pr-review with a standalone pull-request URL adds its PR key,
// a repository-keyed task type adds its repo key, and every other type carries
// only the task key. The fallback result reports a pr-review whose body carried
// no usable pull-request URL.
func DeriveKeys(
	ctx context.Context,
	taskType string,
	taskID string,
	owner string,
	repo string,
	body string,
) ([]string, bool, error) {
	if err := validateLockComponent(ctx, "task id", taskID); err != nil {
		return nil, false, err
	}
	keys := []string{"task/" + taskID}
	if taskType == "pr-review" {
		return derivePRKeys(ctx, keys, owner, repo, body)
	}
	if repoKeyedTaskTypes[taskType] {
		repoKey, err := deriveRepoKey(ctx, owner, repo)
		if err != nil {
			return nil, false, err
		}
		keys = append(keys, repoKey)
	}
	return keys, false, nil
}

// derivePRKeys appends the per-pull-request key when body names one, and
// reports fallback when it does not.
func derivePRKeys(
	ctx context.Context,
	keys []string,
	owner string,
	repo string,
	body string,
) ([]string, bool, error) {
	owner = strings.ToLower(owner)
	repo = strings.ToLower(repo)
	number, found := pullRequestNumberFromBody(owner, repo, body)
	if !found {
		return keys, true, nil
	}
	if err := validateLockComponent(ctx, "owner", owner); err != nil {
		return nil, false, errors.Wrapf(ctx, err, "derive pr lock key")
	}
	if err := validateLockComponent(ctx, "repo", repo); err != nil {
		return nil, false, errors.Wrapf(ctx, err, "derive pr lock key")
	}
	if err := validateLockComponent(ctx, "pull request number", number); err != nil {
		return nil, false, errors.Wrapf(ctx, err, "derive pr lock key")
	}
	keys = append(keys, "pr/"+owner+"/"+repo+"/"+number)
	return keys, false, nil
}

// deriveRepoKey returns the repository lock key for a repo-keyed task type.
func deriveRepoKey(ctx context.Context, owner string, repo string) (string, error) {
	owner = strings.ToLower(owner)
	repo = strings.ToLower(repo)
	if err := validateLockComponent(ctx, "owner", owner); err != nil {
		return "", err
	}
	if err := validateLockComponent(ctx, "repo", repo); err != nil {
		return "", err
	}
	return "repo/" + owner + "/" + repo, nil
}

// pullRequestNumberFromBody returns the first standalone pull-request URL in
// body that names owner/repo, with the number in canonical decimal form.
func pullRequestNumberFromBody(owner, repo, body string) (string, bool) {
	if owner == "" || repo == "" {
		return "", false
	}
	for _, line := range strings.Split(body, "\n") {
		matches := pullRequestLinePattern.FindStringSubmatch(strings.TrimSpace(line))
		if matches == nil {
			continue
		}
		if !strings.EqualFold(matches[1], owner) || !strings.EqualFold(matches[2], repo) {
			continue
		}
		value, err := strconv.Atoi(matches[3])
		if err != nil || value < 1 {
			continue
		}
		return strconv.Itoa(value), true
	}
	return "", false
}

// validateLockComponent rejects a value that must not appear in a lock key
// path. It mirrors the claim-key validation, duplicated so the two packages
// stay independent.
func validateLockComponent(ctx context.Context, name, value string) error {
	switch {
	case value == "":
		return errors.Errorf(ctx, "lock %s must not be empty", name)
	case strings.Contains(value, "/"):
		return errors.Errorf(ctx, "lock %s must not contain %q", name, "/")
	case strings.Contains(value, ".."):
		return errors.Errorf(ctx, "lock %s must not contain %q", name, "..")
	case strings.HasPrefix(value, "."):
		return errors.Errorf(ctx, "lock %s must not start with %q", name, ".")
	case strings.HasSuffix(value, ".lock"):
		return errors.Errorf(ctx, "lock %s must not end with %q", name, ".lock")
	}
	for _, r := range value {
		if !isSafeLockRune(r) {
			return errors.Errorf(ctx, "lock %s contains invalid character %q", name, r)
		}
	}
	return nil
}

// isSafeLockRune reports whether r is allowed in a lock key component.
func isSafeLockRune(r rune) bool {
	return (r >= 'A' && r <= 'Z') ||
		(r >= 'a' && r <= 'z') ||
		(r >= '0' && r <= '9') ||
		r == '.' || r == '_' || r == '-'
}
