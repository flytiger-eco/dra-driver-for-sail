/*
Copyright 2026 flytiger.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package nodeplugin

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/channelprovider"

	"golang.org/x/time/rate"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
)

// permanentError marks an operation error which cannot be fixed by repeating
// the same prepare or unprepare request. Unmarked errors are retried because
// filesystem, API, and lock failures can all be transient.
// Provider errors use their own stable classification.
type permanentError struct {
	err error
}

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

func permanent(err error) error {
	return &permanentError{err: err}
}

func retryable(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var permanentErr *permanentError
	if errors.As(err, &permanentErr) {
		return false
	}
	if _, classified := channelprovider.ErrorCodeOf(err); classified {
		return channelprovider.IsRetryable(err)
	}
	return true
}

func retryTimeoutError(contextErr, lastErr error) error {
	if lastErr == nil {
		return fmt.Errorf("ResourceClaim operation retry deadline reached: %w", contextErr)
	}
	return fmt.Errorf("ResourceClaim operation retry deadline reached: %w (last error: %v)", contextErr, lastErr)
}

// retryClaimOperations tries every pending UID before backing off, so one
// transient failure cannot prevent the rest of the batch from progressing.
// Completed UIDs are never repeated. Both node operations share this sequential
// policy: 45s total, exponential backoff, and a bounded retry rate per RPC.
func retryClaimOperations(
	ctx context.Context,
	uids []types.UID,
	op func(context.Context, types.UID) error,
) map[types.UID]error {
	errs := make(map[types.UID]error, len(uids))
	pending := make([]types.UID, 0, len(uids))
	for _, uid := range uids {
		if _, seen := errs[uid]; !seen {
			errs[uid] = nil
			pending = append(pending, uid)
		}
	}
	if len(pending) == 0 {
		return errs
	}

	retryCtx, cancel := context.WithTimeout(ctx, resourceClaimRetryMaxTimeout)
	defer cancel()
	limiter := rate.NewLimiter(5, 10)
	backoff := 250 * time.Millisecond
	for round := 0; len(pending) > 0 && retryCtx.Err() == nil; round++ {
		next := make([]types.UID, 0, len(pending))
		for i, uid := range pending {
			var delay time.Duration
			if round > 0 {
				// Reserve does not reject a delay which reaches the deadline;
				// cancellation stays the single source of timeout results.
				delay = limiter.Reserve().Delay()
			}
			if err := waitForRetry(retryCtx, delay); err != nil {
				next = append(next, pending[i:]...)
				break
			}
			err := op(retryCtx, uid)
			errs[uid] = err
			if retryable(err) {
				next = append(next, uid)
				klog.FromContext(retryCtx).V(4).Info("retrying ResourceClaim operation", "uid", uid, "attempt", round+1, "error", err)
			}
		}
		pending = next
		if len(pending) == 0 || waitForRetry(retryCtx, backoff) != nil {
			break
		}
		backoff = min(backoff*2, 3*time.Second)
	}
	for _, uid := range pending {
		errs[uid] = retryTimeoutError(retryCtx.Err(), errs[uid])
	}
	return errs
}

func waitForRetry(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}
