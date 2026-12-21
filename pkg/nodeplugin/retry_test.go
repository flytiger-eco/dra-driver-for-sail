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
	"slices"
	"testing"
	"time"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/channelprovider"

	"k8s.io/apimachinery/pkg/types"
)

func TestRetryClaimOperationsDoesNotBlockOtherClaimsBehindRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	retryingUID := types.UID("retrying")
	successfulUID := types.UID("successful")
	var calls []types.UID

	errs := retryClaimOperations(ctx, []types.UID{retryingUID, successfulUID}, func(_ context.Context, uid types.UID) error {
		calls = append(calls, uid)
		if uid == retryingUID {
			return errors.New("temporary failure")
		}
		cancel()
		return nil
	})

	if !slices.Equal(calls, []types.UID{retryingUID, successfulUID}) {
		t.Fatalf("operation calls = %v, want the successful claim processed before the retry", calls)
	}
	if !errors.Is(errs[retryingUID], context.Canceled) {
		t.Fatalf("retrying claim error = %v, want context cancellation", errs[retryingUID])
	}
	if err := errs[successfulUID]; err != nil {
		t.Fatalf("successful claim error = %v, want nil", err)
	}
}

func TestRetryClaimOperationsDoesNotRepeatTerminalResults(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	invalid := channelprovider.NewError(channelprovider.ErrorCodeInvalidArgument, "bad channel")
	calls := map[types.UID]int{}
	errs := retryClaimOperations(ctx, []types.UID{"retry", "success", "invalid", "retry"}, func(_ context.Context, uid types.UID) error {
		calls[uid]++
		if uid == "retry" && calls[uid] == 1 {
			return errors.New("transient failure")
		}
		if uid == "invalid" {
			return invalid
		}
		return nil
	})
	if calls["retry"] != 2 || calls["success"] != 1 || calls["invalid"] != 1 {
		t.Fatalf("operation calls = %v, want retry=2, success=1, invalid=1", calls)
	}
	if len(errs) != 3 || errs["retry"] != nil || errs["success"] != nil || !errors.Is(errs["invalid"], invalid) {
		t.Fatalf("terminal results = %v", errs)
	}
}

func TestRetryClaimOperationsReportsDeadlineWhileRateLimited(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 350*time.Millisecond)
	defer cancel()
	uids := make([]types.UID, 32)
	for i := range uids {
		uids[i] = types.UID(fmt.Sprintf("claim-%d", i))
	}
	calls := map[types.UID]int{}
	errs := retryClaimOperations(ctx, uids, func(_ context.Context, uid types.UID) error {
		calls[uid]++
		if calls[uid] == 1 {
			return errors.New("transient failure")
		}
		return nil
	})
	completed, timedOut := 0, 0
	for _, uid := range uids {
		err, exists := errs[uid]
		if !exists {
			t.Fatalf("missing result for %s", uid)
		}
		switch {
		case err == nil && calls[uid] == 2:
			completed++
		case errors.Is(err, context.DeadlineExceeded):
			timedOut++
		default:
			t.Fatalf("claim %s: calls=%d, error=%v", uid, calls[uid], err)
		}
	}
	if completed == 0 || timedOut == 0 {
		t.Fatalf("completed=%d, timed out=%d; want preserved successes and bounded retries", completed, timedOut)
	}
}

func TestRetryClaimOperationsCanceledBeforeStartReportsEveryClaim(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	uids := []types.UID{"first", "second"}
	calls := 0

	errs := retryClaimOperations(ctx, uids, func(context.Context, types.UID) error {
		calls++
		return nil
	})

	if calls != 0 {
		t.Fatalf("operation calls = %d, want none for an already canceled request", calls)
	}
	for _, uid := range uids {
		if !errors.Is(errs[uid], context.Canceled) {
			t.Errorf("claim %s error = %v, want context cancellation", uid, errs[uid])
		}
	}
}

func TestRetryClaimOperationsQueuesEachUIDOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	uid := types.UID("duplicate")
	calls := 0

	errs := retryClaimOperations(ctx, []types.UID{uid, uid}, func(context.Context, types.UID) error {
		calls++
		return nil
	})

	if calls != 1 {
		t.Fatalf("operation calls = %d, want one call for a duplicate UID", calls)
	}
	if err := errs[uid]; err != nil {
		t.Fatalf("claim error = %v, want nil", err)
	}
}
