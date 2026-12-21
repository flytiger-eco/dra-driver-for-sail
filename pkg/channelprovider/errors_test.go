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

package channelprovider

import (
	"errors"
	"fmt"
	"testing"
)

func TestErrorClassification(t *testing.T) {
	cause := errors.New("socket closed")
	err := fmt.Errorf("prepare failed: %w", WrapError(ErrorCodeUnavailable, "provider connection lost", cause))

	if !errors.Is(err, cause) {
		t.Fatal("classified error does not preserve its cause")
	}
	code, ok := ErrorCodeOf(err)
	if !ok || code != ErrorCodeUnavailable {
		t.Fatalf("ErrorCodeOf() = %q, %t; want %q, true", code, ok, ErrorCodeUnavailable)
	}
	if !IsRetryable(err) {
		t.Fatal("Unavailable error must be retryable")
	}
	if IsRetryable(NewError(ErrorCodeStaleTopology, "driver major changed")) {
		t.Fatal("StaleTopology error must not retry against the same startup snapshot")
	}
	if IsRetryable(NewError(ErrorCodeInvalidArgument, "invalid channel")) {
		t.Fatal("InvalidArgument error must not be retryable")
	}
}
