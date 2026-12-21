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
)

// ErrorCode classifies provider failures for the kubelet plugin.
type ErrorCode string

const (
	ErrorCodeUnavailable     ErrorCode = "Unavailable"
	ErrorCodeStaleTopology   ErrorCode = "StaleTopology"
	ErrorCodeInvalidArgument ErrorCode = "InvalidArgument"
)

// Error is a provider failure with a stable machine-readable code.
type Error struct {
	Code    ErrorCode
	Message string
	Cause   error
}

func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	switch {
	case e.Message != "" && e.Cause != nil:
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.Cause)
	case e.Message != "":
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	case e.Cause != nil:
		return fmt.Sprintf("%s: %v", e.Code, e.Cause)
	default:
		return string(e.Code)
	}
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// NewError creates a classified provider error.
func NewError(code ErrorCode, message string) error {
	return &Error{Code: code, Message: message}
}

// WrapError classifies an underlying provider error.
func WrapError(code ErrorCode, message string, cause error) error {
	if cause == nil {
		return NewError(code, message)
	}
	return &Error{Code: code, Message: message, Cause: cause}
}

// ErrorCodeOf returns the provider error code, if the error chain contains
// one.
func ErrorCodeOf(err error) (ErrorCode, bool) {
	var providerErr *Error
	if !errors.As(err, &providerErr) {
		return "", false
	}
	return providerErr.Code, true
}

// IsRetryable reports whether another attempt on the same provider instance can
// succeed. StaleTopology requires resolving the changed startup snapshot instead
// of repeating the request. The caller is responsible for bounded retries.
func IsRetryable(err error) bool {
	code, ok := ErrorCodeOf(err)
	if !ok {
		return false
	}
	return code == ErrorCodeUnavailable
}
