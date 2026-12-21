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

package constants

import (
	"fmt"

	"k8s.io/apimachinery/pkg/util/validation"
)

// ResolveCliqueLabel validates the configured Node label key that carries
// clique identity and applies DefaultCliqueLabel when nothing is configured.
func ResolveCliqueLabel(configured string) (string, error) {
	if configured == "" {
		configured = DefaultCliqueLabel
	}
	if problems := validation.IsQualifiedName(configured); len(problems) != 0 {
		return "", fmt.Errorf("%s=%q is not a valid Kubernetes label key: %s", CliqueLabelEnv, configured, problems[0])
	}
	return configured, nil
}
