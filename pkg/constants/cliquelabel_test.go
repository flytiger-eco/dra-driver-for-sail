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

import "testing"

func TestResolveCliqueLabel(t *testing.T) {
	got, err := ResolveCliqueLabel("")
	if err != nil || got != DefaultCliqueLabel {
		t.Fatalf("ResolveCliqueLabel(\"\") = %q, %v, want %q", got, err, DefaultCliqueLabel)
	}
	got, err = ResolveCliqueLabel("example.com/custom-clique")
	if err != nil || got != "example.com/custom-clique" {
		t.Fatalf("ResolveCliqueLabel(custom) = %q, %v", got, err)
	}
	if _, err := ResolveCliqueLabel("not a label key"); err == nil {
		t.Fatal("ResolveCliqueLabel() accepted an invalid label key")
	}
}
