/*
Copyright 2026.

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

package common

import "testing"

func TestResolveOADPNamespace(t *testing.T) {
	tests := []struct {
		name           string
		flagValue      string
		flagSet        bool
		watchNamespace string
		want           string
		wantErr        bool
	}{
		{
			name: "nothing set uses default",
			want: DefaultOADPNamespace,
		},
		{
			name:           "WATCH_NAMESPACE used when flag not set",
			watchNamespace: "custom-adp",
			want:           "custom-adp",
		},
		{
			name:           "explicit flag wins over WATCH_NAMESPACE",
			flagValue:      "flag-adp",
			flagSet:        true,
			watchNamespace: "custom-adp",
			want:           "flag-adp",
		},
		{
			name:      "explicit flag without WATCH_NAMESPACE",
			flagValue: "flag-adp",
			flagSet:   true,
			want:      "flag-adp",
		},
		{
			name:    "explicitly empty flag is an error",
			flagSet: true,
			wantErr: true,
		},
		{
			name:           "explicitly empty flag is an error even with WATCH_NAMESPACE",
			flagSet:        true,
			watchNamespace: "custom-adp",
			wantErr:        true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ResolveOADPNamespace(tt.flagValue, tt.flagSet, tt.watchNamespace)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got namespace %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestIsOADPNamespace(t *testing.T) {
	tests := []struct {
		name          string
		namespace     string
		oadpNamespace string
		want          bool
	}{
		{"same namespace", "openshift-adp", "openshift-adp", true},
		{"tenant namespace", "tenant-a", "openshift-adp", false},
		{"empty object namespace", "", "openshift-adp", false},
		{"empty OADP namespace never matches", "", "", false},
		{"empty OADP namespace does not match any namespace", "tenant-a", "", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsOADPNamespace(tt.namespace, tt.oadpNamespace); got != tt.want {
				t.Errorf("IsOADPNamespace(%q, %q) = %v, want %v", tt.namespace, tt.oadpNamespace, got, tt.want)
			}
		})
	}
}
