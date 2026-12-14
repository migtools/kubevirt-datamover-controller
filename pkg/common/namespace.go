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

import "fmt"

const (
	// DefaultOADPNamespace is the namespace OADP is installed into by default.
	DefaultOADPNamespace = "openshift-adp"

	// EnvWatchNamespace is set by the OADP operator on the controller
	// Deployment to the namespace OADP is installed into.
	EnvWatchNamespace = "WATCH_NAMESPACE"
)

// ResolveOADPNamespace returns the namespace the controller treats as the OADP
// namespace. An explicitly set --oadp-namespace flag wins, then the
// WATCH_NAMESPACE value set by the OADP operator, then DefaultOADPNamespace.
//
// An empty result is an error. The controller must never run without a
// concrete OADP namespace, because that namespace is the only place where
// DataUploads and DataDownloads are trusted (see IsOADPNamespace).
func ResolveOADPNamespace(flagValue string, flagSet bool, watchNamespace string) (string, error) {
	ns := DefaultOADPNamespace
	switch {
	case flagSet:
		ns = flagValue
	case watchNamespace != "":
		ns = watchNamespace
	}
	if ns == "" {
		return "", fmt.Errorf("OADP namespace must not be empty")
	}
	return ns, nil
}

// IsOADPNamespace reports whether namespace is the OADP namespace.
//
// Velero only creates DataUploads and DataDownloads in its own namespace. The
// same CRDs are also writable by namespace admins and editors elsewhere (OLMv0
// aggregates them into the built-in admin/edit roles), so an object in any
// other namespace is user-created and must be ignored. Acting on it would let
// a namespace-scoped user point the datamover at VMs, PVCs and backup storage
// they have no access to. An empty oadpNamespace never matches.
func IsOADPNamespace(namespace, oadpNamespace string) bool {
	return oadpNamespace != "" && namespace == oadpNamespace
}
