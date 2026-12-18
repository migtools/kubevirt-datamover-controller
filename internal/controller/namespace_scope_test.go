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

package controller

// These tests cover the namespace boundary for DataUploads and DataDownloads.
// Velero only creates them in the OADP namespace, but the CRDs are also
// writable by namespace admins/editors elsewhere through OLMv0 role
// aggregation. Objects outside the OADP namespace must never be acted on,
// otherwise a namespace-scoped user can point the datamover at VMs and backup
// storage they have no access to.

import (
	"context"
	"testing"

	"github.com/go-logr/logr"
	"github.com/migtools/kubevirt-datamover-controller/pkg/common"
	velerov2alpha1 "github.com/vmware-tanzu/velero/pkg/apis/velero/v2alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubevirtcorev1 "kubevirt.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

const (
	scopeTestOADPNamespace   = "openshift-adp"
	scopeTestTenantNamespace = "tenant-a"
	scopeTestVictimNamespace = "victim"
)

func scopeTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := velerov2alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := kubevirtcorev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

// runningCBTVM returns a VM that passes backup validation, so that a missing
// namespace check would let the DataUpload move forward.
func runningCBTVM() *kubevirtcorev1.VirtualMachine {
	return &kubevirtcorev1.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{Name: "victim-vm", Namespace: scopeTestVictimNamespace},
		Status: kubevirtcorev1.VirtualMachineStatus{
			PrintableStatus: kubevirtcorev1.VirtualMachineStatusRunning,
			ChangedBlockTracking: &kubevirtcorev1.ChangedBlockTrackingStatus{
				State: kubevirtcorev1.ChangedBlockTrackingEnabled,
			},
		},
	}
}

func vmAnnotations() map[string]string {
	return map[string]string{
		common.AnnotationVMName:      "victim-vm",
		common.AnnotationVMNamespace: scopeTestVictimNamespace,
	}
}

func scopeTestDataUpload(namespace string) *velerov2alpha1.DataUpload {
	return &velerov2alpha1.DataUpload{
		ObjectMeta: metav1.ObjectMeta{Name: "du", Namespace: namespace, Annotations: vmAnnotations()},
		Spec: velerov2alpha1.DataUploadSpec{
			DataMover:             common.DataMoverKubeVirt,
			SourceNamespace:       scopeTestVictimNamespace,
			BackupStorageLocation: "default",
		},
	}
}

func scopeTestDataDownload(namespace string) *velerov2alpha1.DataDownload {
	return &velerov2alpha1.DataDownload{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "dd",
			Namespace:   namespace,
			Annotations: vmAnnotations(),
			Labels:      map[string]string{common.LabelVeleroBackupName: "some-backup"},
		},
		Spec: velerov2alpha1.DataDownloadSpec{
			DataMover:             common.DataMoverKubeVirt,
			SourceNamespace:       scopeTestVictimNamespace,
			BackupStorageLocation: "default",
			TargetVolume: velerov2alpha1.TargetVolumeSpec{
				Namespace: scopeTestTenantNamespace,
				PVC:       "stolen-disk",
			},
		},
	}
}

// failOnAPICalls fails the test if the reconciler touches the API server at
// all. An ignored object must not cause any reads or writes.
func failOnAPICalls(t *testing.T) interceptor.Funcs {
	t.Helper()
	return interceptor.Funcs{
		Get: func(_ context.Context, _ client.WithWatch, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
			t.Errorf("unexpected Get of %T %s", obj, key)
			return nil
		},
		List: func(_ context.Context, _ client.WithWatch, list client.ObjectList, _ ...client.ListOption) error {
			t.Errorf("unexpected List of %T", list)
			return nil
		},
		Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
			t.Errorf("unexpected Create of %T %s/%s", obj, obj.GetNamespace(), obj.GetName())
			return nil
		},
		Update: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.UpdateOption) error {
			t.Errorf("unexpected Update of %T %s/%s", obj, obj.GetNamespace(), obj.GetName())
			return nil
		},
		Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
			t.Errorf("unexpected Patch of %T %s/%s", obj, obj.GetNamespace(), obj.GetName())
			return nil
		},
		SubResourceUpdate: func(_ context.Context, _ client.Client, _ string, obj client.Object, _ ...client.SubResourceUpdateOption) error {
			t.Errorf("unexpected status Update of %T %s/%s", obj, obj.GetNamespace(), obj.GetName())
			return nil
		},
	}
}

func TestDataUploadReconcile_IgnoresObjectsOutsideOADPNamespace(t *testing.T) {
	tests := []struct {
		name          string
		duNamespace   string
		oadpNamespace string
	}{
		{"tenant namespace", scopeTestTenantNamespace, scopeTestOADPNamespace},
		{"victim namespace", scopeTestVictimNamespace, scopeTestOADPNamespace},
		{"OADP namespace not configured", scopeTestOADPNamespace, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			du := scopeTestDataUpload(tt.duNamespace)
			fakeClient := fake.NewClientBuilder().
				WithScheme(scopeTestScheme(t)).
				WithObjects(du, runningCBTVM()).
				WithInterceptorFuncs(failOnAPICalls(t)).
				Build()
			r := &KubeVirtDataUploadReconciler{
				Client:        fakeClient,
				Scheme:        fakeClient.Scheme(),
				Log:           logr.Discard(),
				OADPNamespace: tt.oadpNamespace,
			}

			result, err := r.Reconcile(context.Background(), ctrl.Request{
				NamespacedName: types.NamespacedName{Name: du.Name, Namespace: du.Namespace},
			})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if result.RequeueAfter != 0 {
				t.Errorf("expected no requeue, got %v", result.RequeueAfter)
			}
		})
	}
}

func TestDataUploadReconcile_ProcessesObjectsInOADPNamespace(t *testing.T) {
	du := scopeTestDataUpload(scopeTestOADPNamespace)
	fakeClient := fake.NewClientBuilder().
		WithScheme(scopeTestScheme(t)).
		WithObjects(du, runningCBTVM()).
		Build()
	r := &KubeVirtDataUploadReconciler{
		Client:        fakeClient,
		Scheme:        fakeClient.Scheme(),
		Log:           logr.Discard(),
		OADPNamespace: scopeTestOADPNamespace,
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: du.Name, Namespace: du.Namespace},
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	updated := &velerov2alpha1.DataUpload{}
	if err := fakeClient.Get(context.Background(), client.ObjectKeyFromObject(du), updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != velerov2alpha1.DataUploadPhaseAccepted {
		t.Errorf("phase = %q, want %q", updated.Status.Phase, velerov2alpha1.DataUploadPhaseAccepted)
	}
}

func TestDataDownloadReconcile_IgnoresObjectsOutsideOADPNamespace(t *testing.T) {
	tests := []struct {
		name          string
		ddNamespace   string
		oadpNamespace string
	}{
		{"tenant namespace", scopeTestTenantNamespace, scopeTestOADPNamespace},
		{"victim namespace", scopeTestVictimNamespace, scopeTestOADPNamespace},
		{"OADP namespace not configured", scopeTestOADPNamespace, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dd := scopeTestDataDownload(tt.ddNamespace)
			fakeClient := fake.NewClientBuilder().
				WithScheme(scopeTestScheme(t)).
				WithObjects(dd, runningCBTVM()).
				WithInterceptorFuncs(failOnAPICalls(t)).
				Build()
			r := &KubeVirtDataDownloadReconciler{
				Client:        fakeClient,
				Scheme:        fakeClient.Scheme(),
				Log:           logr.Discard(),
				OADPNamespace: tt.oadpNamespace,
			}

			result, err := r.Reconcile(context.Background(), ctrl.Request{
				NamespacedName: types.NamespacedName{Name: dd.Name, Namespace: dd.Namespace},
			})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if result.RequeueAfter != 0 {
				t.Errorf("expected no requeue, got %v", result.RequeueAfter)
			}
		})
	}
}

func TestDataUploadPredicate_NamespaceScope(t *testing.T) {
	r := &KubeVirtDataUploadReconciler{OADPNamespace: scopeTestOADPNamespace}
	p := r.filterKubeVirtDataMover()

	tests := []struct {
		name      string
		namespace string
		dataMover string
		want      bool
	}{
		{"kubevirt in OADP namespace", scopeTestOADPNamespace, common.DataMoverKubeVirt, true},
		{"kubevirt in tenant namespace", scopeTestTenantNamespace, common.DataMoverKubeVirt, false},
		{"other datamover in OADP namespace", scopeTestOADPNamespace, "velero", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			du := scopeTestDataUpload(tt.namespace)
			du.Spec.DataMover = tt.dataMover
			checks := map[string]bool{
				"create":  p.Create(event.CreateEvent{Object: du}),
				"update":  p.Update(event.UpdateEvent{ObjectOld: du, ObjectNew: du}),
				"delete":  p.Delete(event.DeleteEvent{Object: du}),
				"generic": p.Generic(event.GenericEvent{Object: du}),
			}
			for kind, got := range checks {
				if got != tt.want {
					t.Errorf("%s event: got %v, want %v", kind, got, tt.want)
				}
			}
		})
	}
}

func TestDataDownloadPredicate_NamespaceScope(t *testing.T) {
	r := &KubeVirtDataDownloadReconciler{OADPNamespace: scopeTestOADPNamespace}
	p := r.filterKubeVirtDataMoverDownload()

	tests := []struct {
		name      string
		namespace string
		dataMover string
		want      bool
	}{
		{"kubevirt in OADP namespace", scopeTestOADPNamespace, common.DataMoverKubeVirt, true},
		{"kubevirt in tenant namespace", scopeTestTenantNamespace, common.DataMoverKubeVirt, false},
		{"other datamover in OADP namespace", scopeTestOADPNamespace, "velero", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dd := scopeTestDataDownload(tt.namespace)
			dd.Spec.DataMover = tt.dataMover
			checks := map[string]bool{
				"create":  p.Create(event.CreateEvent{Object: dd}),
				"update":  p.Update(event.UpdateEvent{ObjectOld: dd, ObjectNew: dd}),
				"delete":  p.Delete(event.DeleteEvent{Object: dd}),
				"generic": p.Generic(event.GenericEvent{Object: dd}),
			}
			for kind, got := range checks {
				if got != tt.want {
					t.Errorf("%s event: got %v, want %v", kind, got, tt.want)
				}
			}
		})
	}
}
