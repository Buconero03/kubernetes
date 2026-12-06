/*
Copyright 2026 The Kubernetes Authors.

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

package operationexecutor

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/kubernetes/pkg/volume"
	"k8s.io/kubernetes/pkg/volume/csi"
	csitesting "k8s.io/kubernetes/pkg/volume/csi/testing"
	volumeutil "k8s.io/kubernetes/pkg/volume/util"
	"k8s.io/kubernetes/pkg/volume/util/hostutil"
)

type recoveryReviewASW struct {
	unmapDeviceASW
	completed int
}

func (s *recoveryReviewASW) MarkDeviceAsUnmounted(v1.UniqueVolumeName) error {
	s.completed++
	return nil
}

func TestCSIBlockRecoveryReview(t *testing.T) {
	for _, tc := range []struct {
		name      string
		staged    bool
		wrongID   bool
		wrongPath bool
		reject    string
	}{
		{name: "already unstaged"},
		{name: "staged driver unavailable", staged: true},
		{name: "different driver or handle", staged: true, wrongID: true, reject: "ASW volume identity"},
		{name: "different PV path", staged: true, wrongPath: true, reject: "ASW global map path"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, _, root := csitesting.NewTestPlugin(t, nil)
			t.Cleanup(func() { os.RemoveAll(root) })
			mode := v1.PersistentVolumeBlock
			pv := &v1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv"}, Spec: v1.PersistentVolumeSpec{
				VolumeMode: &mode, PersistentVolumeSource: v1.PersistentVolumeSource{CSI: &v1.CSIPersistentVolumeSource{Driver: "unregistered.example", VolumeHandle: "id"}},
			}}
			spec := volume.NewSpecFromPersistentVolume(pv, false)
			plugin, err := mgr.FindPluginBySpec(spec)
			if err != nil {
				t.Fatal(err)
			}
			name, err := volumeutil.GetUniqueVolumeNameFromSpec(plugin, spec)
			if err != nil {
				t.Fatal(err)
			}
			dir := mgr.Host.GetVolumeDevicePluginDir(csi.CSIPluginName)
			staging := filepath.Join(dir, "staging", "pv")
			if tc.staged {
				if err := os.MkdirAll(staging, 0700); err != nil {
					t.Fatal(err)
				}
			}
			device := AttachedVolume{VolumeName: name, PluginName: csi.CSIPluginName, VolumeSpec: spec,
				DeviceMountPath: filepath.Join(dir, "pv", "dev"), DevicePath: "/dev/fake0"}
			if tc.wrongID {
				device.VolumeName += "old"
			}
			if tc.wrongPath {
				device.DeviceMountPath = filepath.Join(dir, "old", "dev")
			}
			state := &recoveryReviewASW{}
			ops, err := getTestOperationGenerator(mgr).GenerateUnmapDeviceFunc(device, state, hostutil.NewFakeHostUtil(nil))
			if tc.reject != "" {
				if err == nil || !strings.Contains(err.Error(), tc.reject) || ops.OperationFunc != nil {
					t.Fatalf("expected identity rejection %q before teardown, got %v", tc.reject, err)
				}
			} else {
				if err != nil || ops.OperationFunc == nil {
					t.Fatalf("could not generate teardown: %v", err)
				}
				result := ops.OperationFunc()
				if tc.staged && (result.DetailedErr == nil || state.completed != 0) {
					t.Fatalf("unresolved staging: error=%v completions=%d", result.DetailedErr, state.completed)
				}
				if !tc.staged && (result.DetailedErr != nil || state.completed != 1) {
					t.Fatalf("local teardown: error=%v completions=%d", result.DetailedErr, state.completed)
				}
			}
			if tc.staged {
				if _, err := os.Stat(staging); err != nil {
					t.Fatalf("staging lost: %v", err)
				}
			}
		})
	}
}

func TestPhase18CleanupFailurePropagation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		obstructed bool
	}{
		{"clean_control", false},
		{"nonempty_publish_directory", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, _, root := csitesting.NewTestPlugin(t, nil)
			t.Cleanup(func() { _ = os.RemoveAll(root) })

			mode := v1.PersistentVolumeBlock
			pv := &v1.PersistentVolume{
				ObjectMeta: metav1.ObjectMeta{
					Name: "phase18-cleanup-pv",
				},
				Spec: v1.PersistentVolumeSpec{
					VolumeMode: &mode,
					PersistentVolumeSource: v1.PersistentVolumeSource{
						CSI: &v1.CSIPersistentVolumeSource{
							Driver:       "unregistered.example",
							VolumeHandle: "phase18-test",
						},
					},
				},
			}

			spec := volume.NewSpecFromPersistentVolume(pv, false)

			plugin, err := mgr.FindPluginBySpec(spec)
			if err != nil || plugin == nil {
				t.Fatalf("plugin lookup: %v", err)
			}

			name, err := volumeutil.GetUniqueVolumeNameFromSpec(
				plugin, spec,
			)
			if err != nil {
				t.Fatal(err)
			}

			dir := mgr.Host.GetVolumeDevicePluginDir(
				csi.CSIPluginName,
			)

			publish := filepath.Join(dir, "publish", pv.Name)
			staging := filepath.Join(dir, "staging", pv.Name)
			metadata := filepath.Join(
				dir, pv.Name, "data", "vol_data.json",
			)

			sentinel := filepath.Join(
				publish, "synthetic-residue",
			)

			if err := os.MkdirAll(publish, 0700); err != nil {
				t.Fatal(err)
			}

			if tc.obstructed {
				if err := os.WriteFile(
					sentinel, []byte("phase18"), 0600,
				); err != nil {
					t.Fatal(err)
				}
			}

			for _, path := range []string{staging, metadata} {
				if _, err := os.Lstat(path); !os.IsNotExist(err) {
					t.Fatalf("invalid precondition: %s: %v", path, err)
				}
			}

			device := AttachedVolume{
				VolumeName: name,
				PluginName: csi.CSIPluginName,
				VolumeSpec: spec,
				DeviceMountPath: filepath.Join(
					dir, pv.Name, "dev",
				),
				DevicePath: "/dev/fake0",
			}

			state := &recoveryReviewASW{}

			ops, err := getTestOperationGenerator(mgr).
				GenerateUnmapDeviceFunc(
					device,
					state,
					hostutil.NewFakeHostUtil(nil),
				)

			if err != nil || ops.OperationFunc == nil {
				t.Fatalf("generation failed: %v", err)
			}

			result := ops.OperationFunc()

			_, statErr := os.Lstat(publish)
			if statErr != nil && !os.IsNotExist(statErr) {
				t.Fatal(statErr)
			}

			publishRemains := statErr == nil

			_, sentinelErr := os.Lstat(sentinel)
			if sentinelErr != nil && !os.IsNotExist(sentinelErr) {
				t.Fatal(sentinelErr)
			}

			sentinelRemains := sentinelErr == nil

			t.Logf("operation_error=%v", result.DetailedErr)
			t.Logf("unmounted_calls=%d", state.completed)
			t.Logf("publish_remains=%v", publishRemains)
			t.Logf("sentinel_remains=%v", sentinelRemains)

			if !tc.obstructed {
				if result.DetailedErr != nil ||
					state.completed != 1 ||
					publishRemains {
					t.Fatal("clean control failed")
				}
				t.Log("OBSERVATION=CLEAN_CONTROL_PASS")
				return
			}

			if result.DetailedErr == nil &&
				state.completed == 1 &&
				publishRemains &&
				sentinelRemains {

				t.Fatal("PHASE18_RED_SUCCESS_WITH_RESIDUE")
			}

			if result.DetailedErr == nil {
				t.Fatal("expected cleanup error")
			}

			if !strings.Contains(
				result.DetailedErr.Error(),
				"failed to remove publish directory",
			) {
				t.Fatalf(
					"unexpected error: %v",
					result.DetailedErr,
				)
			}

			if state.completed != 0 {
				t.Fatal("premature completion")
			}

			if !publishRemains || !sentinelRemains {
				t.Fatal("unexpected artifact removal")
			}

			t.Log("OBSERVATION=ERROR_PROPAGATED")

			for attempt := 1; attempt <= 3; attempt++ {
				pending, err := getTestOperationGenerator(mgr).
					GenerateUnmapDeviceFunc(
						device,
						state,
						hostutil.NewFakeHostUtil(nil),
					)

				if err != nil || pending.OperationFunc == nil {
					t.Fatalf(
						"persistent retry generation: %v",
						err,
					)
				}

				outcome := pending.OperationFunc()

				if outcome.DetailedErr == nil {
					t.Fatalf(
						"attempt %d unexpectedly succeeded",
						attempt,
					)
				}

				if !strings.Contains(
					outcome.DetailedErr.Error(),
					"failed to remove publish directory",
				) {
					t.Fatalf(
						"attempt %d unexpected error: %v",
						attempt,
						outcome.DetailedErr,
					)
				}

				if state.completed != 0 {
					t.Fatalf(
						"attempt %d premature completion",
						attempt,
					)
				}

				content, err := os.ReadFile(sentinel)

				if err != nil || string(content) != "phase18" {
					t.Fatalf(
						"attempt %d artifact changed: %v",
						attempt,
						err,
					)
				}

				t.Logf(
					"PERSISTENT_RETRY_%d_PASS",
					attempt,
				)
			}

			t.Log("OBSERVATION=PERSISTENT_FAILURE_SAFE")

			// Remove only the synthetic obstruction.
			if err := os.Remove(sentinel); err != nil {
				t.Fatal(err)
			}

			// Generate a fresh operation, as on retry.
			retry, err := getTestOperationGenerator(mgr).
				GenerateUnmapDeviceFunc(
					device,
					state,
					hostutil.NewFakeHostUtil(nil),
				)

			if err != nil || retry.OperationFunc == nil {
				t.Fatalf(
					"retry generation failed: %v",
					err,
				)
			}

			retryResult := retry.OperationFunc()

			if retryResult.DetailedErr != nil {
				t.Fatalf(
					"retry failed: %v",
					retryResult.DetailedErr,
				)
			}

			if state.completed != 1 {
				t.Fatalf(
					"unexpected completions: %d",
					state.completed,
				)
			}

			if _, err := os.Lstat(publish); !os.IsNotExist(err) {
				t.Fatalf(
					"publish cleanup incomplete: %v",
					err,
				)
			}

			t.Log("OBSERVATION=RETRY_COMPLETED")

		})
	}
}
