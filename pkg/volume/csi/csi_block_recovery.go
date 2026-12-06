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

package csi

import (
	"fmt"
	"path/filepath"

	v1 "k8s.io/api/core/v1"

	"k8s.io/kubernetes/pkg/volume"
	"k8s.io/kubernetes/pkg/volume/util"
)

var _ volume.BlockDeviceRecoveryPlugin = (*csiPlugin)(nil)

// RecoverBlockDeviceUnmapper reconstructs the device without writing metadata.
func (p *csiPlugin) RecoverBlockDeviceUnmapper(req volume.BlockDeviceRecoveryRequest) (volume.CustomBlockVolumeUnmapper, error) {
	spec := req.Spec
	if spec == nil {
		return nil, fmt.Errorf("cannot recover CSI block unmapper: nil volume spec")
	}

	if spec.PersistentVolume == nil ||
		spec.PersistentVolume.Spec.VolumeMode == nil ||
		*spec.PersistentVolume.Spec.VolumeMode != v1.PersistentVolumeBlock {
		return nil, fmt.Errorf(
			"cannot recover CSI block unmapper: volume spec is not a block persistent volume",
		)
	}
	if spec.Name() == "" {
		return nil, fmt.Errorf(
			"cannot recover CSI block unmapper: empty persistent volume name",
		)
	}

	source, err := getCSISourceFromSpec(spec)
	if err != nil {
		return nil, fmt.Errorf("cannot recover CSI block unmapper: %w", err)
	}

	if source == nil || source.Driver == "" || source.VolumeHandle == "" {
		return nil, fmt.Errorf("cannot recover CSI block unmapper: incomplete CSI source")
	}

	name, err := util.GetUniqueVolumeNameFromSpec(p, spec)
	if err != nil {
		return nil, fmt.Errorf("recover CSI block identity: %w", err)
	}
	if name != req.VolumeName {
		return nil, fmt.Errorf("ASW volume identity %q differs from CSI spec identity %q", req.VolumeName, name)
	}
	path := getVolumeDevicePluginDir(spec.Name(), p.host)
	if !filepath.IsAbs(req.GlobalMapPath) || !filepath.IsAbs(path) || filepath.Clean(req.GlobalMapPath) != filepath.Clean(path) {
		return nil, fmt.Errorf("ASW global map path %q differs from recovered CSI PV path %q", req.GlobalMapPath, path)
	}
	unmapper := &csiBlockMapper{
		recoveredFromSpec: true,
		plugin:            p,
		specName:          spec.Name(),
		spec:              spec,
		driverName:        csiDriverName(source.Driver),
		volumeID:          source.VolumeHandle,
	}

	unmapper.csiClientGetter.driverName = unmapper.driverName

	return unmapper, nil
}
