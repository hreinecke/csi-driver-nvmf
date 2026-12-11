/*
Copyright 2021 The Kubernetes Authors.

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

package nvmf

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/sys/unix"
	"k8s.io/klog/v2"
	"k8s.io/utils/exec"
	"k8s.io/utils/mount"
)

type nvmfDiskInfo struct {
	VolName   string
	Nqn       string
	Addr      string
	Port      string
	DeviceID  string
	Transport string
	HostId    string
	HostNqn   string
	// all the ports of the subsystem, for multipathing
	Portals []portal
}

func getNVMfDiskInfo(req *csi.NodePublishVolumeRequest) (*nvmfDiskInfo, error) {
	volName := req.GetVolumeId()

	volOpts := req.GetVolumeContext()
	targetTrAddr := volOpts["targetTrAddr"]
	targetTrPort := volOpts["targetTrPort"]
	targetTrType := volOpts["targetTrType"]
	devHostNqn := volOpts["hostNqn"]
	devHostId := volOpts["hostId"]
	deviceID := volOpts["deviceID"]
	if volOpts["deviceUUID"] != "" {
		if deviceID != "" {
			klog.Warningf("Warning: deviceUUID is overwriting already defined deviceID, volID: %s ", volName)
		}
		deviceID = strings.Join([]string{"uuid", volOpts["deviceUUID"]}, ".")
	}
	if volOpts["deviceEUI"] != "" {
		if deviceID != "" {
			klog.Warningf("Warning: deviceEUI is overwriting already defined deviceID, volID: %s ", volName)
		}
		deviceID = strings.Join([]string{"eui", volOpts["deviceEUI"]}, ".")
	}
	nqn := volOpts["nqn"]

	portals, err := parsePortals(volOpts[ctxPortals])
	if err != nil {
		return nil, fmt.Errorf("volID: %s: %v", volName, err)
	}
	if len(portals) > 0 && targetTrAddr == "" {
		targetTrType = portals[0].Transport
		targetTrAddr = portals[0].Addr
		targetTrPort = portals[0].Port
	}

	if targetTrAddr == "" || nqn == "" || targetTrPort == "" || targetTrType == "" || deviceID == "" {
		return nil, fmt.Errorf("some nvme target info is missing, volID: %s ", volName)
	}

	return &nvmfDiskInfo{
		VolName:   volName,
		Addr:      targetTrAddr,
		Port:      targetTrPort,
		Nqn:       nqn,
		DeviceID:  deviceID,
		Transport: targetTrType,
		HostNqn:   devHostNqn,
		HostId:    devHostId,
		Portals:   portals,
	}, nil
}

// isReadOnly returns whether the volume is to be published read-only: as
// requested, or for a read-only access mode, which several nodes might
// publish at the same time
func isReadOnly(req *csi.NodePublishVolumeRequest) bool {
	if req.GetReadonly() {
		return true
	}
	switch req.GetVolumeCapability().GetAccessMode().GetMode() {
	case csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
		csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY:
		return true
	}
	return false
}

// noRecoveryOptions returns the mount options which keep a read-only mount
// of the filesystem fsType from replaying its journal: even a read-only
// mount writes to the device to do that, under the feet of another node
// which might have it mounted, and might find a journal another node is
// still writing.
func noRecoveryOptions(fsType string) []string {
	switch fsType {
	case "ext3", "ext4":
		return []string{"noload"}
	case "xfs":
		return []string{"norecovery"}
	case "btrfs":
		return []string{"nologreplay"}
	}
	return nil
}

// BLKROSET of linux/fs.h, _IO(0x12, 93)
const blkROSet = 0x125d

// setDeviceReadOnly sets or clears the read-only flag of the block device
func setDeviceReadOnly(devicePath string, ro bool) error {
	f, err := os.Open(devicePath)
	if err != nil {
		return err
	}
	defer f.Close()
	v := 0
	if ro {
		v = 1
	}
	return unix.IoctlSetPointerInt(int(f.Fd()), blkROSet, v)
}

// readOnlyMode returns whether the access mode of the volume is a read-only
// one, which every publish of the volume has
func readOnlyMode(req *csi.NodePublishVolumeRequest) bool {
	switch req.GetVolumeCapability().GetAccessMode().GetMode() {
	case csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
		csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY:
		return true
	}
	return false
}

func AttachDisk(req *csi.NodePublishVolumeRequest, devicePath string) error {
	mounter := &mount.SafeFormatAndMount{Interface: mount.New(""), Exec: exec.New()}
	readonly := isReadOnly(req)

	// A read-only bind mount doesn't keep anybody from writing to a
	// device node, and a read-only mount of a filesystem doesn't keep the
	// filesystem from writing to the device; only the device itself
	// does. That is the device of the volume on this node, though, so
	// only for the read-only access modes, which every publish of the
	// volume has; publishing it with a writer mode clears it again. A
	// read-only publish of a volume others write to on this node is up
	// to the bind mount, and to the container runtime.
	if readOnlyMode(req) {
		if err := setDeviceReadOnly(devicePath, true); err != nil {
			return fmt.Errorf("can't make %s read-only: %v", devicePath, err)
		}
	} else if !req.GetReadonly() {
		if err := setDeviceReadOnly(devicePath, false); err != nil {
			return fmt.Errorf("can't make %s writable: %v", devicePath, err)
		}
	}

	targetPath := req.GetTargetPath()
	if req.GetVolumeCapability().GetBlock() != nil {
		dir := filepath.Dir(targetPath)
		if _, err := os.Stat(dir); os.IsNotExist(err) {
			if err := os.MkdirAll(dir, 0755); err != nil {
				return fmt.Errorf("failed to create dir of target block file: %s, err: %v", targetPath, err.Error())
			}
		}

		// bind mount
		file, err := os.Stat(targetPath)
		if err != nil {
			if !os.IsNotExist(err) {
				return fmt.Errorf("failed to stat target block file exist %s, err: %v", targetPath, err.Error())
			}

			newFile, err := os.OpenFile(targetPath, os.O_CREATE|os.O_RDWR, 0750)
			if err != nil {
				return fmt.Errorf("failed to open target block file: %s, err: %v", targetPath, err.Error())
			}
			if err := newFile.Close(); err != nil {
				return fmt.Errorf("failed to close target block file: %s, err: %v", targetPath, err.Error())
			}
		} else {
			if file.Mode()&os.ModeDevice == os.ModeDevice {
				klog.Warning("AttachDisk Warning: Map skipped because bind mount already exist on the path: %v", targetPath)
				return nil
			}
		}
		bindOptions := []string{"bind"}
		if readonly {
			bindOptions = append(bindOptions, "ro")
		}
		if err := mounter.MountSensitive(devicePath, targetPath, "", bindOptions, nil); err != nil {
			klog.Errorf("AttachDisk: failed to mount Device %s to %s, err: %v", devicePath, targetPath, err.Error())
			return fmt.Errorf("failed to mount Device %s to %s, err: %v", devicePath, targetPath, err.Error())
		}

		// symlink
		// if err := os.Remove(targetPath); err != nil && !os.IsNotExist(err) {
		// 	return fmt.Errorf("failed to remove file %s: %v", targetPath, err)
		// }
		// if err := os.Symlink(devicePath, targetPath); err != nil {
		// 	klog.Errorf("AttachDisk: failed to link Device %s to %s, err: %v", devicePath, targetPath, err.Error())
		// 	return fmt.Errorf("failed to link Device %s to %s, err: %v", devicePath, targetPath, err.Error())
		// }

		// if _, err := os.Lstat(targetPath); err != nil {
		// 	klog.Errorf("Failed to verify symlink creation: %v", err)
		// 	return err
		// }
		// klog.Infof("Successfully created symlink from %s to %s", devicePath, targetPath)
	} else if req.GetVolumeCapability().GetMount() != nil {
		notMounted, err := mounter.IsLikelyNotMountPoint(targetPath)
		if err != nil {
			if os.IsNotExist(err) {
				klog.Errorf("AttachDisk: VolumeID: %s, Path %s is not exist, so create one.", req.GetVolumeId(), req.GetTargetPath())
				if err = os.MkdirAll(targetPath, 0750); err != nil {
					return fmt.Errorf("create target path: %v", err)
				}
				notMounted = true
			} else {
				return fmt.Errorf("check target path %v", err)
			}
		}

		if !notMounted {
			klog.Infof("AttachDisk: VolumeID: %s, Path: %s is already mounted.", req.GetVolumeId(), req.GetTargetPath())
			return nil
		}

		fsType := req.GetVolumeCapability().GetMount().GetFsType()
		mountOptions := req.GetVolumeCapability().GetMount().GetMountFlags()

		var options []string
		if readonly {
			// FormatAndMount doesn't format a disk it mounts
			// read-only, so the filesystem is the one on it
			existing, err := mounter.GetDiskFormat(devicePath)
			if err != nil {
				return fmt.Errorf("can't detect the filesystem on %s: %v", devicePath, err)
			}
			if existing == "" {
				return fmt.Errorf("can't mount %s read-only, it has no filesystem", devicePath)
			}
			if fsType == "" {
				fsType = existing
			}
			options = append(options, "ro")
			options = append(options, noRecoveryOptions(existing)...)
		} else {
			if fsType == "" {
				fsType = DefaultFsType
			}
			options = append(options, "rw")
		}
		options = append(options, mountOptions...)

		if err = mounter.FormatAndMount(devicePath, targetPath, fsType, options); err != nil {
			klog.Errorf("AttachDisk: failed to mount Device %s to %s with options: %v", devicePath, targetPath, options)
			return fmt.Errorf("failed to mount Device %s to %s with options: %v", devicePath, targetPath, options)
		}
	}

	klog.Infof("AttachDisk: Successfully Attach Device %s to %s", devicePath, targetPath)
	return nil
}

func DetachDisk(targetPath string) (err error) {
	mounter := &mount.SafeFormatAndMount{Interface: mount.New(""), Exec: exec.New()}

	if notMnt, err := mount.IsNotMountPoint(mounter, targetPath); err != nil {
		if !os.IsNotExist(err) {
			return fmt.Errorf("check target path error: %w", err)
		}
	} else if !notMnt {
		if err = mounter.Unmount(targetPath); err != nil {
			klog.Errorf("nvmf detach disk: failed to unmount: %s\nError: %v", targetPath, err)
			return err
		}

		// Delete the mount point
		if err = os.RemoveAll(targetPath); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("failed to remove target path: %w", err)
		}
	}

	return nil
}
