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

package nvmf

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"unsafe"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/net/context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	utilexec "k8s.io/utils/exec"
	"k8s.io/utils/mount"
)

func TestParseNid(t *testing.T) {
	for nid, want := range map[string]portal{
		"tcp ip:127.0.0.1 port:9000":    {"tcp", "127.0.0.1", "9000"},
		"rocev2 ip:10.0.0.1 port:4420":  {"rdma", "10.0.0.1", "4420"},
		"tcp ip:fe80::1%eth0 port:4420": {"tcp", "fe80::1%eth0", "4420"},
	} {
		got, ok := parseNid(nid)
		if !ok || got != want {
			t.Errorf("parseNid(%q) = %v, %v, want %v", nid, got, ok, want)
		}
	}
	for _, nid := range []string{"", "tcp", "tcp ip:1.2.3.4", "tcp port:1 x"} {
		if _, ok := parseNid(nid); ok {
			t.Errorf("parseNid(%q) succeeded", nid)
		}
	}
}

func TestPortals(t *testing.T) {
	in := []portal{{"tcp", "127.0.0.1", "9000"}, {"rdma", "fe80::1", "4420"}}
	s := formatPortals(in)
	out, err := parsePortals(s)
	if err != nil || len(out) != 2 || out[0] != in[0] || out[1] != in[1] {
		t.Errorf("parsePortals(%q) = %v, %v", s, out, err)
	}
	if p, err := parsePortals(""); err != nil || p != nil {
		t.Errorf("parsePortals(\"\") = %v, %v", p, err)
	}
	if _, err := parsePortals("tcp,1.2.3.4"); err == nil {
		t.Errorf("parsePortals accepted a portal without port")
	}
}

func TestIDs(t *testing.T) {
	nqn := "nqn.2026-12.io.sheepdog:csi"
	vdi, n, err := parseVolumeID(volumeID("pvc-1", nqn))
	if err != nil || vdi != "pvc-1" || n != nqn {
		t.Errorf("volume ID round trip: %q %q %v", vdi, n, err)
	}
	tag, vdi, n, err := parseSnapshotID(snapshotID("snapshot-1", "pvc-1", nqn))
	if err != nil || tag != "snapshot-1" || vdi != "pvc-1" || n != nqn {
		t.Errorf("snapshot ID round trip: %q %q %q %v", tag, vdi, n, err)
	}
	for _, id := range []string{"", "pvc", "@nqn", "pvc@"} {
		if _, _, err := parseVolumeID(id); err == nil {
			t.Errorf("parseVolumeID(%q) succeeded", id)
		}
	}
	if _, _, _, err := parseSnapshotID("snap@pvc"); err == nil {
		t.Errorf("parseSnapshotID accepted an ID without NQN")
	}
}

func TestVolumeSize(t *testing.T) {
	for _, c := range []struct {
		r    *csi.CapacityRange
		size int64
		err  bool
	}{
		{nil, defaultVolumeSize, false},
		{&csi.CapacityRange{RequiredBytes: 1}, mib, false},
		{&csi.CapacityRange{RequiredBytes: 3*mib + 1}, 4 * mib, false},
		{&csi.CapacityRange{LimitBytes: 16 * mib}, 16 * mib, false},
		{&csi.CapacityRange{RequiredBytes: mib + 1, LimitBytes: mib + 2}, 0, true},
	} {
		size, err := volumeSize(c.r)
		if (err != nil) != c.err || (!c.err && size != c.size) {
			t.Errorf("volumeSize(%v) = %d, %v, want %d", c.r, size, err, c.size)
		}
	}
}

// The tests below run against a sheepdog cluster with SHEEPDOG_TEST_DOG set
// to the dog binary; SHEEPDOG_TEST_ADDR and SHEEPDOG_TEST_PORT name a sheep,
// default 127.0.0.1:7000. They create and remove a subsystem of their own.

func testSheepdog(t *testing.T) (*SheepdogControllerServer, string) {
	dog := os.Getenv("SHEEPDOG_TEST_DOG")
	if dog == "" {
		t.Skip("SHEEPDOG_TEST_DOG not set")
	}
	conf := &GlobalConfig{
		SheepdogDog:  dog,
		SheepdogAddr: envOr("SHEEPDOG_TEST_ADDR", "127.0.0.1"),
		SheepdogPort: envOr("SHEEPDOG_TEST_PORT", "7000"),
	}
	nqn := fmt.Sprintf("nqn.2026-12.io.sheepdog:csi-test-%d", os.Getpid())
	conf.SheepdogSubsysNqn = nqn
	s := NewSheepdogControllerServer(nil, conf)
	t.Cleanup(func() {
		ctx := context.Background()
		acl, err := s.acl(ctx, nqn)
		if err != nil || acl == nil {
			return
		}
		for _, v := range acl.Vdis {
			if v.Name != "" {
				s.run(ctx, "vdi", "delete", v.Name, "-A", nqn)
			}
		}
		// the snapshots of the deleted volumes
		var vdis []sheepVdi
		if s.runJSON(ctx, &vdis, "vdi", "list", "-A", nqn) == nil {
			for _, v := range vdis {
				if v.IsSnapshot {
					s.run(ctx, "vdi", "delete", "-s", v.Tag, v.Name, "-A", nqn)
				}
			}
		}
		if _, err := s.run(ctx, "acl", "delete", nqn); err != nil {
			t.Errorf("can't delete subsystem %s: %v", nqn, err)
		}
	})
	return s, nqn
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

var blockCap = []*csi.VolumeCapability{{
	AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
	AccessMode: &csi.VolumeCapability_AccessMode{
		Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
	},
}}

func createReq(name string, size int64, src *csi.VolumeContentSource) *csi.CreateVolumeRequest {
	return &csi.CreateVolumeRequest{
		Name:                name,
		CapacityRange:       &csi.CapacityRange{RequiredBytes: size},
		VolumeCapabilities:  blockCap,
		Parameters:          map[string]string{sheepParamCopies: "2"},
		VolumeContentSource: src,
	}
}

func wantCode(t *testing.T, what string, err error, code codes.Code) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("%s: got %v, want %v", what, err, code)
	}
}

// writeVdi writes data at offset 0 of the volume, readVdi reads it back
func writeVdi(t *testing.T, s *SheepdogControllerServer, nqn, vdi string, data []byte) {
	t.Helper()
	cmd := exec.Command(s.dog, "vdi", "write", "-A", nqn, vdi, "0",
		fmt.Sprint(len(data)), "-a", s.addr, "-p", s.port)
	cmd.Stdin = bytes.NewReader(data)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("dog vdi write %s: %v: %s", vdi, err, out)
	}
}

func readVdi(t *testing.T, s *SheepdogControllerServer, nqn, vdi string, n int) []byte {
	t.Helper()
	out, err := s.run(context.Background(), "vdi", "read", "-A", nqn, vdi, "0", fmt.Sprint(n))
	if err != nil {
		t.Fatalf("dog vdi read %s: %v", vdi, err)
	}
	return out
}

func TestSheepdogController(t *testing.T) {
	s, nqn := testSheepdog(t)
	ctx := context.Background()
	pid := os.Getpid()
	name1 := fmt.Sprintf("pvc-test-%d-1", pid)
	name2 := fmt.Sprintf("pvc-test-%d-2", pid)
	name3 := fmt.Sprintf("pvc-test-%d-3", pid)
	snap1 := fmt.Sprintf("snapshot-test-%d-1", pid)

	// create, and again as a retry
	r1, err := s.CreateVolume(ctx, createReq(name1, 64*mib, nil))
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	v1 := r1.GetVolume()
	if v1.GetVolumeId() != volumeID(name1, nqn) || v1.GetCapacityBytes() != 64*mib {
		t.Fatalf("CreateVolume returned %v", v1)
	}
	vc := v1.GetVolumeContext()
	if vc["nqn"] != nqn || vc["deviceUUID"] == "" || vc[ctxPortals] == "" ||
		vc["targetTrAddr"] == "" {
		t.Fatalf("incomplete volume context %v", vc)
	}
	portals, _ := parsePortals(vc[ctxPortals])
	t.Logf("volume %s: UUID %s, %d portals", name1, vc["deviceUUID"], len(portals))
	r, err := s.CreateVolume(ctx, createReq(name1, 64*mib, nil))
	if err != nil || r.GetVolume().GetVolumeContext()["deviceUUID"] != vc["deviceUUID"] {
		t.Fatalf("CreateVolume retry: %v %v", r, err)
	}
	_, err = s.CreateVolume(ctx, createReq(name1, 128*mib, nil))
	wantCode(t, "CreateVolume of another size", err, codes.AlreadyExists)

	data := bytes.Repeat([]byte("sheepdog"), 512)
	writeVdi(t, s, nqn, name1, data)

	// snapshot, and again as a retry
	sr, err := s.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: snap1, SourceVolumeId: v1.GetVolumeId()})
	if err != nil || !sr.GetSnapshot().GetReadyToUse() ||
		sr.GetSnapshot().GetSizeBytes() != 64*mib {
		t.Fatalf("CreateSnapshot: %v %v", sr, err)
	}
	snapID := sr.GetSnapshot().GetSnapshotId()
	if _, err := s.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: snap1, SourceVolumeId: v1.GetVolumeId()}); err != nil {
		t.Fatalf("CreateSnapshot retry: %v", err)
	}
	// the snapshot keeps the data of the time it was taken, the volume
	// its UUID
	writeVdi(t, s, nqn, name1, bytes.Repeat([]byte("changed!"), 512))
	r, err = s.CreateVolume(ctx, createReq(name1, 64*mib, nil))
	if err != nil || r.GetVolume().GetVolumeContext()["deviceUUID"] != vc["deviceUUID"] {
		t.Fatalf("volume UUID changed by the snapshot: %v %v", r, err)
	}

	ls, err := s.ListSnapshots(ctx, &csi.ListSnapshotsRequest{SourceVolumeId: v1.GetVolumeId()})
	if err != nil || len(ls.GetEntries()) != 1 ||
		ls.GetEntries()[0].GetSnapshot().GetSnapshotId() != snapID {
		t.Fatalf("ListSnapshots by source: %v %v", ls, err)
	}
	ls, err = s.ListSnapshots(ctx, &csi.ListSnapshotsRequest{SnapshotId: snapID})
	if err != nil || len(ls.GetEntries()) != 1 {
		t.Fatalf("ListSnapshots by ID: %v %v", ls, err)
	}
	ls, err = s.ListSnapshots(ctx, &csi.ListSnapshotsRequest{})
	if err != nil || len(ls.GetEntries()) < 1 {
		t.Fatalf("ListSnapshots: %v %v", ls, err)
	}

	// restore the snapshot into a larger volume
	src := &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
		Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snapID}}}
	r2, err := s.CreateVolume(ctx, createReq(name2, 128*mib, src))
	if err != nil || r2.GetVolume().GetCapacityBytes() != 128*mib ||
		r2.GetVolume().GetContentSource() == nil {
		t.Fatalf("CreateVolume from snapshot: %v %v", r2, err)
	}
	if got := readVdi(t, s, nqn, name2, len(data)); !bytes.Equal(got, data) {
		t.Fatalf("volume restored from the snapshot has the wrong data")
	}
	if r2.GetVolume().GetVolumeContext()["deviceUUID"] == vc["deviceUUID"] {
		t.Fatalf("restored volume has the UUID of its source")
	}

	// clone the volume
	vsrc := &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
		Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: v1.GetVolumeId()}}}
	r3, err := s.CreateVolume(ctx, createReq(name3, 64*mib, vsrc))
	if err != nil {
		t.Fatalf("CreateVolume from volume: %v", err)
	}
	if got := readVdi(t, s, nqn, name3, len(data)); !bytes.Equal(got, bytes.Repeat([]byte("changed!"), 512)) {
		t.Fatalf("cloned volume has the wrong data")
	}
	if snap, _ := s.snapshot(ctx, nqn, name1, "csi-clone-"+name3); snap != nil {
		t.Fatalf("temporary snapshot of the clone is left")
	}
	_, err = s.CreateVolume(ctx, createReq(name3+"x", 32*mib, vsrc))
	wantCode(t, "clone smaller than its source", err, codes.OutOfRange)

	// all three are namespaces of the subsystem
	acl, err := s.acl(ctx, nqn)
	if err != nil || acl == nil {
		t.Fatalf("no subsystem %s: %v", nqn, err)
	}
	nsids := map[uint32]bool{}
	for _, name := range []string{name1, name2, name3} {
		vol, _ := s.volume(ctx, name)
		ns := inAcl(acl, vol.VdiID)
		if ns == nil || ns.Nsid == 0 || nsids[ns.Nsid] {
			t.Fatalf("volume %s isn't a namespace of its own: %v", name, ns)
		}
		nsids[ns.Nsid] = true
	}

	// expand
	er, err := s.ControllerExpandVolume(ctx, &csi.ControllerExpandVolumeRequest{
		VolumeId: v1.GetVolumeId(), CapacityRange: &csi.CapacityRange{RequiredBytes: 256 * mib}})
	if err != nil || er.GetCapacityBytes() != 256*mib || !er.GetNodeExpansionRequired() {
		t.Fatalf("ControllerExpandVolume: %v %v", er, err)
	}
	if vol, _ := s.volume(ctx, name1); vol == nil || vol.Size != 256*mib {
		t.Fatalf("volume not expanded: %v", vol)
	}

	vr, err := s.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId: v1.GetVolumeId(), VolumeCapabilities: blockCap})
	if err != nil || vr.GetConfirmed() == nil {
		t.Fatalf("ValidateVolumeCapabilities: %v %v", vr, err)
	}
	_, err = s.ValidateVolumeCapabilities(ctx, &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId: volumeID("pvc-nosuch", nqn), VolumeCapabilities: blockCap})
	wantCode(t, "ValidateVolumeCapabilities of a missing volume", err, codes.NotFound)

	// a snapshot name is taken for every volume
	_, err = s.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{
		Name: snap1, SourceVolumeId: r3.GetVolume().GetVolumeId()})
	wantCode(t, "CreateSnapshot of a taken name", err, codes.AlreadyExists)

	// delete the source volume: the snapshot and the clones stay
	for i := 0; i < 2; i++ {
		if _, err := s.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: v1.GetVolumeId()}); err != nil {
			t.Fatalf("DeleteVolume: %v", err)
		}
	}
	if vol, _ := s.volume(ctx, name1); vol != nil {
		t.Fatalf("volume %s still exists", name1)
	}
	if got := readVdi(t, s, nqn, name2, len(data)); !bytes.Equal(got, data) {
		t.Fatalf("deleting the source changed the restored volume")
	}
	r4, err := s.CreateVolume(ctx, createReq(name1+"r", 64*mib, src))
	if err != nil {
		t.Fatalf("CreateVolume from the snapshot of a deleted volume: %v", err)
	}
	for i := 0; i < 2; i++ {
		if _, err := s.DeleteSnapshot(ctx, &csi.DeleteSnapshotRequest{SnapshotId: snapID}); err != nil {
			t.Fatalf("DeleteSnapshot: %v", err)
		}
	}
	if got := readVdi(t, s, nqn, name1+"r", len(data)); !bytes.Equal(got, data) {
		t.Fatalf("deleting the snapshot changed its clone")
	}
	for _, id := range []string{r2.GetVolume().GetVolumeId(), r3.GetVolume().GetVolumeId(),
		r4.GetVolume().GetVolumeId(), "not-an-id"} {
		if _, err := s.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: id}); err != nil {
			t.Fatalf("DeleteVolume %s: %v", id, err)
		}
	}
	if acl, _ := s.acl(ctx, nqn); acl == nil {
		t.Fatalf("subsystem %s vanished", nqn)
	} else {
		for _, v := range acl.Vdis {
			if v.Name != "" {
				t.Fatalf("volume %s left in the subsystem", v.Name)
			}
		}
	}
}

// TestSheepdogNode connects two volumes of the subsystem on this host, as
// the node service does, with SHEEPDOG_TEST_NODE set; it needs root.
func TestSheepdogNode(t *testing.T) {
	if os.Getenv("SHEEPDOG_TEST_NODE") == "" {
		t.Skip("SHEEPDOG_TEST_NODE not set")
	}
	s, nqn := testSheepdog(t)
	ctx := context.Background()
	pid := os.Getpid()

	var conns []*Connector
	for i := 1; i <= 2; i++ {
		name := fmt.Sprintf("pvc-node-%d-%d", pid, i)
		r, err := s.CreateVolume(ctx, createReq(name, 64*mib, nil))
		if err != nil {
			t.Fatalf("CreateVolume: %v", err)
		}
		vol := r.GetVolume()
		info, err := getNVMfDiskInfo(&csi.NodePublishVolumeRequest{
			VolumeId: vol.GetVolumeId(), VolumeContext: vol.GetVolumeContext()})
		if err != nil {
			t.Fatalf("getNVMfDiskInfo: %v", err)
		}
		c := getNvmfConnector(info)
		dev, err := c.Connect()
		if err != nil {
			t.Fatalf("Connect %s: %v", name, err)
		}
		conns = append(conns, c)
		t.Cleanup(func() { c.Disconnect() })
		t.Logf("volume %s is %s", name, dev)
		if want := "uuid." + vol.GetVolumeContext()["deviceUUID"]; c.DeviceID != want {
			t.Fatalf("device ID %s, want %s", c.DeviceID, want)
		}
		if got := len(controllersOf(t, nqn)); got != len(c.Portals) {
			t.Fatalf("%d controllers of %s, want one per portal (%d)", got, nqn, len(c.Portals))
		}
	}

	if err := conns[0].Disconnect(); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	if got := len(controllersOf(t, nqn)); got != len(conns[1].Portals) {
		t.Fatalf("disconnecting one volume left %d controllers, want %d", got, len(conns[1].Portals))
	}
	if _, err := os.Stat("/dev/disk/by-id/nvme-" + conns[1].DeviceID); err != nil {
		t.Fatalf("the other volume is gone: %v", err)
	}
	if err := conns[1].Disconnect(); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	if got := controllersOf(t, nqn); len(got) != 0 {
		t.Fatalf("controllers %v left after disconnecting the last volume", got)
	}
}

func controllersOf(t *testing.T, nqn string) []string {
	t.Helper()
	var ctrls []string
	entries, _ := os.ReadDir(SYS_NVMF)
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join(SYS_NVMF, e.Name(), "subsysnqn"))
		if err == nil && strings.TrimSpace(string(b)) == nqn {
			ctrls = append(ctrls, e.Name())
		}
	}
	return ctrls
}

func capability(block bool, mode csi.VolumeCapability_AccessMode_Mode, fsType string) *csi.VolumeCapability {
	c := &csi.VolumeCapability{AccessMode: &csi.VolumeCapability_AccessMode{Mode: mode}}
	if block {
		c.AccessType = &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}}
	} else {
		c.AccessType = &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{FsType: fsType}}
	}
	return c
}

func TestCheckCapabilities(t *testing.T) {
	type M = csi.VolumeCapability_AccessMode_Mode
	for _, c := range []struct {
		block bool
		mode  M
		ok    bool
	}{
		{false, csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER, true},
		{true, csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER, true},
		{false, csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY, true},
		{false, csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY, true},
		{true, csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY, true},
		{true, csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER, true},
		{false, csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER, false},
		{true, csi.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER, false},
		{false, csi.VolumeCapability_AccessMode_UNKNOWN, false},
	} {
		err := checkCapabilities([]*csi.VolumeCapability{capability(c.block, c.mode, "")})
		if (err == nil) != c.ok {
			t.Errorf("checkCapabilities(block %v, %v) = %v", c.block, c.mode, err)
		}
	}
}

func mountOptions(t *testing.T, target string) string {
	t.Helper()
	b, err := os.ReadFile("/proc/self/mounts")
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range strings.Split(string(b), "\n") {
		if f := strings.Fields(l); len(f) >= 4 && f[1] == target {
			return f[3]
		}
	}
	return ""
}

func publish(t *testing.T, volID, target string, c *csi.VolumeCapability, dev string) {
	t.Helper()
	req := &csi.NodePublishVolumeRequest{VolumeId: volID, TargetPath: target, VolumeCapability: c}
	if err := AttachDisk(req, dev); err != nil {
		t.Fatalf("AttachDisk %s: %v", target, err)
	}
	t.Cleanup(func() {
		if err := DetachDisk(target); err != nil {
			t.Errorf("DetachDisk %s: %v", target, err)
		}
		if mountOptions(t, target) != "" {
			t.Errorf("%s still mounted after DetachDisk", target)
		}
	})
}

// TestSheepdogNodeAccessModes publishes a volume as several nodes would for
// the multi-node access modes, with SHEEPDOG_TEST_NODE set; it needs root.
func TestSheepdogNodeAccessModes(t *testing.T) {
	if os.Getenv("SHEEPDOG_TEST_NODE") == "" {
		t.Skip("SHEEPDOG_TEST_NODE not set")
	}
	s, _ := testSheepdog(t)
	ctx := context.Background()
	pid := os.Getpid()

	connect := func(name string) (string, string) {
		// xfs needs at least 300MB
		r, err := s.CreateVolume(ctx, createReq(name, 512*mib, nil))
		if err != nil {
			t.Fatalf("CreateVolume: %v", err)
		}
		vol := r.GetVolume()
		info, err := getNVMfDiskInfo(&csi.NodePublishVolumeRequest{
			VolumeId: vol.GetVolumeId(), VolumeContext: vol.GetVolumeContext()})
		if err != nil {
			t.Fatalf("getNVMfDiskInfo: %v", err)
		}
		c := getNvmfConnector(info)
		dev, err := c.Connect()
		if err != nil {
			t.Fatalf("Connect %s: %v", name, err)
		}
		t.Cleanup(func() { c.Disconnect() })
		return vol.GetVolumeId(), dev
	}

	// "" for the default filesystem
	// the kernel shows noload of ext4 as norecovery
	for _, fs := range []struct{ fsType, mkfs, noRecovery string }{
		{"ext4", "ext4", "norecovery"},
		{"xfs", "xfs", "norecovery"},
		{"", DefaultFsType, "nologreplay"},
	} {
		t.Run(fs.mkfs+"-"+fs.fsType, func(t *testing.T) {
			volID, dev := connect(fmt.Sprintf("pvc-rox-%d-%s", pid, fs.mkfs))
			dir := t.TempDir()

			// a writer formats it and leaves a file
			rw := filepath.Join(dir, "rw")
			publish(t, volID, rw, capability(false,
				csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER, fs.fsType), dev)
			if got, _ := (&mount.SafeFormatAndMount{Exec: utilexec.New()}).GetDiskFormat(dev); got != fs.mkfs {
				t.Fatalf("formatted as %q, want %q", got, fs.mkfs)
			}
			if err := os.WriteFile(filepath.Join(rw, "data"), []byte("sheepdog"), 0644); err != nil {
				t.Fatalf("write: %v", err)
			}
			if err := DetachDisk(rw); err != nil {
				t.Fatalf("DetachDisk: %v", err)
			}

			// readers of the volume on two nodes, which don't know
			// the filesystem type
			for _, n := range []string{"node1", "node2"} {
				target := filepath.Join(dir, n)
				publish(t, volID, target, capability(false,
					csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY, ""), dev)
				opts := mountOptions(t, target)
				if !strings.HasPrefix(opts, "ro,") || !strings.Contains(opts, fs.noRecovery) {
					t.Fatalf("%s mounted with %q, want ro and %s", n, opts, fs.noRecovery)
				}
				if b, err := os.ReadFile(filepath.Join(target, "data")); err != nil || string(b) != "sheepdog" {
					t.Fatalf("%s reads %q, %v", n, b, err)
				}
				err := os.WriteFile(filepath.Join(target, "new"), nil, 0644)
				if !errors.Is(err, syscall.EROFS) {
					t.Fatalf("%s could write: %v", n, err)
				}
			}
		})
	}

	t.Run("block", func(t *testing.T) {
		volID, dev := connect(fmt.Sprintf("pvc-rwx-%d", pid))
		dir := t.TempDir()
		// writers on two nodes
		for i, n := range []string{"node1", "node2"} {
			target := filepath.Join(dir, n)
			publish(t, volID, target, capability(true,
				csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER, ""), dev)
			f, err := os.OpenFile(target, os.O_WRONLY, 0)
			if err != nil {
				t.Fatalf("%s: open for writing: %v", n, err)
			}
			_, err = f.WriteAt(bytes.Repeat([]byte{byte('a' + i)}, 4096), int64(i)*4096)
			f.Close()
			if err != nil {
				t.Fatalf("%s: write: %v", n, err)
			}
		}
		// a reader
		target := filepath.Join(dir, "reader")
		publish(t, volID, target, capability(true,
			csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY, ""), dev)
		if f, err := os.OpenFile(target, os.O_WRONLY, 0); err == nil {
			_, err = f.WriteAt(make([]byte, 4096), 0)
			f.Close()
			if err == nil {
				t.Fatalf("could write to the read-only block volume")
			}
		}
		f, err := os.OpenFile(target, os.O_RDONLY|syscall.O_DIRECT, 0)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer f.Close()
		b := make([]byte, 8192+4096)
		// O_DIRECT wants an aligned buffer
		off := 4096 - int(uintptr(unsafe.Pointer(&b[0]))&4095)
		buf := b[off : off+8192]
		if _, err := f.ReadAt(buf, 0); err != nil {
			t.Fatalf("read: %v", err)
		}
		if buf[0] != 'a' || buf[4096] != 'b' {
			t.Fatalf("read %q %q, want the writes of both nodes", buf[0], buf[4096])
		}

		// publishing it with a writer mode makes it writable again
		target = filepath.Join(dir, "writer")
		publish(t, volID, target, capability(true,
			csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER, ""), dev)
		w, err := os.OpenFile(target, os.O_WRONLY, 0)
		if err != nil {
			t.Fatalf("open for writing again: %v", err)
		}
		_, err = w.WriteAt(make([]byte, 4096), 8192)
		w.Close()
		if err != nil {
			t.Fatalf("write again: %v", err)
		}
	})
}
