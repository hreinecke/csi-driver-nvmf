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

// A sheepdog cluster as the volume provider of the controller service.
//
// The sheep daemons export VDIs as NVMe namespaces (see sheep(8), '-i'):
//
//	subsystem  an ACL named after the subsystem NQN
//	namespace  a VDI in the ACL, with the NSID the ACL gives it
//	host       a member of the ACL; an ACL without members allows any host
//
// Every subsystem is served by every sheep, so a node connects to the NVMe
// port of each of them for multipathing.
//
// Volumes of a StorageClass share one subsystem, the 'subsysNqn' parameter
// (or --sheepdog-subsysnqn): a volume is a VDI named after the volume in its
// ACL, so its ID is "<vdi>@<subsysnqn>". A snapshot is a snapshot of the
// VDI, tagged with the snapshot name; its ID is "<tag>@<vdi>@<subsysnqn>".
//
// The cluster is configured with the dog client, which talks to a sheep over
// the network; dog serializes the changes of an ACL in the cluster itself.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/net/context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/klog/v2"
)

const (
	// StorageClass parameters
	sheepParamSubsysNqn = "subsysNqn"
	sheepParamCopies    = "copies"
	sheepParamHostNqns  = "hostNqns"
	sheepParamPortals   = "portals"

	// The volume context the node service connects with, see
	// getNVMfDiskInfo()
	ctxPortals = "targetPortals"

	// The exit code of dog for a missing object, see include/exits.h
	dogExitMissing = 5

	defaultVolumeSize = 1 << 30
	mib               = 1 << 20

	// The layout of the creation time dog prints, TIME_FORMAT of sheepdog
	dogTimeLayout = "2006-01-02T15:04:05-0700"
)

// SheepdogControllerServer is the controller service with a sheepdog cluster
// as volume provider. It implements the requests sheepdog supports, and
// leaves the others to the ControllerServer it embeds.
type SheepdogControllerServer struct {
	*ControllerServer

	dog              string
	addr             string
	port             string
	defaultSubsysNqn string

	// serializes the requests for one volume or snapshot name
	locks keyedMutex
}

var _ csi.ControllerServer = &SheepdogControllerServer{}

func NewSheepdogControllerServer(cs *ControllerServer, conf *GlobalConfig) *SheepdogControllerServer {
	return &SheepdogControllerServer{
		ControllerServer: cs,
		dog:              conf.SheepdogDog,
		addr:             conf.SheepdogAddr,
		port:             conf.SheepdogPort,
		defaultSubsysNqn: conf.SheepdogSubsysNqn,
	}
}

type keyedMutex struct {
	mu    sync.Mutex
	locks map[string]*keyedLock
}

type keyedLock struct {
	sync.Mutex
	users int
}

func (k *keyedMutex) lock(key string) func() {
	k.mu.Lock()
	if k.locks == nil {
		k.locks = map[string]*keyedLock{}
	}
	l := k.locks[key]
	if l == nil {
		l = &keyedLock{}
		k.locks[key] = l
	}
	l.users++
	k.mu.Unlock()

	l.Lock()
	return func() {
		l.Unlock()
		k.mu.Lock()
		if l.users--; l.users == 0 {
			delete(k.locks, key)
		}
		k.mu.Unlock()
	}
}

// dogError is a failed dog command; code is its exit code
type dogError struct {
	args   []string
	code   int
	stderr string
}

func (e *dogError) Error() string {
	return fmt.Sprintf("dog %s failed with exit code %d: %s",
		strings.Join(e.args, " "), e.code, strings.TrimSpace(e.stderr))
}

func isMissing(err error) bool {
	var de *dogError
	return errors.As(err, &de) && de.code == dogExitMissing
}

// run runs dog against the sheep, returning what it printed on stdout
func (s *SheepdogControllerServer) run(ctx context.Context, args ...string) ([]byte, error) {
	full := append(append([]string{}, args...), "-a", s.addr, "-p", s.port)
	cmd := exec.CommandContext(ctx, s.dog, full...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	klog.V(4).Infof("sheepdog: running %s %s", s.dog, strings.Join(full, " "))
	if err := cmd.Run(); err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return nil, &dogError{args: args, code: ee.ExitCode(),
				stderr: stderr.String()}
		}
		return nil, fmt.Errorf("can't run %s: %v", s.dog, err)
	}
	return stdout.Bytes(), nil
}

func (s *SheepdogControllerServer) runJSON(ctx context.Context, v interface{}, args ...string) error {
	out, err := s.run(ctx, append(args, "-j")...)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(out, v); err != nil {
		return fmt.Errorf("can't parse the output of dog %s: %v",
			strings.Join(args, " "), err)
	}
	return nil
}

// sheepVdi is a record of 'dog vdi list -j' and of the VDIs of 'dog acl list -j'
type sheepVdi struct {
	Name       string `json:"name"`
	VdiID      uint32 `json:"vdi_id"`
	AclID      uint32 `json:"acl_id"`
	Nsid       uint32 `json:"nsid"`
	UUID       string `json:"uuid"`
	Size       int64  `json:"vdi_size"`
	CreateTime string `json:"create_time"`
	IsSnapshot bool   `json:"is_snapshot"`
	Tag        string `json:"tag"`
}

// sheepAcl is a record of 'dog acl list -j'
type sheepAcl struct {
	Name    string     `json:"name"`
	VdiID   uint32     `json:"vdi_id"`
	Vdis    []sheepVdi `json:"vdi"`
	Members []string   `json:"member"`
}

type sheepNode struct {
	Nid   string `json:"nid"`
	IoNid string `json:"io_nid"`
}

// vdis returns the VDIs called name in the ACL acl ("any" for every ACL)
func (s *SheepdogControllerServer) vdis(ctx context.Context, acl, name string) ([]sheepVdi, error) {
	var vdis []sheepVdi
	err := s.runJSON(ctx, &vdis, "vdi", "list", "-A", acl, name)
	if isMissing(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	// dog matches names by prefix
	var match []sheepVdi
	for _, v := range vdis {
		if v.Name == name {
			match = append(match, v)
		}
	}
	return match, nil
}

// volume returns the working VDI called name in any ACL, nil if none
func (s *SheepdogControllerServer) volume(ctx context.Context, name string) (*sheepVdi, error) {
	vdis, err := s.vdis(ctx, "any", name)
	if err != nil {
		return nil, err
	}
	for i := range vdis {
		if !vdis[i].IsSnapshot {
			return &vdis[i], nil
		}
	}
	return nil, nil
}

// snapshot returns the snapshot tag of the VDI name in acl, nil if none
func (s *SheepdogControllerServer) snapshot(ctx context.Context, acl, name, tag string) (*sheepVdi, error) {
	vdis, err := s.vdis(ctx, acl, name)
	if err != nil {
		return nil, err
	}
	for i := range vdis {
		if vdis[i].IsSnapshot && vdis[i].Tag == tag {
			return &vdis[i], nil
		}
	}
	return nil, nil
}

// acl returns the ACL of the subsystem, nil if there is none
func (s *SheepdogControllerServer) acl(ctx context.Context, nqn string) (*sheepAcl, error) {
	var acls []sheepAcl
	err := s.runJSON(ctx, &acls, "acl", "list", nqn)
	if isMissing(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	for i := range acls {
		// an ACL has members, an ordinary VDI of that name doesn't
		if acls[i].Name == nqn && acls[i].Members != nil {
			return &acls[i], nil
		}
	}
	return nil, nil
}

func (s *SheepdogControllerServer) acls(ctx context.Context) ([]sheepAcl, error) {
	var acls []sheepAcl
	if err := s.runJSON(ctx, &acls, "acl", "list"); err != nil {
		return nil, err
	}
	var real []sheepAcl
	for _, a := range acls {
		if a.Members != nil {
			real = append(real, a)
		}
	}
	return real, nil
}

// ensureAcl creates the ACL of the subsystem unless it exists, allowing the
// hosts hostNqns (any host if there are none)
func (s *SheepdogControllerServer) ensureAcl(ctx context.Context, nqn string, hostNqns []string) (*sheepAcl, error) {
	unlock := s.locks.lock("acl:" + nqn)
	defer unlock()

	acl, err := s.acl(ctx, nqn)
	if err != nil || acl != nil {
		return acl, err
	}
	klog.Infof("sheepdog: creating subsystem %s", nqn)
	if _, err := s.run(ctx, "acl", "create", nqn); err != nil {
		// another controller might have created it meanwhile
		if acl, _ := s.acl(ctx, nqn); acl != nil {
			return acl, nil
		}
		return nil, err
	}
	for _, host := range hostNqns {
		if _, err := s.run(ctx, "acl", "add", "member", nqn, host); err != nil {
			return nil, err
		}
	}
	return s.acl(ctx, nqn)
}

// inAcl returns the record of the VDI vid in the ACL, nil if it isn't in it
func inAcl(acl *sheepAcl, vid uint32) *sheepVdi {
	for i := range acl.Vdis {
		if acl.Vdis[i].Name != "" && acl.Vdis[i].VdiID == vid {
			return &acl.Vdis[i]
		}
	}
	return nil
}

type portal struct {
	Transport string `json:"transport"`
	Addr      string `json:"addr"`
	Port      string `json:"port"`
}

func (p portal) String() string {
	return p.Transport + "," + p.Addr + "," + p.Port
}

// parsePortals parses "trtype,traddr,trsvcid;..."
func parsePortals(s string) ([]portal, error) {
	var portals []portal
	for _, f := range strings.Split(s, ";") {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		p := strings.Split(f, ",")
		if len(p) != 3 || p[0] == "" || p[1] == "" || p[2] == "" {
			return nil, fmt.Errorf("invalid portal %q, expected trtype,traddr,trsvcid", f)
		}
		portals = append(portals, portal{Transport: p[0], Addr: p[1], Port: p[2]})
	}
	return portals, nil
}

func formatPortals(portals []portal) string {
	var s []string
	for _, p := range portals {
		s = append(s, p.String())
	}
	return strings.Join(s, ";")
}

// parseNid parses 'tcp ip:ADDR port:PORT' as dog prints the address of a node
func parseNid(nid string) (portal, bool) {
	f := strings.Fields(nid)
	if len(f) < 3 {
		return portal{}, false
	}
	p := portal{Transport: "tcp"}
	if f[0] != "tcp" {
		// RDMA ports name the RDMA mode, e.g. 'rocev2'
		p.Transport = "rdma"
	}
	for _, a := range f[1:] {
		if v := strings.TrimPrefix(a, "ip:"); v != a {
			p.Addr = v
		} else if v := strings.TrimPrefix(a, "port:"); v != a {
			p.Port = v
		}
	}
	return p, p.Addr != "" && p.Port != ""
}

// portals returns the NVMe ports of the sheep
func (s *SheepdogControllerServer) portals(ctx context.Context) ([]portal, error) {
	var nodes []sheepNode
	if err := s.runJSON(ctx, &nodes, "node", "list"); err != nil {
		return nil, err
	}
	var portals []portal
	for _, n := range nodes {
		if p, ok := parseNid(n.IoNid); ok {
			portals = append(portals, p)
		}
	}
	if len(portals) == 0 {
		return nil, fmt.Errorf("no sheep exports VDIs over NVMe")
	}
	return portals, nil
}

func volumeID(vdi, nqn string) string {
	return vdi + "@" + nqn
}

// parseVolumeID splits a volume ID into the VDI and the subsystem NQN; the
// VDI name is a volume name, which can't contain '@'
func parseVolumeID(id string) (vdi, nqn string, err error) {
	i := strings.Index(id, "@")
	if i <= 0 || i == len(id)-1 {
		return "", "", fmt.Errorf("invalid volume ID %q", id)
	}
	return id[:i], id[i+1:], nil
}

func snapshotID(tag, vdi, nqn string) string {
	return tag + "@" + volumeID(vdi, nqn)
}

func parseSnapshotID(id string) (tag, vdi, nqn string, err error) {
	i := strings.Index(id, "@")
	if i <= 0 {
		return "", "", "", fmt.Errorf("invalid snapshot ID %q", id)
	}
	vdi, nqn, err = parseVolumeID(id[i+1:])
	if err != nil {
		return "", "", "", fmt.Errorf("invalid snapshot ID %q", id)
	}
	return id[:i], vdi, nqn, nil
}

func validName(name string) error {
	if name == "" || strings.ContainsAny(name, "@ \t\n") || len(name) > 255 {
		return fmt.Errorf("invalid name %q", name)
	}
	return nil
}

// volumeSize returns the size to create for the capacity range, in whole MiB
func volumeSize(r *csi.CapacityRange) (int64, error) {
	size := int64(defaultVolumeSize)
	if r != nil {
		if r.GetRequiredBytes() > 0 {
			size = r.GetRequiredBytes()
		} else if r.GetLimitBytes() > 0 && r.GetLimitBytes() < size {
			size = r.GetLimitBytes()
		}
	}
	size = (size + mib - 1) / mib * mib
	if r != nil && r.GetLimitBytes() > 0 && size > r.GetLimitBytes() {
		return 0, status.Errorf(codes.OutOfRange,
			"no size of whole MiB within the capacity range %v", r)
	}
	return size, nil
}

func sizeFits(size int64, r *csi.CapacityRange) bool {
	if r == nil {
		return true
	}
	if r.GetRequiredBytes() > 0 && size < r.GetRequiredBytes() {
		return false
	}
	return r.GetLimitBytes() == 0 || size <= r.GetLimitBytes()
}

func sizeArg(size int64) string {
	return strconv.FormatInt(size/mib, 10) + "M"
}

func creationTime(v *sheepVdi) *timestamppb.Timestamp {
	t, err := time.Parse(dogTimeLayout, v.CreateTime)
	if err != nil {
		return timestamppb.Now()
	}
	return timestamppb.New(t)
}

// dogStatus returns err if it is a gRPC status already, or else an internal
// error, as for a failed dog command
func dogStatus(err error, format string, a ...interface{}) error {
	if err != nil {
		if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
			return err
		}
	}
	return status.Errorf(codes.Internal, "%s: %v", fmt.Sprintf(format, a...), err)
}

func (s *SheepdogControllerServer) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	name := req.GetName()
	if err := validName(name); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := checkCapabilities(req.GetVolumeCapabilities()); err != nil {
		return nil, err
	}
	params := req.GetParameters()
	nqn := params[sheepParamSubsysNqn]
	if nqn == "" {
		nqn = s.defaultSubsysNqn
	}
	if nqn == "" || len(nqn) > NVMF_NQN_SIZE {
		return nil, status.Errorf(codes.InvalidArgument,
			"no valid %s parameter, and no --sheepdog-subsysnqn", sheepParamSubsysNqn)
	}
	size, err := volumeSize(req.GetCapacityRange())
	if err != nil {
		return nil, err
	}
	var portals []portal
	if p := params[sheepParamPortals]; p != "" {
		if portals, err = parsePortals(p); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
	}
	var hostNqns []string
	for _, h := range strings.Split(params[sheepParamHostNqns], ",") {
		if h = strings.TrimSpace(h); h != "" {
			hostNqns = append(hostNqns, h)
		}
	}

	unlock := s.locks.lock("vol:" + name)
	defer unlock()

	acl, err := s.ensureAcl(ctx, nqn, hostNqns)
	if err != nil {
		return nil, dogStatus(err, "can't set up subsystem %s", nqn)
	}

	vol, err := s.volume(ctx, name)
	if err != nil {
		return nil, dogStatus(err, "can't look up volume %s", name)
	}
	src := req.GetVolumeContentSource()
	if vol != nil {
		// A retry, or a request for another volume of the same name
		if vol.AclID != 0 && vol.AclID != acl.VdiID {
			return nil, status.Errorf(codes.AlreadyExists,
				"volume %s exists in another subsystem", name)
		}
		if !sizeFits(vol.Size, req.GetCapacityRange()) && src == nil {
			return nil, status.Errorf(codes.AlreadyExists,
				"volume %s exists with size %d", name, vol.Size)
		}
	} else {
		if err := s.createVdi(ctx, name, size, nqn, src, params); err != nil {
			return nil, err
		}
		if vol, err = s.volume(ctx, name); err != nil || vol == nil {
			return nil, dogStatus(err, "volume %s vanished after creating it", name)
		}
	}
	if vol.Size < size {
		// a clone of a smaller volume or snapshot
		if _, err := s.run(ctx, "vdi", "resize", "-A", nqn, name, sizeArg(size)); err != nil {
			return nil, dogStatus(err, "can't resize volume %s", name)
		}
		vol.Size = size
	}

	// Add it to the ACL last, which registers the namespace
	if acl, err = s.acl(ctx, nqn); err != nil || acl == nil {
		return nil, dogStatus(err, "can't look up subsystem %s", nqn)
	}
	ns := inAcl(acl, vol.VdiID)
	if ns == nil {
		if _, err := s.run(ctx, "acl", "add", "vdi", nqn, name); err != nil {
			return nil, dogStatus(err, "can't add volume %s to subsystem %s", name, nqn)
		}
		if acl, err = s.acl(ctx, nqn); err != nil || acl == nil {
			return nil, dogStatus(err, "can't look up subsystem %s", nqn)
		}
		if ns = inAcl(acl, vol.VdiID); ns == nil {
			return nil, status.Errorf(codes.Internal,
				"volume %s isn't in subsystem %s after adding it", name, nqn)
		}
	}
	if vol.UUID == "" {
		return nil, status.Errorf(codes.Internal, "volume %s has no UUID", name)
	}

	if portals == nil {
		if portals, err = s.portals(ctx); err != nil {
			return nil, dogStatus(err, "can't find the NVMe ports of the sheep")
		}
	}
	klog.Infof("sheepdog: volume %s is NSID %d of %s, UUID %s, %d bytes",
		name, ns.Nsid, nqn, vol.UUID, vol.Size)
	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      volumeID(name, nqn),
			CapacityBytes: vol.Size,
			ContentSource: src,
			VolumeContext: map[string]string{
				"nqn":          nqn,
				"deviceUUID":   vol.UUID,
				"targetTrType": portals[0].Transport,
				"targetTrAddr": portals[0].Addr,
				"targetTrPort": portals[0].Port,
				ctxPortals:     formatPortals(portals),
			},
		},
	}, nil
}

// createVdi creates the VDI of a new volume, outside the ACL: CreateVolume
// adds it once it is complete
func (s *SheepdogControllerServer) createVdi(ctx context.Context, name string, size int64, nqn string,
	src *csi.VolumeContentSource, params map[string]string) error {
	switch {
	case src == nil:
		args := []string{"vdi", "create", name, sizeArg(size)}
		if c := params[sheepParamCopies]; c != "" {
			args = append(args, "-c", c)
		}
		if _, err := s.run(ctx, args...); err != nil {
			return dogStatus(err, "can't create volume %s", name)
		}
	case src.GetSnapshot() != nil:
		tag, vdi, snqn, err := parseSnapshotID(src.GetSnapshot().GetSnapshotId())
		if err != nil {
			return status.Error(codes.NotFound, err.Error())
		}
		snap, err := s.snapshot(ctx, snqn, vdi, tag)
		if err != nil {
			return dogStatus(err, "can't look up snapshot %s of %s", tag, vdi)
		}
		if snap == nil {
			return status.Errorf(codes.NotFound, "no snapshot %s of volume %s", tag, vdi)
		}
		if snap.Size > size {
			return status.Errorf(codes.OutOfRange,
				"snapshot %s is larger than the volume", tag)
		}
		if err := s.clone(ctx, snqn, vdi, tag, name, nqn); err != nil {
			return err
		}
	case src.GetVolume() != nil:
		vdi, vnqn, err := parseVolumeID(src.GetVolume().GetVolumeId())
		if err != nil {
			return status.Error(codes.NotFound, err.Error())
		}
		vol, err := s.volume(ctx, vdi)
		if err != nil {
			return dogStatus(err, "can't look up volume %s", vdi)
		}
		if vol == nil {
			return status.Errorf(codes.NotFound, "no volume %s", vdi)
		}
		if vol.Size > size {
			return status.Errorf(codes.OutOfRange,
				"volume %s is larger than the clone", vdi)
		}
		// sheepdog clones snapshots: clone a temporary one
		tag := "csi-clone-" + name
		if snap, err := s.snapshot(ctx, vnqn, vdi, tag); err != nil {
			return dogStatus(err, "can't look up snapshot %s of %s", tag, vdi)
		} else if snap == nil {
			if _, err := s.run(ctx, "vdi", "snapshot", "-s", tag, "-A", vnqn, vdi); err != nil {
				return dogStatus(err, "can't snapshot volume %s", vdi)
			}
		}
		err = s.clone(ctx, vnqn, vdi, tag, name, nqn)
		// The clone keeps the objects it shares with the snapshot
		if _, derr := s.run(ctx, "vdi", "delete", "-s", tag, "-A", vnqn, vdi); derr != nil && !isMissing(derr) {
			klog.Warningf("sheepdog: can't delete temporary snapshot %s of %s: %v", tag, vdi, derr)
		}
		return err
	default:
		return status.Error(codes.InvalidArgument, "unsupported volume content source")
	}
	return nil
}

func (s *SheepdogControllerServer) clone(ctx context.Context, snqn, vdi, tag, name, nqn string) error {
	if snqn != nqn {
		// The clone would be in the ACL of the source
		return status.Errorf(codes.InvalidArgument,
			"can't clone %s of subsystem %s into subsystem %s", vdi, snqn, nqn)
	}
	if _, err := s.run(ctx, "vdi", "clone", "-s", tag, "-A", snqn, vdi, name); err != nil {
		return dogStatus(err, "can't clone snapshot %s of %s", tag, vdi)
	}
	return nil
}

func (s *SheepdogControllerServer) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	vdi, nqn, err := parseVolumeID(req.GetVolumeId())
	if err != nil {
		// not one of ours, so it doesn't exist
		klog.Warningf("sheepdog: DeleteVolume: %v", err)
		return &csi.DeleteVolumeResponse{}, nil
	}
	unlock := s.locks.lock("vol:" + vdi)
	defer unlock()

	vol, err := s.volume(ctx, vdi)
	if err != nil {
		return nil, dogStatus(err, "can't look up volume %s", vdi)
	}
	if vol == nil {
		return &csi.DeleteVolumeResponse{}, nil
	}
	// A VDI CreateVolume didn't add to the ACL yet is outside any ACL, or
	// in the ACL of its source for a clone; deleting the VDI makes the
	// sheep unregister its namespace. Its snapshots stay.
	acl := nqn
	if vol.AclID == 0 {
		acl = ""
	}
	args := []string{"vdi", "delete", vdi}
	if acl != "" {
		args = append(args, "-A", acl)
	}
	if _, err := s.run(ctx, args...); err != nil && !isMissing(err) {
		return nil, dogStatus(err, "can't delete volume %s", vdi)
	}
	klog.Infof("sheepdog: deleted volume %s of %s", vdi, nqn)
	return &csi.DeleteVolumeResponse{}, nil
}

func (s *SheepdogControllerServer) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	vdi, nqn, err := parseVolumeID(req.GetVolumeId())
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	size, err := volumeSize(req.GetCapacityRange())
	if err != nil {
		return nil, err
	}
	unlock := s.locks.lock("vol:" + vdi)
	defer unlock()

	vol, err := s.volume(ctx, vdi)
	if err != nil {
		return nil, dogStatus(err, "can't look up volume %s", vdi)
	}
	if vol == nil {
		return nil, status.Errorf(codes.NotFound, "no volume %s", vdi)
	}
	if vol.Size < size {
		if _, err := s.run(ctx, "vdi", "resize", "-A", nqn, vdi, sizeArg(size)); err != nil {
			return nil, dogStatus(err, "can't resize volume %s", vdi)
		}
		vol.Size = size
	}
	return &csi.ControllerExpandVolumeResponse{
		CapacityBytes: vol.Size,
		// the nodes rescan the namespace
		NodeExpansionRequired: true,
	}, nil
}

func (s *SheepdogControllerServer) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	vdi, _, err := parseVolumeID(req.GetVolumeId())
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "no volume capabilities")
	}
	vol, err := s.volume(ctx, vdi)
	if err != nil {
		return nil, dogStatus(err, "can't look up volume %s", vdi)
	}
	if vol == nil {
		return nil, status.Errorf(codes.NotFound, "no volume %s", vdi)
	}
	if err := checkCapabilities(req.GetVolumeCapabilities()); err != nil {
		return &csi.ValidateVolumeCapabilitiesResponse{Message: err.Error()}, nil
	}
	return &csi.ValidateVolumeCapabilitiesResponse{
		Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
			VolumeContext:      req.GetVolumeContext(),
			VolumeCapabilities: req.GetVolumeCapabilities(),
			Parameters:         req.GetParameters(),
		},
	}, nil
}

// checkCapabilities accepts block and filesystem volumes for a single node,
// read-only volumes for several nodes, and block volumes several nodes write
// to: every sheep serves every namespace to every host the subsystem allows
// anyway, but a filesystem mounted read-write on several nodes gets
// corrupted. It is up to the users of a multi-node block volume to
// coordinate, e.g. with NVMe reservations, which sheep supports.
func checkCapabilities(caps []*csi.VolumeCapability) error {
	if len(caps) == 0 {
		return status.Error(codes.InvalidArgument, "no volume capabilities")
	}
	for _, c := range caps {
		if c.GetBlock() == nil && c.GetMount() == nil {
			return status.Error(codes.InvalidArgument, "unsupported access type")
		}
		switch mode := c.GetAccessMode().GetMode(); mode {
		case csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER,
			csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER,
			csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
			csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY:
		case csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER:
			if c.GetBlock() == nil {
				return status.Errorf(codes.InvalidArgument,
					"access mode %v is only supported for block volumes", mode)
			}
		default:
			return status.Errorf(codes.InvalidArgument,
				"unsupported access mode %v", mode)
		}
	}
	return nil
}

func (s *SheepdogControllerServer) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	tag := req.GetName()
	if err := validName(tag); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	vdi, nqn, err := parseVolumeID(req.GetSourceVolumeId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	unlock := s.locks.lock("vol:" + vdi)
	defer unlock()

	snap, err := s.snapshot(ctx, nqn, vdi, tag)
	if err != nil {
		return nil, dogStatus(err, "can't look up snapshot %s of %s", tag, vdi)
	}
	if snap == nil {
		// A snapshot name is unique, and tags only need to be unique
		// per VDI: a snapshot of another volume of that name means
		// the name is taken
		if other, err := s.findSnapshot(ctx, tag); err != nil {
			return nil, dogStatus(err, "can't look up snapshot %s", tag)
		} else if other != "" {
			return nil, status.Errorf(codes.AlreadyExists,
				"snapshot %s is a snapshot of %s", tag, other)
		}
		if _, err := s.run(ctx, "vdi", "snapshot", "-s", tag, "-A", nqn, vdi); err != nil {
			if vol, _ := s.volume(ctx, vdi); vol == nil {
				return nil, status.Errorf(codes.NotFound, "no volume %s", vdi)
			}
			return nil, dogStatus(err, "can't snapshot volume %s", vdi)
		}
		if snap, err = s.snapshot(ctx, nqn, vdi, tag); err != nil || snap == nil {
			return nil, dogStatus(err, "snapshot %s of %s vanished after creating it", tag, vdi)
		}
	}
	klog.Infof("sheepdog: snapshot %s of volume %s of %s", tag, vdi, nqn)
	return &csi.CreateSnapshotResponse{Snapshot: csiSnapshot(snap, vdi, nqn)}, nil
}

func csiSnapshot(snap *sheepVdi, vdi, nqn string) *csi.Snapshot {
	return &csi.Snapshot{
		SnapshotId:     snapshotID(snap.Tag, vdi, nqn),
		SourceVolumeId: volumeID(vdi, nqn),
		SizeBytes:      snap.Size,
		CreationTime:   creationTime(snap),
		ReadyToUse:     true,
	}
}

// findSnapshot returns the volume ID of the snapshot tagged tag, "" if none
func (s *SheepdogControllerServer) findSnapshot(ctx context.Context, tag string) (string, error) {
	snaps, err := s.allSnapshots(ctx)
	if err != nil {
		return "", err
	}
	for _, sn := range snaps {
		if sn.vdi.Tag == tag {
			return volumeID(sn.vdi.Name, sn.nqn), nil
		}
	}
	return "", nil
}

type aclSnapshot struct {
	vdi sheepVdi
	nqn string
}

// allSnapshots returns the snapshots of the VDIs in the ACLs
func (s *SheepdogControllerServer) allSnapshots(ctx context.Context) ([]aclSnapshot, error) {
	acls, err := s.acls(ctx)
	if err != nil {
		return nil, err
	}
	var snaps []aclSnapshot
	for _, a := range acls {
		var vdis []sheepVdi
		if err := s.runJSON(ctx, &vdis, "vdi", "list", "-A", a.Name); err != nil {
			if isMissing(err) {
				continue
			}
			return nil, err
		}
		for _, v := range vdis {
			if v.IsSnapshot && v.Tag != "" && !strings.HasPrefix(v.Tag, "csi-clone-") {
				snaps = append(snaps, aclSnapshot{vdi: v, nqn: a.Name})
			}
		}
	}
	return snaps, nil
}

func (s *SheepdogControllerServer) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	tag, vdi, nqn, err := parseSnapshotID(req.GetSnapshotId())
	if err != nil {
		klog.Warningf("sheepdog: DeleteSnapshot: %v", err)
		return &csi.DeleteSnapshotResponse{}, nil
	}
	unlock := s.locks.lock("vol:" + vdi)
	defer unlock()

	// Clones of the snapshot keep the objects they share with it
	if _, err := s.run(ctx, "vdi", "delete", "-s", tag, "-A", nqn, vdi); err != nil && !isMissing(err) {
		if snap, lerr := s.snapshot(ctx, nqn, vdi, tag); lerr == nil && snap == nil {
			return &csi.DeleteSnapshotResponse{}, nil
		}
		return nil, dogStatus(err, "can't delete snapshot %s of %s", tag, vdi)
	}
	klog.Infof("sheepdog: deleted snapshot %s of volume %s of %s", tag, vdi, nqn)
	return &csi.DeleteSnapshotResponse{}, nil
}

func (s *SheepdogControllerServer) ListSnapshots(ctx context.Context, req *csi.ListSnapshotsRequest) (*csi.ListSnapshotsResponse, error) {
	var snaps []aclSnapshot
	switch {
	case req.GetSnapshotId() != "":
		tag, vdi, nqn, err := parseSnapshotID(req.GetSnapshotId())
		if err != nil {
			return &csi.ListSnapshotsResponse{}, nil
		}
		snap, err := s.snapshot(ctx, nqn, vdi, tag)
		if err != nil {
			return nil, dogStatus(err, "can't look up snapshot %s of %s", tag, vdi)
		}
		if snap != nil {
			snaps = append(snaps, aclSnapshot{vdi: *snap, nqn: nqn})
		}
	case req.GetSourceVolumeId() != "":
		vdi, nqn, err := parseVolumeID(req.GetSourceVolumeId())
		if err != nil {
			return &csi.ListSnapshotsResponse{}, nil
		}
		vdis, err := s.vdis(ctx, nqn, vdi)
		if err != nil {
			return nil, dogStatus(err, "can't list the snapshots of %s", vdi)
		}
		for _, v := range vdis {
			if v.IsSnapshot && v.Tag != "" && !strings.HasPrefix(v.Tag, "csi-clone-") {
				snaps = append(snaps, aclSnapshot{vdi: v, nqn: nqn})
			}
		}
	default:
		var err error
		if snaps, err = s.allSnapshots(ctx); err != nil {
			return nil, dogStatus(err, "can't list the snapshots")
		}
	}

	// The token is the index of the next entry
	start := 0
	if t := req.GetStartingToken(); t != "" {
		n, err := strconv.Atoi(t)
		if err != nil || n < 0 || n > len(snaps) {
			return nil, status.Errorf(codes.Aborted, "invalid starting token %q", t)
		}
		start = n
	}
	end := len(snaps)
	if m := int(req.GetMaxEntries()); m > 0 && start+m < end {
		end = start + m
	}
	resp := &csi.ListSnapshotsResponse{}
	for _, sn := range snaps[start:end] {
		v := sn.vdi
		resp.Entries = append(resp.Entries, &csi.ListSnapshotsResponse_Entry{
			Snapshot: csiSnapshot(&v, v.Name, sn.nqn),
		})
	}
	if end < len(snaps) {
		resp.NextToken = strconv.Itoa(end)
	}
	return resp, nil
}
