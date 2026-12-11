# sheepdog as volume provider

With `--backend=sheepdog` the controller service provisions volumes on a
[sheepdog](https://github.com/sheepdog/sheepdog) cluster whose sheep daemons
export VDIs over NVMe-oF (started with `-i`, see sheep(8)). The node service
is the same as for any other target: it connects to the subsystem of a
volume and finds the namespace by its UUID.

Supported: creating and deleting volumes, block and filesystem volumes,
expansion, snapshots, restoring a snapshot, cloning a volume, and
multipathing over the NVMe ports of all the sheep.

## Access modes

| Access mode | Kubernetes | Volumes |
|-------------|------------|---------|
| `SINGLE_NODE_WRITER` (and the single writer variants) | ReadWriteOnce, ReadWriteOncePod | block, filesystem |
| `SINGLE_NODE_READER_ONLY` | | block, filesystem |
| `MULTI_NODE_READER_ONLY` | ReadOnlyMany | block, filesystem |
| `MULTI_NODE_MULTI_WRITER` | ReadWriteMany | block only |

Every sheep serves every namespace to every host the subsystem allows, so
several nodes can use a volume at the same time; but a filesystem mounted
read-write on several nodes gets corrupted, so ReadWriteMany is for block
volumes only (`volumeMode: Block`). Their users coordinate themselves, e.g.
a clustered filesystem, or NVMe reservations, which sheep supports.

The node service mounts the filesystem of a read-only volume read-only and
without replaying its journal (`noload` for ext3/ext4, `norecovery` for xfs,
`nologreplay` for btrfs): even a read-only mount writes to the device to
replay it, under the feet of the other nodes. It never formats a volume it
publishes read-only. For the read-only access modes it also marks the block
device of the volume on the node read-only (BLKROSET), as neither a
read-only bind mount nor a read-only mount keeps anybody from writing to the
device; publishing the volume with a writer access mode clears that again.
A read-only publish of a volume of a writer access mode (`readOnly: true`
in a pod) only gets the read-only mount, as other pods on the node might
write to the volume.

A filesystem volume without a fsType (no `csi.storage.k8s.io/fstype`
parameter in the StorageClass) is formatted with btrfs.

## How volumes map to sheepdog

sheepdog exports the VDIs of an ACL as the namespaces of an NVMe subsystem
named after the ACL; the members of the ACL are the host NQNs the subsystem
allows, an ACL without members allows any host.

* A StorageClass has one subsystem, its `subsysNqn` parameter, or the
  `--sheepdog-subsysnqn` of the controller. The controller creates its ACL
  with the first volume, allowing the hosts of the `hostNqns` parameter
  (any host if there are none). It never deletes the ACL.
* A volume is a VDI named after the volume in that ACL, which gives it the
  lowest free NSID (at most 1024 volumes per subsystem). Its volume ID is
  `<vdi>@<subsysnqn>`, the namespace UUID is the UUID sheep gave the VDI.
* A snapshot is a snapshot of the VDI, tagged with the snapshot name. Its ID
  is `<tag>@<vdi>@<subsysnqn>`. Deleting a volume keeps its snapshots, and
  deleting a snapshot keeps the volumes restored from it.
* Restoring a snapshot clones it; cloning a volume clones a temporary
  snapshot `csi-clone-<new volume>`, which is deleted right after. A clone
  stays in the subsystem of its source.

Access control is per StorageClass: every host the subsystem allows can
connect to every volume of it. Use StorageClasses with subsystems of their
own, and `hostNqns`, to separate volumes.

Each sheep serves every subsystem, so a node connects to the NVMe port of
every sheep, as `dog node list` shows them, or to the `portals` of the
StorageClass. The volumes of a subsystem on a node share its controllers:
the node service disconnects them with the last of its volumes.

## StorageClass parameters

| Parameter   | Meaning |
|-------------|---------|
| `subsysNqn` | the subsystem of the volumes, default `--sheepdog-subsysnqn` |
| `copies`    | the redundancy of a new volume, as `dog vdi create -c`: a number of copies, or `DATA:PARITY` for erasure coding; default the cluster's |
| `hostNqns`  | comma separated host NQNs the subsystem allows, when the controller creates it |
| `portals`   | semicolon separated `trtype,traddr,trsvcid` NVMe ports the nodes connect to; default the NVMe ports of all the sheep |

## Controller options

| Option                 | Default     | Meaning |
|------------------------|-------------|---------|
| `--backend`            |             | `sheepdog` |
| `--sheepdog-dog`       | `dog`       | the dog binary |
| `--sheepdog-addr`      | `127.0.0.1` | the address of a sheep |
| `--sheepdog-port`      | `7000`      | its port |
| `--sheepdog-subsysnqn` |             | the subsystem of StorageClasses without `subsysNqn` |

## Deploying

1. Build the plugin with `make`, and the image:

       docker build -f Dockerfile.sheepdog -t nvmfplugin-sheepdog:latest .

   The image builds dog from the `nofuse` branch of
   https://github.com/hreinecke/sheepdog.git, which has the NVMe-oF support;
   `--build-arg SHEEPDOG_REPO=...` and `--build-arg SHEEPDOG_BRANCH=...`
   select another repository or branch (BuildKit fetches it, with its
   submodules, at every build). dog is built without io_uring, which the
   default seccomp profiles of docker and Kubernetes don't allow.

2. For snapshots, install the VolumeSnapshot CRDs and the snapshot
   controller of [external-snapshotter](https://github.com/kubernetes-csi/external-snapshotter).

3. Set `SHEEPDOG_ADDR` and `--sheepdog-subsysnqn` in
   `deploy/kubernetes/sheepdog/csi-sheepdog-controller.yaml`, use the image
   of step 1 in `deploy/kubernetes/csi-nvmf-node.yaml`, and apply:

       kubectl apply -f deploy/kubernetes/csi-nvmf-rbac.yaml
       kubectl apply -f deploy/kubernetes/sheepdog/csi-sheepdog-rbac.yaml
       kubectl apply -f deploy/kubernetes/csi-nvmf-driver.yaml
       kubectl apply -f deploy/kubernetes/sheepdog/csi-sheepdog-controller.yaml
       kubectl apply -f deploy/kubernetes/csi-nvmf-node.yaml

   The nodes need `nvme-tcp` (or `nvme-rdma`) loaded and must reach the
   NVMe ports of the sheep; enable native NVMe multipathing
   (`nvme_core.multipath=Y`) for failover between them.

4. See `examples/kubernetes/sheepdog-example` for a StorageClass, volumes,
   snapshots, restores and clones.

## Testing

The unit tests need nothing; the tests against a cluster create and remove
a subsystem of their own:

    go test ./pkg/nvmf/
    SHEEPDOG_TEST_DOG=/path/to/dog go test -run Sheepdog -v ./pkg/nvmf/

`SHEEPDOG_TEST_ADDR` and `SHEEPDOG_TEST_PORT` name the sheep, default
`127.0.0.1:7000`. With `SHEEPDOG_TEST_NODE=1`, run as root, the tests also
connect two volumes on this host through all the NVMe ports of the sheep,
like the node service does:

    go test -c -o nvmf.test ./pkg/nvmf/
    sudo SHEEPDOG_TEST_DOG=/path/to/dog SHEEPDOG_TEST_NODE=1 ./nvmf.test -test.run Sheepdog -test.v
