// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package wire

import "encoding/json"

// Requests are the fields this driver sends. They are not copies of the
// golden fixtures. A nil pointer is JSON null.

type HelloRequest struct {
	Op      string `json:"op"`
	Proto   string `json:"proto"`
	Version uint32 `json:"version"`
}

type HelloReply struct {
	Status        string `json:"status"`
	Proto         string `json:"proto"`
	Version       uint32 `json:"version"`
	DaemonVersion string `json:"daemon_version"`
}

type SandboxOp struct {
	Op        string  `json:"op"`
	SandboxID *string `json:"sandbox_id"`
	PodUID    *string `json:"pod_uid"`
}

type PauseRequest struct {
	SandboxOp
	Pod json.RawMessage `json:"pod"`
}

type SnapshotRequest struct {
	Op           string            `json:"op"`
	SandboxID    *string           `json:"sandbox_id"`
	PodUID       *string           `json:"pod_uid"`
	Name         string            `json:"name"`
	Labels       map[string]string `json:"labels"`
	IfNameExists *string           `json:"if_name_exists"`
}

type SnapshotIDRequest struct {
	Op         string `json:"op"`
	SnapshotID string `json:"snapshot_id"`
}

type RollbackRequest struct {
	Op         string  `json:"op"`
	SandboxID  *string `json:"sandbox_id"`
	PodUID     *string `json:"pod_uid"`
	SnapshotID string  `json:"snapshot_id"`
}

type ImportRequest struct {
	Op  string `json:"op"`
	Dir string `json:"dir"`
}

type ReplicateForkRequest struct {
	Op           string   `json:"op"`
	SnapshotIDs  []string `json:"snapshot_ids"`
	SandboxID    string   `json:"sandbox_id"`
	PodUID       string   `json:"pod_uid"`
	PodNamespace string   `json:"pod_namespace"`
	PodNetns     string   `json:"pod_netns"`
}

type ReplicateForked struct {
	Status string   `json:"status"`
	VMIDs  []string `json:"vm_ids"`
}

type SandboxState struct {
	Status    string `json:"status"`
	SandboxID string `json:"sandbox_id"`
	VMID      string `json:"vm_id"`
	Frozen    bool   `json:"frozen"`
}

type SnapshotTaken struct {
	Status              string `json:"status"`
	SnapshotID          string `json:"snapshot_id"`
	KeyframeUUID        string `json:"keyframe_uuid"`
	ContentDigest       string `json:"content_digest"`
	SessionsInterrupted bool   `json:"sessions_interrupted"`
	BytesMem            int64  `json:"bytes_mem"`
	BytesDisk           int64  `json:"bytes_disk"`
	CreatedAtUnix       int64  `json:"created_at_unix"`
	Incremental         bool   `json:"incremental"`
}

type SnapshotDeleted struct {
	Status     string `json:"status"`
	SnapshotID string `json:"snapshot_id"`
}

type RolledBack struct {
	Status        string          `json:"status"`
	SandboxID     string          `json:"sandbox_id"`
	VMID          string          `json:"vm_id"`
	SnapshotID    string          `json:"snapshot_id"`
	GuestCID      int64           `json:"guest_cid"`
	AgentEndpoint json.RawMessage `json:"agent_endpoint"`
}

type SnapshotRecord struct {
	SnapshotID    string            `json:"snapshot_id"`
	KeyframeUUID  string            `json:"keyframe_uuid"`
	ContentDigest string            `json:"content_digest"`
	SandboxID     string            `json:"sandbox_id"`
	PodUID        string            `json:"pod_uid"`
	VMID          string            `json:"vm_id"`
	Name          string            `json:"name"`
	Backend       string            `json:"backend"`
	CreatedAtUnix int64             `json:"created_at_unix"`
	BytesMem      int64             `json:"bytes_mem"`
	BytesDisk     int64             `json:"bytes_disk"`
	Incremental   bool              `json:"incremental"`
	MemoryMB      int64             `json:"memory_mb"`
	VCPUs         int64             `json:"vcpus"`
	Labels        map[string]string `json:"labels"`
	Disks         json.RawMessage   `json:"disks"`
	Net           json.RawMessage   `json:"net"`
}

type SnapshotList struct {
	Status    string           `json:"status"`
	Snapshots []SnapshotRecord `json:"snapshots"`
}

type BundleManifest struct {
	SchemaVersion   int64           `json:"schema_version"`
	SnapshotID      string          `json:"snapshot_id"`
	ChunkSize       int64           `json:"chunk_size"`
	Backend         string          `json:"backend"`
	Record          SnapshotRecord  `json:"record"`
	CPUProfile      json.RawMessage `json:"cpu_profile"`
	Files           json.RawMessage `json:"files"`
	HMACAnnotation  string          `json:"hmac_annotation"`
	MediaTypeConfig string          `json:"media_type_config"`
	MediaTypeRaw    string          `json:"media_type_raw"`
	MediaTypeZstd   string          `json:"media_type_zstd"`
	ZstdLevel       int64           `json:"zstd_level"`
}

type Exported struct {
	Status     string         `json:"status"`
	SnapshotID string         `json:"snapshot_id"`
	Manifest   BundleManifest `json:"manifest"`
}

type PostForkDone struct {
	Status      string   `json:"status"`
	SandboxID   string   `json:"sandbox_id"`
	VMID        string   `json:"vm_id"`
	Reseeded    bool     `json:"reseeded"`
	Hostname    string   `json:"hostname"`
	MachineID   string   `json:"machine_id"`
	SSHHostKeys []string `json:"ssh_host_keys"`
	Hooks       []string `json:"hooks"`
	GARP        []string `json:"garp"`
}

type UsageRow struct {
	SandboxID          string `json:"sandbox_id"`
	PodUID             string `json:"pod_uid"`
	VMID               string `json:"vm_id"`
	PrivateMemoryBytes uint64 `json:"private_memory_bytes"`
	SharedMemoryBytes  uint64 `json:"shared_memory_bytes"`
	CPUTimeNS          uint64 `json:"cpu_time_ns"`
	State              string `json:"state"`
}

type UsageList struct {
	Status    string     `json:"status"`
	Sandboxes []UsageRow `json:"sandboxes"`
}

type Imported struct {
	Status     string `json:"status"`
	SnapshotID string `json:"snapshot_id"`
}
