# Broker failure domains

[KIP-36](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/61321028/KIP-36%2BRack%2Baware%2Breplica%2Bassignment)
introduces a broker rack label. Kafka 4.1's
[StripedReplicaPlacer](https://github.com/apache/kafka/blob/4.1.0/metadata/src/main/java/org/apache/kafka/metadata/placement/StripedReplicaPlacer.java)
prioritizes distinct racks over an even broker load. An uneven rack can carry a
disproportionate share of replicas.

Cursus takes the deployment label from `broker_failure_domain` or
`BROKER_FAILURE_DOMAIN` and records it in broker registration metadata.
Choose one stable label per rack or availability zone. An empty label keeps a
legacy broker unclassified. Kafka 4.1 writes the rack with its process
incarnation in a versioned
[broker registration record](https://github.com/apache/kafka/blob/4.1.0/metadata/src/main/java/org/apache/kafka/controller/ClusterControlManager.java).
Cursus carries the JOIN label in an optional Wire field so legacy listeners
can decode the existing registration JSON during an upgrade. An upgraded
listener attaches the label to the registered incarnation.

The legacy snapshot format excludes labels because its decoder rejects
unknown fields. An active labeled process republishes its label through
Raft once per minute, even when its own local registration is current.
This lets a peer that restores a legacy snapshot recover remote labels
without requiring those processes to restart. A refresh only updates an
active matching incarnation. The periodic cost is one metadata entry per
labeled broker per minute during the legacy phase. Each entry carries the
broker ID, incarnation ID and a label of at most 128 bytes. This requires
no replica movement, replica hashing or log-data transfer.

The placement regression checks should cover unlabeled and uneven domains,
explicit leaders, unchanged existing assignments, and repeated application of
the same Raft command. Availability testing should remove the full contents of
one domain, confirm that only partitions retaining Raft quorum and the
configured ISR can acknowledge writes, and measure time to restore ISR along
with bytes read, hashed, written, and transferred by recovery.

## Activation and assignment

Upgrade all Raft members, then configure each broker with its actual rack or
availability-zone label. Confirm the labels in `CLUSTER_STATUS`. Enable
`failure_domain_placement_enabled` (`FAILURE_DOMAIN_PLACEMENT_ENABLED`) on
each broker so any leader can activate placement once all members have
registered current capabilities. Activation is durable. Brokers with an old
protocol, missing label, or a changed label for an existing ID cannot register
after activation. To move a broker to a different failure domain, admit a new
broker identity and migrate the old assignments.

The activation command records labels and process incarnations for active
brokers and every current Raft member. Restoring a legacy snapshot and
replaying that command reproduces the committed placement inputs. Retired
inactive brokers outside Raft membership do not block activation.

New partitions retain the existing deterministic hash order for leader choice
and replica tie-breaking. They prefer the least represented domain and keep
an explicitly requested leader. When active domains are fewer than replicas,
placement uses all available domains and fills the remaining slots on
distinct brokers. This preserves the configured replication factor and
allows creation when there are too few domains.

Kafka rejects an assignment when its usable broker set cannot satisfy the
requested replication factor. In Cursus the deterministic hash ring can
yield fewer distinct candidates than the active membership count. If the
candidate order and any explicit leader cannot fill the assignment, Cursus
rejects the whole topic change before publishing partition metadata. The
rejected assignment requires no replica copy or recovery work.

`CLUSTER_STATUS` reports activation, broker labels, and each partition's
known domain count and unlabeled replica count. Existing assignments stay in
place. Use these counts and the current ISR to plan explicit partition
reassignments. Move one partition at a time within the configured recovery
budget, then confirm ISR is healthy before continuing.

Raft membership and topic ISR remain independent. A topology must retain a
Raft voting majority and enough in-sync replicas after losing a domain to
continue acknowledging writes. Validate this with actual infrastructure
placement, including the disks and network paths that share each domain.
