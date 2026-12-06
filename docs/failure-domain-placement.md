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
