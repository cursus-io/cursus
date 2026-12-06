# Broker failure domains

[KIP-36](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/61321028/KIP-36%2BRack%2Baware%2Breplica%2Bassignment)
introduces a broker rack label. Kafka 4.1's
[StripedReplicaPlacer](https://github.com/apache/kafka/blob/4.1.0/metadata/src/main/java/org/apache/kafka/metadata/placement/StripedReplicaPlacer.java)
prioritizes distinct racks over an even broker load. An uneven rack can carry a
disproportionate share of replicas.

Cursus takes the deployment label from `broker_failure_domain` or
`BROKER_FAILURE_DOMAIN` and records it in broker registration metadata.
Choose one stable label per rack or availability zone. An empty label keeps a
legacy broker unclassified. During mixed-version registration, an old process
can leave the field empty. The legacy snapshot format excludes labels because
its decoder rejects unknown fields. After a legacy restore each upgraded
process reports its label again in its normal registration loop. This requires
no replica movement or log-data transfer.

The placement regression checks should cover unlabeled and uneven domains,
explicit leaders, unchanged existing assignments, and repeated application of
the same Raft command. Availability testing should remove the full contents of
one domain, confirm that only partitions retaining Raft quorum and the
configured ISR can acknowledge writes, and measure time to restore ISR along
with bytes read, hashed, written, and transferred by recovery.
