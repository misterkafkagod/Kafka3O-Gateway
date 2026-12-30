package metrics

import (
	"bufio"
	"fmt"
	"io"
)

// WritePartitionPrometheusText writes offsets and lag per partition in the Prometheus text exposition format 0.0.4.
// A partition whose lag is not known has no lag line; kafka3o_consumer_group_partition_lag_unknown names it and why,
// so a group that fell out of the log's retention does not just disappear.
func WritePartitionPrometheusText(w io.Writer, m ClusterMetrics) error {
	out := bufio.NewWriter(w)
	gauge := func(name, help string) {
		fmt.Fprintf(out, "# HELP %s %s\n# TYPE %s gauge\n", name, help, name)
	}

	if m.EndOffsets.Error == "" {
		gauge("kafka3o_topic_partition_end_offset", "End offset of the partition.")
		for _, topic := range m.EndOffsets.Topics {
			name := EscapeLabelValue(topic.Topic)
			for _, partition := range topic.Partitions {
				fmt.Fprintf(out, "kafka3o_topic_partition_end_offset{topic=\"%s\",partition=\"%d\"} %d\n", name, partition.Partition, partition.EndOffset)
			}
		}
	}
	if m.Groups.Error == "" {
		gauge("kafka3o_consumer_group_partition_lag", "Messages the consumer group is behind the end of the partition.")
		for _, group := range m.Groups.Groups {
			name := EscapeLabelValue(group.Group)
			for _, partition := range group.Partitions {
				if partition.Lag != nil {
					fmt.Fprintf(out, "kafka3o_consumer_group_partition_lag{group=\"%s\",topic=\"%s\",partition=\"%d\"} %s\n", name, EscapeLabelValue(partition.Topic), partition.Partition, *partition.Lag)
				}
			}
		}
		gauge("kafka3o_consumer_group_partition_committed_offset", "Offset the consumer group committed for the partition.")
		for _, group := range m.Groups.Groups {
			name := EscapeLabelValue(group.Group)
			for _, partition := range group.Partitions {
				if partition.CommittedOffset != nil && (partition.Status == "ok" || partition.Status == "out_of_range") {
					fmt.Fprintf(out, "kafka3o_consumer_group_partition_committed_offset{group=\"%s\",topic=\"%s\",partition=\"%d\"} %s\n", name, EscapeLabelValue(partition.Topic), partition.Partition, *partition.CommittedOffset)
				}
			}
		}
		gauge("kafka3o_consumer_group_partition_lag_unknown", "Always 1: the consumer group's lag on the partition is not known, for the given reason.")
		for _, group := range m.Groups.Groups {
			name := EscapeLabelValue(group.Group)
			for _, partition := range group.Partitions {
				if partition.Lag == nil {
					fmt.Fprintf(out, "kafka3o_consumer_group_partition_lag_unknown{group=\"%s\",topic=\"%s\",partition=\"%d\",reason=\"%s\"} 1\n", name, EscapeLabelValue(partition.Topic), partition.Partition, EscapeLabelValue(partition.Status))
				}
			}
		}
	}
	return out.Flush()
}
