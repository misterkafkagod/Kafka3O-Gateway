package metrics

import (
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/groups"
)

func TestWritePartitionPrometheusText(t *testing.T) {
	var out strings.Builder
	err := WritePartitionPrometheusText(&out, ClusterMetrics{
		EndOffsets: EndOffsets{Topics: []TopicEndOffset{
			{Topic: "orders", Partitions: []PartitionEndOffset{{Partition: 0, EndOffset: 9007199254740995}, {Partition: 1}}},
			{Topic: "partly", Error: "partition 1: NOT_LEADER", Partitions: []PartitionEndOffset{{Partition: 0, EndOffset: 4}}},
		}},
		Groups: SummarizeConsumerGroups([]groups.ConsumerGroup{{ID: `odd"name`, Partitions: []groups.ConsumerGroupPartition{
			{Topic: "orders", Partition: 0, CommittedOffset: lag("9007199254740993"), Lag: lag("2"), Status: "ok"},
			{Topic: "orders", Partition: 1, CommittedOffset: lag("0"), Lag: lag("0"), Status: "ok"},
			{Topic: "expired", Partition: 0, CommittedOffset: lag("3"), Status: "out_of_range"},
			{Topic: "new", Partition: 0, Status: "no_commit"},
			{Topic: "down", Partition: 0, CommittedOffset: lag("-2"), Status: "unavailable"},
		}}}),
	})
	if err != nil {
		t.Fatal(err)
	}
	const want = `# HELP kafka3o_topic_partition_end_offset End offset of the partition.
# TYPE kafka3o_topic_partition_end_offset gauge
kafka3o_topic_partition_end_offset{topic="orders",partition="0"} 9007199254740995
kafka3o_topic_partition_end_offset{topic="orders",partition="1"} 0
kafka3o_topic_partition_end_offset{topic="partly",partition="0"} 4
# HELP kafka3o_consumer_group_partition_lag Messages the consumer group is behind the end of the partition.
# TYPE kafka3o_consumer_group_partition_lag gauge
kafka3o_consumer_group_partition_lag{group="odd\"name",topic="orders",partition="0"} 2
kafka3o_consumer_group_partition_lag{group="odd\"name",topic="orders",partition="1"} 0
# HELP kafka3o_consumer_group_partition_committed_offset Offset the consumer group committed for the partition.
# TYPE kafka3o_consumer_group_partition_committed_offset gauge
kafka3o_consumer_group_partition_committed_offset{group="odd\"name",topic="orders",partition="0"} 9007199254740993
kafka3o_consumer_group_partition_committed_offset{group="odd\"name",topic="orders",partition="1"} 0
kafka3o_consumer_group_partition_committed_offset{group="odd\"name",topic="expired",partition="0"} 3
# HELP kafka3o_consumer_group_partition_lag_unknown Always 1: the consumer group's lag on the partition is not known, for the given reason.
# TYPE kafka3o_consumer_group_partition_lag_unknown gauge
kafka3o_consumer_group_partition_lag_unknown{group="odd\"name",topic="expired",partition="0",reason="out_of_range"} 1
kafka3o_consumer_group_partition_lag_unknown{group="odd\"name",topic="new",partition="0",reason="no_commit"} 1
kafka3o_consumer_group_partition_lag_unknown{group="odd\"name",topic="down",partition="0",reason="unavailable"} 1
`
	if out.String() != want {
		t.Errorf("got:\n%s\nwant:\n%s", out.String(), want)
	}
}

func TestWritePartitionPrometheusText_LeavesOutFailedSections(t *testing.T) {
	var out strings.Builder
	if err := WritePartitionPrometheusText(&out, ClusterMetrics{EndOffsets: EndOffsets{Error: "refused"}, Groups: Groups{Error: "timeout"}}); err != nil || out.String() != "" {
		t.Errorf("failed sections wrote %q, %v", out.String(), err)
	}
}

// 100 groups reading 500 partitions each: 100,500 series.
func BenchmarkWritePartitionPrometheusText(b *testing.B) {
	m := ClusterMetrics{EndOffsets: EndOffsets{Topics: []TopicEndOffset{{Topic: "orders"}}}}
	var partitions []groups.ConsumerGroupPartition
	for id := range int32(500) {
		m.EndOffsets.Topics[0].Partitions = append(m.EndOffsets.Topics[0].Partitions, PartitionEndOffset{Partition: id, EndOffset: 123456789})
		partitions = append(partitions, groups.ConsumerGroupPartition{Topic: "orders", Partition: id, CommittedOffset: lag("123456700"), Lag: lag("89"), Status: "ok"})
	}
	for id := range 100 {
		m.Groups.Groups = append(m.Groups.Groups, GroupLag{Group: fmt.Sprintf("group-%d", id), Partitions: partitions})
	}
	b.ReportAllocs()
	for b.Loop() {
		_ = WritePartitionPrometheusText(io.Discard, m)
	}
}
