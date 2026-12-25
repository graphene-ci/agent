package session

import (
	"maps"
	"slices"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"

	"github.com/graphene-ci/pipeline/pkg/wire"
)

// agentResource is the resource of everything the agent ships itself:
// whose machine it is, and the labels of the machine's record.
func agentResource(agentId string, labels map[string]string) *resourcepb.Resource {
	attrs := []*commonpb.KeyValue{
		strAttr("service.name", "graphene-agent"),
		strAttr("graphene.agent", agentId),
		strAttr("graphene.role", "agent"),
	}
	for _, key := range slices.Sorted(maps.Keys(labels)) {
		attrs = append(attrs, strAttr(wire.TelemetryLabelPrefix+key, labels[key]))
	}
	return &resourcepb.Resource{Attributes: attrs}
}
