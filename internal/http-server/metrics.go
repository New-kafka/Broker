package http_server

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics are the broker's message counters. They are exposed on /metrics as
// <namespace>_messages_{pushed,popped,acked}_total.
type Metrics struct {
	Pushed prometheus.Counter
	Popped prometheus.Counter
	Acked  prometheus.Counter
}

// NewMetrics builds the counters and registers them with reg.
func NewMetrics(namespace string, reg prometheus.Registerer) (*Metrics, error) {
	m := &Metrics{
		Pushed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "messages_pushed_total",
			Help:      "Messages pushed to queues.",
		}),
		Popped: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "messages_popped_total",
			Help:      "Messages removed by pop or front.",
		}),
		Acked: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "messages_acked_total",
			Help:      "Messages removed by ack.",
		}),
	}
	for _, c := range []prometheus.Collector{m.Pushed, m.Popped, m.Acked} {
		if err := reg.Register(c); err != nil {
			return nil, err
		}
	}
	return m, nil
}
