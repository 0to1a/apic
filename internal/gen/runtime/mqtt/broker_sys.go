package mqtt

import (
	"strconv"
	"time"
)

// sysInterval is how often the $SYS topics are refreshed; tests shorten it.
var sysInterval = 10 * time.Second

// sysLoop publishes broker statistics as retained QoS 0 messages under
// $SYS/broker/ (notes §12) at Start and every sysInterval until Close. Only
// filters starting with $SYS see them [MQTT-4.7.2-1]; clients cannot publish
// there (Topic Name invalid, see brokerConn.publish).
func (b *Broker) sysLoop() {
	defer b.wg.Done()
	t := time.NewTicker(sysInterval)
	defer t.Stop()
	for {
		b.mu.Lock()
		connected := len(b.conns)
		b.mu.Unlock()
		for _, v := range []struct {
			topic string
			n     int64
		}{
			{"clients/connected", int64(connected)},
			{"uptime", int64(time.Since(b.since) / time.Second)},
			{"messages/received", b.received.Load()},
			{"messages/sent", b.sent.Load()},
		} {
			b.publishAll(b.ctx, &message{topic: "$SYS/broker/" + v.topic, payload: strconv.AppendInt(nil, v.n, 10), retain: true})
		}
		select {
		case <-b.ctx.Done():
			return
		case <-t.C:
		}
	}
}
