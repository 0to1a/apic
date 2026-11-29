module github.com/0to1a/apic/internal/gen/runtime/mqtt/interop

go 1.26.0

require (
	github.com/0to1a/apic v0.0.0
	github.com/eclipse/paho.golang v0.24.0
	github.com/mochi-mqtt/server/v2 v2.7.9
	github.com/stretchr/testify v1.12.1
)

require (
	github.com/gorilla/websocket v1.5.3 // indirect
	github.com/rs/xid v1.4.0 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

replace github.com/0to1a/apic => ../../../../..
