package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
)

var (
	remoteAddr string
	topic      string
)

func main() {
	flag.Parse()

	opts := pulsar.ClientOptions{
		URL:               fmt.Sprintf("pulsar://%s", remoteAddr),
		OperationTimeout:  30 * time.Second,
		ConnectionTimeout: 30 * time.Second,
	}
	client, err := pulsar.NewClient(opts)
	if err != nil {
		log.Fatalf("Could not instantiate Pulsar client: %v", err)
	}
	defer client.Close()

	p, err := client.CreateProducer(pulsar.ProducerOptions{Topic: topic})
	if err != nil {
		log.Fatalf("Could not spawn producer: %v", err)
	}
	defer p.Close()

	deliveryTime := time.Minute*1 + time.Second*30

	for i := range 3 {
		msg := &pulsar.ProducerMessage{
			Payload: fmt.Appendf(nil, "delayed-message-id-%d", i),
			Key:     "message-key",
			Properties: map[string]string{
				"delayed": "90sec",
			},
			EventTime:    time.Now(),
			DeliverAfter: deliveryTime,
		}

		msgID, err := p.Send(context.Background(), msg)
		if err != nil {
			log.Fatalf("send %d-th msg: %v", i, err)
		}
		fmt.Printf("msg-id[%d]='%s'\n", i, msgID)
	}
}

func init() {
	flag.StringVar(&remoteAddr, "remote-addr", "172.17.0.6:6650", "pulsar address")
	flag.StringVar(&topic, "topic", "persistent://manning/chapter03/example-topic", "pulsar topic")
}
