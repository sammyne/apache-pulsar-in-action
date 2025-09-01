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
	remoteAddr       string
	topic            string
	subscriptionName string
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

	c, err := client.Subscribe(pulsar.ConsumerOptions{
		Topic:            topic,
		SubscriptionName: subscriptionName,
		// 只有 shared 和 key-shared 类型的订阅支持延迟消息：
		// https://pulsar.apache.org/docs/3.0.x/concepts-messaging/#delayed-message-delivery
		Type: pulsar.Shared,
	})
	if err != nil {
		log.Fatalf("subscribe: %v", err)
	}
	defer c.Close()

	for {
		msg, err := c.Receive(context.Background())
		if err != nil {
			log.Fatalf("recv: %v", err)
			c.Nack(msg)
			continue
		}

		fmt.Printf("Received message : %v\n", string(msg.Payload()))
		c.Ack(msg)
	}
}

func init() {
	flag.StringVar(&remoteAddr, "remote-addr", "172.17.0.6:6650", "pulsar address")
	flag.StringVar(&topic, "topic", "persistent://manning/chapter03/example-topic", "pulsar topic")
	flag.StringVar(&subscriptionName, "subscription", "hello-world", "pulsar subscription name")
}
