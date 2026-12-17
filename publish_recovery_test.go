package opcua

import (
	"context"
	"testing"
	"time"

	"github.com/gopcua/opcua/ua"
)

func TestPublishTimeoutLeavesHeadroomAfterKeepAlive(t *testing.T) {
	client, err := NewClient("", RequestTimeout(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}

	sub := &Subscription{
		c:                         client,
		RevisedPublishingInterval: 100 * time.Millisecond,
		RevisedMaxKeepAliveCount:  300,
	}
	if got, want := sub.publishTimeout(), 45*time.Second; got != want {
		t.Fatalf("publish timeout = %s, want %s", got, want)
	}
}

func TestPublishResponseRepublishesSequenceGap(t *testing.T) {
	client, err := NewClient("")
	if err != nil {
		t.Fatal(err)
	}
	notifications := make(chan *PublishNotificationData, 4)
	sub := &Subscription{c: client, SubscriptionID: 7, nextSeq: 2, Notifs: notifications}
	client.subs[7] = sub

	var requested []uint32
	fetch := func(_ context.Context, id, sequence uint32) (*ua.NotificationMessage, error) {
		if id != 7 {
			t.Fatalf("republish subscription = %d, want 7", id)
		}
		requested = append(requested, sequence)
		return testNotification(sequence), nil
	}
	response := &ua.PublishResponse{
		SubscriptionID:           7,
		NotificationMessage:      testNotification(3),
		AvailableSequenceNumbers: []uint32{2},
	}

	if err := client.handlePublishResponse(context.Background(), response, fetch); err != nil {
		t.Fatal(err)
	}
	if len(requested) != 1 || requested[0] != 2 {
		t.Fatalf("republish requests = %v, want [2]", requested)
	}
	if got := sub.nextSeq; got != 4 {
		t.Fatalf("next sequence = %d, want 4", got)
	}
	if len(client.pendingAcks) != 2 {
		t.Fatalf("ack count = %d, want 2", len(client.pendingAcks))
	}
	for want := uint32(2); want <= 3; want++ {
		select {
		case notification := <-notifications:
			data, ok := notification.Value.(*ua.DataChangeNotification)
			if !ok || len(data.MonitoredItems) != 1 || data.MonitoredItems[0].ClientHandle != want {
				t.Fatalf("notification for sequence %d = %#v", want, notification.Value)
			}
		case <-time.After(time.Second):
			t.Fatalf("missing notification for sequence %d", want)
		}
	}
}

func TestPublishResponseSkipsUnavailableSequenceGap(t *testing.T) {
	client, err := NewClient("")
	if err != nil {
		t.Fatal(err)
	}
	notifications := make(chan *PublishNotificationData, 2)
	sub := &Subscription{c: client, SubscriptionID: 7, nextSeq: 2, Notifs: notifications}
	client.subs[7] = sub

	response := &ua.PublishResponse{SubscriptionID: 7, NotificationMessage: testNotification(4)}
	if err := client.handlePublishResponse(context.Background(), response, func(context.Context, uint32, uint32) (*ua.NotificationMessage, error) {
		t.Fatal("republish should not be attempted without available sequence numbers")
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := sub.nextSeq; got != 5 {
		t.Fatalf("next sequence = %d, want 5", got)
	}
	if got := len(client.pendingAcks); got != 1 {
		t.Fatalf("ack count = %d, want 1 for the received notification", got)
	}
	if got := len(notifications); got != 1 {
		t.Fatalf("notification count = %d, want 1", got)
	}
}

func testNotification(sequence uint32) *ua.NotificationMessage {
	return &ua.NotificationMessage{
		SequenceNumber: sequence,
		NotificationData: []*ua.ExtensionObject{{
			Value: &ua.DataChangeNotification{
				MonitoredItems: []*ua.MonitoredItemNotification{{ClientHandle: sequence}},
			},
		}},
	}
}
