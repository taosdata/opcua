package opcua

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"time"

	"github.com/gopcua/opcua/debug"
	"github.com/gopcua/opcua/stats"
	"github.com/gopcua/opcua/ua"
	"golang.org/x/exp/slices"
)

type republishFunc func(context.Context, uint32, uint32) (*ua.NotificationMessage, error)

func sequenceDistance(from, to uint32) uint32 {
	if to < from {
		return math.MaxUint32 - from + to
	}
	return to - from
}

func advanceSequence(seq, count uint32) uint32 {
	return uint32((uint64(seq)-1+uint64(count))%math.MaxUint32) + 1
}

func (c *Client) republishMessage(ctx context.Context, id, seq uint32) (*ua.NotificationMessage, error) {
	req := &ua.RepublishRequest{SubscriptionID: id, RetransmitSequenceNumber: seq}
	var res *ua.RepublishResponse
	err := c.Send(ctx, req, func(value interface{}) error { return safeAssign(value, &res) })
	if err != nil {
		return nil, err
	}
	if res == nil || res.ResponseHeader == nil {
		return nil, ua.StatusBadUnexpectedError
	}
	if res.ResponseHeader.ServiceResult != ua.StatusOK {
		return nil, res.ResponseHeader.ServiceResult
	}
	return res.NotificationMessage, nil
}

func validateReplay(message *ua.NotificationMessage, expected uint32) error {
	if message == nil || len(message.NotificationData) == 0 {
		return fmt.Errorf("Republish returned no notification data for sequence %d", expected)
	}
	if message.SequenceNumber != expected {
		return fmt.Errorf("received sequence %d instead of %d", message.SequenceNumber, expected)
	}
	return nil
}

var errRepublishTimeout = errors.New("OPC UA Republish timed out")

func republishUnavailable(err error) bool {
	return errors.Is(err, ua.StatusBadMessageNotAvailable) || errors.Is(err, ua.StatusBadSequenceNumberUnknown)
}

// Give a slow Republish one retry before returning control to Publish or the
// session monitor. The secure channel already applies the configured request timeout.
func (c *Client) fetchRepublish(ctx context.Context, fetch republishFunc, id, seq uint32) (*ua.NotificationMessage, error) {
	message, err := fetch(ctx, id, seq)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if !errors.Is(err, ua.StatusBadTimeout) && !errors.Is(err, context.DeadlineExceeded) {
		return message, err
	}
	if err := waitForPublishRetry(ctx, c.cfg.sechan.ReconnectInterval); err != nil {
		return nil, err
	}
	message, err = fetch(ctx, id, seq)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if errors.Is(err, ua.StatusBadTimeout) || errors.Is(err, context.DeadlineExceeded) {
		return nil, fmt.Errorf("%w for subscription %d at sequence %d: %w", errRepublishTimeout, id, seq, err)
	}
	return message, err
}

func waitForPublishRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

func isRepublishConnectionError(err error) bool {
	if errors.Is(err, io.EOF) {
		return true
	}
	var status ua.StatusCode
	if !errors.As(err, &status) {
		return false
	}
	switch status {
	case ua.StatusBadSessionIDInvalid, ua.StatusBadSessionClosed, ua.StatusBadSessionNotActivated,
		ua.StatusBadSubscriptionIDInvalid, ua.StatusBadNoSubscription,
		ua.StatusBadSecureChannelIDInvalid, ua.StatusBadSecureChannelClosed,
		ua.StatusBadServerNotConnected, ua.StatusBadConnectionClosed:
		return true
	default:
		return false
	}
}

func validPublishResponse(res *ua.PublishResponse) bool {
	return res != nil && res.NotificationMessage != nil && res.NotificationMessage.SequenceNumber != 0
}

func (c *Client) handlePublishResponse(ctx context.Context, res *ua.PublishResponse, fetch republishFunc) error {
	c.deliveryMu.Lock()
	defer c.deliveryMu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if !validPublishResponse(res) {
		debug.Printf("OPC UA Publish returned a missing or invalid notification sequence.")
		return ua.StatusBadUnexpectedError
	}
	c.subMux.RLock()
	sub := c.subs[res.SubscriptionID]
	c.subMux.RUnlock()
	if sub == nil {
		return nil
	}
	message := res.NotificationMessage
	gap := sequenceDistance(sub.nextSeq, message.SequenceNumber)
	if gap > math.MaxInt32 {
		return nil
	}
	if gap > 0 {
		if err := c.recoverGap(ctx, sub, gap, res.AvailableSequenceNumbers, fetch, false); err != nil {
			return err
		}
	}
	if len(message.NotificationData) == 0 {
		return nil
	}
	return c.deliver(ctx, sub, message, true)
}

func (c *Client) recoverGap(ctx context.Context, sub *Subscription, count uint32, available []uint32, fetch republishFunc, restoring bool) error {
	start := sub.nextSeq
	end := advanceSequence(start, count)
	stats.Subscription().Add("SequenceGaps", 1)
	stats.Subscription().Add("MissingNotifications", int64(count))
	debug.Printf("OPC UA subscription %d is missing %d notifications starting at sequence %d; checking the retransmission queue.", sub.SubscriptionID, count, start)
	var candidates []uint32
	for _, seq := range available {
		if seq != 0 && sequenceDistance(start, seq) < count {
			candidates = append(candidates, seq)
		}
	}
	sort.Slice(candidates, func(left, right int) bool {
		return sequenceDistance(start, candidates[left]) < sequenceDistance(start, candidates[right])
	})
	for _, seq := range slices.Compact(candidates) {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.skipMissing(sub, seq, ua.StatusBadMessageNotAvailable)
		message, err := c.fetchRepublish(ctx, fetch, sub.SubscriptionID, seq)
		if republishUnavailable(err) {
			c.skipMissing(sub, advanceSequence(seq, 1), err)
			continue
		}
		if err == nil {
			err = validateReplay(message, seq)
		}
		if err != nil {
			debug.Printf("OPC UA Republish was interrupted for subscription %d at sequence %d: %v", sub.SubscriptionID, seq, err)
			return err
		}
		if restoring {
			notifyCtx, cancel := context.WithTimeout(ctx, c.cfg.sechan.RequestTimeout)
			err = c.deliver(notifyCtx, sub, message, true)
			cancel()
		} else {
			err = c.deliver(ctx, sub, message, true)
		}
		if err != nil {
			return err
		}
		stats.Subscription().Add("RepublishedNotifications", 1)
	}
	c.skipMissing(sub, end, ua.StatusBadMessageNotAvailable)
	return nil
}

func (c *Client) skipMissing(sub *Subscription, until uint32, reason error) {
	count := sequenceDistance(sub.nextSeq, until)
	if count == 0 {
		return
	}
	stats.Subscription().Add("UnrecoverableNotifications", int64(count))
	debug.Printf("OPC UA Republish could not recover %d notifications for subscription %d starting at sequence %d: %v", count, sub.SubscriptionID, sub.nextSeq, reason)
	sub.nextSeq = until
	sub.deliveredParts = 0
}

func (c *Client) deliver(ctx context.Context, sub *Subscription, message *ua.NotificationMessage, acknowledge bool) error {
	if sub.deliveredParts > len(message.NotificationData) {
		return ua.StatusBadUnexpectedError
	}
	for _, data := range message.NotificationData[sub.deliveredParts:] {
		notification := &PublishNotificationData{SubscriptionID: sub.SubscriptionID}
		if data == nil || data.Value == nil {
			notification.Error = fmt.Errorf("missing NotificationData parameter")
		} else {
			switch data.Value.(type) {
			case *ua.DataChangeNotification, *ua.EventNotificationList, *ua.StatusChangeNotification:
				notification.Value = data.Value
			default:
				notification.Error = fmt.Errorf("unknown NotificationData parameter: %T", data.Value)
			}
		}
		if err := sub.notify(ctx, notification); err != nil {
			return err
		}
		sub.deliveredParts++
	}
	c.subMux.Lock()
	defer c.subMux.Unlock()
	if c.subs[sub.SubscriptionID] != sub {
		return context.Canceled
	}
	sub.nextSeq = advanceSequence(message.SequenceNumber, 1)
	sub.deliveredParts = 0
	if acknowledge {
		c.pendingAcks = append(c.pendingAcks, &ua.SubscriptionAcknowledgement{SubscriptionID: sub.SubscriptionID, SequenceNumber: message.SequenceNumber})
	}
	return nil
}
