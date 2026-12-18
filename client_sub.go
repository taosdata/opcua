package opcua

import (
	"context"
	"io"
	"math"
	"time"

	"github.com/gopcua/opcua/debug"
	"github.com/gopcua/opcua/errors"
	"github.com/gopcua/opcua/stats"
	"github.com/gopcua/opcua/ua"
	"github.com/gopcua/opcua/uasc"
	"golang.org/x/exp/slices"
)

// Subscribe creates a Subscription with given parameters.
// Parameters that have not been set are set to their default values.
// See opcua.DefaultSubscription* constants
func (c *Client) Subscribe(ctx context.Context, params *SubscriptionParameters, notifyCh chan<- *PublishNotificationData) (*Subscription, error) {
	stats.Client().Add("Subscribe", 1)

	if params == nil {
		params = &SubscriptionParameters{}
	}

	params.setDefaults()
	req := &ua.CreateSubscriptionRequest{
		RequestedPublishingInterval: float64(params.Interval / time.Millisecond),
		RequestedLifetimeCount:      params.LifetimeCount,
		RequestedMaxKeepAliveCount:  params.MaxKeepAliveCount,
		PublishingEnabled:           true,
		MaxNotificationsPerPublish:  params.MaxNotificationsPerPublish,
		Priority:                    params.Priority,
	}

	var res *ua.CreateSubscriptionResponse
	err := c.Send(ctx, req, func(v interface{}) error {
		return safeAssign(v, &res)
	})
	if err != nil {
		return nil, err
	}
	if res.ResponseHeader.ServiceResult != ua.StatusOK {
		return nil, res.ResponseHeader.ServiceResult
	}

	stats.Subscription().Add("Count", 1)

	sub := &Subscription{
		SubscriptionID:            res.SubscriptionID,
		RevisedPublishingInterval: time.Duration(res.RevisedPublishingInterval * float64(time.Millisecond)),
		RevisedLifetimeCount:      res.RevisedLifetimeCount,
		RevisedMaxKeepAliveCount:  res.RevisedMaxKeepAliveCount,
		Notifs:                    notifyCh,
		done:                      make(chan struct{}),
		items:                     make(map[uint32]*monitoredItem),
		params:                    params,
		nextSeq:                   1,
		c:                         c,
	}

	c.subMux.Lock()
	defer c.subMux.Unlock()

	if sub.SubscriptionID == 0 || c.subs[sub.SubscriptionID] != nil {
		// this should not happen and is usually indicative of a server bug
		// see: Part 4 Section 5.13.2.2, Table 88 – CreateSubscription Service Parameters
		return nil, ua.StatusBadSubscriptionIDInvalid
	}

	c.subs[sub.SubscriptionID] = sub
	c.updatePublishTimeout_NeedsSubMuxRLock()
	// The connection monitor controls publishing during subscription recovery.
	c.publishMu.Lock()
	if c.State() == Connected {
		c.setPublishStateLocked(false)
	}
	c.publishMu.Unlock()
	return sub, nil
}

// SubscriptionIDs gets a list of subscriptionIDs
func (c *Client) SubscriptionIDs() []uint32 {
	c.subMux.RLock()
	defer c.subMux.RUnlock()

	var ids []uint32
	for id := range c.subs {
		ids = append(ids, id)
	}
	return ids
}

// recreateSubscriptions creates new subscriptions
// with the same parameters to replace the previous ones
func (c *Client) recreateSubscription(ctx context.Context, id uint32) (uint32, error) {
	c.deliveryMu.Lock()
	defer c.deliveryMu.Unlock()
	c.subMux.Lock()
	defer c.subMux.Unlock()

	sub, ok := c.subs[id]
	if !ok {
		return 0, nil
	}
	err := sub.recreate_NeedsSubMuxLock(ctx)
	return sub.SubscriptionID, err
}

// transferSubscriptions ask the server to transfer the given subscriptions
// of the previous session to the current one.
func (c *Client) transferSubscriptions(ctx context.Context, ids []uint32) (*ua.TransferSubscriptionsResponse, error) {
	req := &ua.TransferSubscriptionsRequest{
		SubscriptionIDs:   ids,
		SendInitialValues: false,
	}

	var res *ua.TransferSubscriptionsResponse
	err := c.Send(ctx, req, func(v interface{}) error {
		return safeAssign(v, &res)
	})
	return res, err
}

// republishSubscriptions sends republish requests for the given subscription id.
func (c *Client) republishSubscription(ctx context.Context, id uint32, availableSeq []uint32) error {
	c.deliveryMu.Lock()
	defer c.deliveryMu.Unlock()
	c.subMux.RLock()
	sub := c.subs[id]
	c.subMux.RUnlock()

	if sub == nil {
		return errors.Errorf("invalid subscription id %d", id)
	}

	debug.Printf("republishing subscription %d", sub.SubscriptionID)
	return c.sendRepublishRequests(ctx, sub, availableSeq)
}

func (c *Client) sendRepublishRequests(ctx context.Context, sub *Subscription, available []uint32) error {
	if len(available) > 0 {
		var count uint32
		for _, seq := range available {
			if distance := sequenceDistance(sub.nextSeq, seq); seq != 0 && distance <= math.MaxInt32 {
				if distance+1 > count {
					count = distance + 1
				}
			}
		}
		if count > 0 {
			return c.recoverGap(ctx, sub, count, available, c.republishMessage, true)
		}
		return nil
	}
	for {
		message, err := c.republishMessage(ctx, sub.SubscriptionID, sub.nextSeq)
		if errors.Is(err, ua.StatusBadMessageNotAvailable) || (err == nil && message != nil && len(message.NotificationData) == 0) {
			return nil
		}
		if err == nil {
			err = validateReplay(message, sub.nextSeq)
		}
		if err != nil {
			debug.Printf("OPC UA Republish failed while restoring subscription %d at sequence %d: %v", sub.SubscriptionID, sub.nextSeq, err)
			return err
		}
		notifyCtx, cancel := context.WithTimeout(ctx, c.cfg.sechan.RequestTimeout)
		err = c.deliver(notifyCtx, sub, message, true)
		cancel()
		if err != nil {
			return err
		}
		stats.Subscription().Add("RepublishedNotifications", 1)
	}
}

// registerSubscription_NeedsSubMuxLock registers a subscription
func (c *Client) registerSubscription_NeedsSubMuxLock(sub *Subscription) error {
	if sub.SubscriptionID == 0 {
		return ua.StatusBadSubscriptionIDInvalid
	}

	if _, ok := c.subs[sub.SubscriptionID]; ok {
		return errors.Errorf("SubscriptionID %d already registered", sub.SubscriptionID)
	}

	c.subs[sub.SubscriptionID] = sub
	return nil
}

func (c *Client) forgetSubscription(ctx context.Context, id uint32) {
	c.subMux.Lock()
	c.forgetSubscription_NeedsSubMuxLock(ctx, id)
	c.subMux.Unlock()
}

func (c *Client) forgetSubscription_NeedsSubMuxLock(ctx context.Context, id uint32) {
	if sub := c.subs[id]; sub != nil && sub.done != nil {
		close(sub.done)
	}
	c.dropAcks_NeedsSubMuxLock(id)
	delete(c.subs, id)
	c.updatePublishTimeout_NeedsSubMuxRLock()
	stats.Subscription().Add("Count", -1)

	if len(c.subs) == 0 {
		// todo(fs): are we holding the lock too long here?
		// todo(fs): consider running this as a go routine
		c.pauseSubscriptions(ctx)
	}
}

func (c *Client) dropAcks_NeedsSubMuxLock(id uint32) {
	pending := c.pendingAcks[:0]
	for _, ack := range c.pendingAcks {
		if ack.SubscriptionID != id {
			pending = append(pending, ack)
		}
	}
	c.pendingAcks = pending
}

func (c *Client) updatePublishTimeout_NeedsSubMuxRLock() {
	maxTimeout := uasc.MaxTimeout
	for _, s := range c.subs {
		if d := s.publishTimeout(); d < maxTimeout {
			maxTimeout = d
		}
	}
	c.setPublishTimeout(maxTimeout)
}

func (c *Client) notifySubscriptionOfError(ctx context.Context, subID uint32, err error) {
	c.subMux.RLock()
	s := c.subs[subID]
	c.subMux.RUnlock()

	if s == nil {
		return
	}
	go s.notify(ctx, &PublishNotificationData{Error: err})
}

func (c *Client) notifyAllSubscriptionsOfError(ctx context.Context, err error) {
	c.subMux.RLock()
	defer c.subMux.RUnlock()

	for _, s := range c.subs {
		go func(s *Subscription) {
			s.notify(ctx, &PublishNotificationData{Error: err})
		}(s)
	}
}

func (c *Client) pauseSubscriptions(_ context.Context) {
	c.setPublishState(true)
}

func (c *Client) resumeSubscriptions(_ context.Context) {
	c.setPublishState(false)
}

func (c *Client) setPublishState(paused bool) {
	c.publishMu.Lock()
	defer c.publishMu.Unlock()
	c.setPublishStateLocked(paused)
}

// setPublishStateLocked updates the loop and wakes it while publishMu is held.
func (c *Client) setPublishStateLocked(paused bool) {
	c.publishPaused = paused
	if paused && c.publishCancel != nil {
		c.publishCancel()
	}
	c.publishGeneration++
	select {
	case c.publishWake <- struct{}{}:
	default:
	}
}

// monitorSubscriptions sends publish requests and handles publish responses
// for all active subscriptions.
func (c *Client) monitorSubscriptions(ctx context.Context) {
	defer c.resetPublishFailures()
	dlog := debug.NewPrefixLogger("sub: ")
	defer dlog.Print("done")

	var lastResponse time.Time
	var lastGeneration uint64
	var lastSession *Session
	for {
		c.publishMu.Lock()
		if c.publishPaused {
			c.publishMu.Unlock()
			lastResponse = time.Time{}
			c.resetPublishFailures()
			select {
			case <-ctx.Done():
				return
			case <-c.publishWake:
				continue
			}
		}
		generation := c.publishGeneration
		session := c.Session()
		requestCtx, cancel := context.WithCancel(ctx)
		c.publishCancel = cancel
		c.publishMu.Unlock()

		if lastResponse.IsZero() || lastGeneration != generation || lastSession != session {
			lastResponse = time.Now()
			lastGeneration, lastSession = generation, session
			c.resetPublishFailures()
		}
		deadline := lastResponse.Add(c.publishStallTimeout())
		res, err := c.awaitPublishResponse(requestCtx, deadline, c.sendPublishRequest)
		if err == errPublishStalled {
			if c.markPublishStalled(session, generation) {
				debug.Printf("OPC UA Publish stalled after %s without a response (auto reconnect: %t)", time.Since(lastResponse), c.cfg.sechan.AutoReconnect)
			} else {
				err = nil
			}
		} else if requestCtx.Err() == nil {
			valid := err == nil && validPublishResponse(res)
			err = c.handlePublishResult(requestCtx, ctx, res, err)
			if valid {
				// Time spent delivering or recovering a received response is
				// local work. Start waiting for server progress again afterward.
				lastResponse = time.Now()
			}
		}
		cancel()
		if ctx.Err() != nil {
			return
		}
		c.publishMu.Lock()
		c.publishCancel = nil
		if err != nil && c.publishGeneration == generation {
			dlog.Print("error: ", err.Error())
			c.publishPaused = true
			c.publishGeneration++
		}
		c.publishMu.Unlock()
	}
}

var errPublishStalled = errors.New("OPC UA Publish stalled")

func (c *Client) resetPublishFailures() {
	if c.publishTimeouts != 0 {
		stats.Subscription().Add("ConsecutivePublishTimeouts", -c.publishTimeouts)
		c.publishTimeouts = 0
	}
	c.publishFailures = 0
}

func (c *Client) publishFailure(err error) {
	c.publishFailures++
	if err == ua.StatusBadTimeout {
		c.publishTimeouts++
		stats.Subscription().Add("ConsecutivePublishTimeouts", 1)
		stats.Subscription().Add("PublishTimeouts", 1)
	}
	if now := time.Now(); !now.Before(c.nextPublishWarn) {
		c.nextPublishWarn = now.Add(time.Minute)
		debug.Printf("OPC UA Publish failed after %d consecutive failures (timeout %s): %v", c.publishFailures, c.publishTimeout(), err)
	}
}

func (c *Client) publishStallTimeout() time.Duration {
	// The retry margin also covers the secure channel's response leniency.
	const retryMargin = 10 * time.Second
	const minimum = time.Minute
	timeout := c.publishTimeout() + retryMargin
	if timeout < minimum {
		return minimum
	}
	return timeout
}

func (c *Client) awaitPublishResponse(ctx context.Context, deadline time.Time, send func(context.Context) (*ua.PublishResponse, error)) (*ua.PublishResponse, error) {
	waitCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	res, err := send(waitCtx)
	if ctx.Err() != nil {
		return res, ctx.Err()
	}
	switch err {
	case ua.StatusBadTooManyPublishRequests:
		c.publishFailure(err)
		// Give the server's outstanding request time to complete.
		if waitErr := waitForPublishRetry(waitCtx, time.Second); waitErr != nil {
			err = waitErr
		}
	case ua.StatusBadTimeout:
		c.publishFailure(err)
	}
	if err == context.DeadlineExceeded && waitCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil {
		c.publishFailure(ua.StatusBadTimeout)
		return res, errPublishStalled
	}
	return res, err
}

func (c *Client) markPublishStalled(session *Session, generation uint64) bool {
	c.publishMu.Lock()
	defer c.publishMu.Unlock()
	if c.publishGeneration != generation || session == nil || c.Session() != session {
		return false
	}
	c.stalledSession.Store(session)
	if c.Session() != session {
		c.stalledSession.CompareAndSwap(session, nil)
		return false
	}
	c.reportPublishError(errPublishStalled)
	return true
}

func (c *Client) reportPublishError(err error) {
	select {
	case c.sechanErr <- err:
	default:
	}
}

// handlePublishResult handles the response while the publish request context is active.
func (c *Client) handlePublishResult(ctx, monitorCtx context.Context, res *ua.PublishResponse, err error) error {
	dlog := debug.NewPrefixLogger("publish: ")
	if err != ua.StatusBadTimeout && err != ua.StatusBadTooManyPublishRequests {
		c.resetPublishFailures()
	}
	switch {
	case err == io.EOF:
		dlog.Printf("eof: pausing publish loop")
		return err

	case err == ua.StatusBadSessionNotActivated:
		dlog.Printf("error: session not active. pausing publish loop")
		return err

	case err == ua.StatusBadSessionIDInvalid:
		dlog.Printf("error: session not valid. pausing publish loop")
		return err

	case err == ua.StatusBadServerNotConnected:
		dlog.Printf("error: no connection. pausing publish loop")
		return err

	case err == ua.StatusBadSequenceNumberUnknown:
		// todo(fs): this should only happen per in the status codes
		// todo(fs): lets log this here to see
		dlog.Printf("error: this should only happen when ACK'ing results: %s", err)

	case err == ua.StatusBadTimeout || err == ua.StatusBadTooManyPublishRequests:
		return nil

	case err == ua.StatusBadNoSubscription:
		// All subscriptions have been deleted, but the publishing loop is still running
		// We should pause publishing until a subscription has been created
		dlog.Printf("error: no subscriptions but the publishing loop is still running: %s", err)
		if len(c.SubscriptionIDs()) > 0 {
			c.reportPublishError(ua.StatusBadSubscriptionIDInvalid)
		}
		return err

	case err != nil && res != nil:
		// irrecoverable error
		// todo(fs): do we need to stop and forget the subscription?
		if res.SubscriptionID == 0 {
			c.notifyAllSubscriptionsOfError(monitorCtx, err)
		} else {
			c.notifySubscriptionOfError(monitorCtx, res.SubscriptionID, err)
		}
		dlog.Printf("error: %s", err)
		return err

	case err != nil:
		dlog.Printf("error: unexpected error. Do we need to stop the publish loop?: %s", err)
		return err

	default:
		err := c.handlePublishResponse(ctx, res, c.republishMessage)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if isRepublishConnectionError(err) {
			c.reportPublishError(err)
			return err
		}
		// If Republish timed out, the undelivered sequence remains pending.
		// The next successful Publish response can supply its availability again.
	}
	return nil
}

func (c *Client) handleAcks(sent []*ua.SubscriptionAcknowledgement, results []ua.StatusCode) {
	if len(sent) == 0 {
		return
	}
	c.subMux.Lock()
	defer c.subMux.Unlock()
	confirmed := make(map[*ua.SubscriptionAcknowledgement]struct{}, len(sent))
	for index, ack := range sent {
		if len(results) == 0 {
			confirmed[ack] = struct{}{}
			continue
		}
		if index >= len(results) {
			break
		}
		switch results[index] {
		case ua.StatusOK, ua.StatusGoodRetransmissionQueueNotSupported, ua.StatusBadSubscriptionIDInvalid, ua.StatusBadSequenceNumberUnknown:
			confirmed[ack] = struct{}{}
		}
	}
	pending := c.pendingAcks[:0]
	for _, ack := range c.pendingAcks {
		if _, done := confirmed[ack]; !done {
			pending = append(pending, ack)
		}
	}
	c.pendingAcks = pending
}

func (c *Client) sendPublishRequest(ctx context.Context) (*ua.PublishResponse, error) {
	dlog := debug.NewPrefixLogger("publish: ")

	c.subMux.RLock()
	req := &ua.PublishRequest{
		SubscriptionAcknowledgements: slices.Clone(c.pendingAcks),
	}
	if req.SubscriptionAcknowledgements == nil {
		req.SubscriptionAcknowledgements = []*ua.SubscriptionAcknowledgement{}
	}
	c.subMux.RUnlock()

	dlog.Printf("PublishRequest: %s", debug.ToJSON(req))
	var res *ua.PublishResponse
	err := c.sendWithTimeout(ctx, req, c.publishTimeout(), func(v interface{}) error {
		return safeAssign(v, &res)
	})
	stats.RecordError(err)
	if err == nil && res != nil && ctx.Err() == nil {
		c.handleAcks(req.SubscriptionAcknowledgements, res.Results)
	}
	dlog.Printf("PublishResponse: %s", debug.ToJSON(res))
	return res, err
}
