// Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package amqp10

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	rabbitmqamqp "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
	pb "github.com/sassoftware/arke/api"
	"github.com/sassoftware/arke/i18n"
	"github.com/sassoftware/arke/internal/provider"
	"github.com/sassoftware/arke/internal/provider/connectors/amqp"
	"github.com/sassoftware/arke/internal/provider/connectors/rabbitmq/stream"
	"github.com/sassoftware/arke/internal/util"
)

const (
	providerName string = "rabbitmq-amqp10"
)

var errConnectionUnavailable = errors.New("broker connection is not available")

var supportedSourceOptions = map[string]bool{
	"MessageTTL":        true,
	"DeadLetterAddress": true,
	"DeadLetterSubject": true,
	"Expires":           true,
	"Offset":            true,
	"ConsumerGroup":     true,
}

func init() {
	provider.Register(providerName, NewRabbitMQAMQP10Provider)
}

type rabbitMQAMQP10Provider struct {
	connections *util.ConcurrentMap
}

func NewRabbitMQAMQP10Provider() provider.Provider {
	prov := &rabbitMQAMQP10Provider{
		connections: util.NewConcurrentMap(),
	}

	return prov
}

func (prov *rabbitMQAMQP10Provider) getBrokerDetails(ctx context.Context) (*BrokerDetails, error) {
	clientIdentifier, err := util.GetClientIdentifier(ctx)
	if err != nil {
		util.Logger.Warn(i18n.NoClientUUIDError, err.Error())
		return nil, err
	}
	if bd := prov.getBrokerDetailsByIdentifier(clientIdentifier); bd != nil {
		return bd, nil
	}

	return nil, fmt.Errorf("broker details not found for client identifier: %s", clientIdentifier)
}

func (prov *rabbitMQAMQP10Provider) getBrokerDetailsByIdentifier(clientIdentifier string) *BrokerDetails {
	if bd, ok := prov.connections.Get(clientIdentifier); ok {
		brokerDetails, ok := bd.(*BrokerDetails)
		if ok {
			return brokerDetails
		}
	}
	return nil
}

func (prov *rabbitMQAMQP10Provider) Connect(ctx context.Context, cf *pb.ConnectionConfiguration, tlsSkipVerify bool) *pb.Error {
	clientIdentifier, err := util.GetClientIdentifier(ctx)
	if err != nil {
		util.Logger.Warn(i18n.NoClientUUIDError, err.Error())
		return &pb.Error{Message: err.Error()}
	}
	if cf == nil {
		return &pb.Error{Message: "connection configuration is required"}
	}

	if cf.GetCredentials() == nil {
		return &pb.Error{Message: "missing broker credentials"}
	}

	util.Logger.Info(i18n.ClientConnect, clientIdentifier, cf.GetHost())

	// Check if we already have an active connection for this client
	bd := prov.getBrokerDetailsByIdentifier(clientIdentifier)
	if bd != nil {
		if existing := bd.connection(); existing != nil && !existing.IsClosed() {
			util.Logger.Debugf("client already connected: %s", clientIdentifier)
			return nil
		}
	}

	var tlsConfig *tls.Config
	if cf.GetTls() {
		tlsConfig = &tls.Config{
			InsecureSkipVerify: tlsSkipVerify, //nolint:gosec
		}
		caBundlePath := os.Getenv(provider.TrustedCerts)
		if caBundlePath != "" {
			caBundle, err := os.ReadFile(filepath.FromSlash(filepath.Clean("/" + strings.Trim(caBundlePath, "/")))) // #gosec G703
			if err == nil {
				tlsConfig.RootCAs = x509.NewCertPool()
				if !tlsConfig.RootCAs.AppendCertsFromPEM(caBundle) {
					return &pb.Error{Message: i18n.T(i18n.TLSCABundleError, caBundlePath)}
				}
			}
		}
	}
	// The RPC context is cancelled when Connect returns, but the connection outlives it.
	connCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	connected := false
	defer func() {
		if !connected {
			cancel()
		}
	}()

	env, err := newRabbitMQAMQP10EnvironmentFunc(connCtx, cf, tlsConfig, prov)
	if err != nil {
		return &pb.Error{Message: err.Error()}
	}

	conn, err := env.NewConnection(connCtx)
	if err != nil {
		return &pb.Error{Message: err.Error()}
	}

	util.Logger.Debugf("New connection established for client %s", clientIdentifier)

	// Anything that fails from here on must close the connection, or it leaks.
	closeOnError := func(err error) *pb.Error {
		if closeErr := conn.Close(connCtx); closeErr != nil {
			util.Logger.Debugf("failed to close connection for client %s after connect error: %v", clientIdentifier, closeErr)
		}
		return &pb.Error{Message: err.Error()}
	}

	connCh := make(chan *rabbitmqamqp.StateChanged, 5)
	if err := conn.WatchConnection(connCh); err != nil {
		return closeOnError(err)
	}
	initialState, err := initialProviderState(conn)
	if err != nil {
		return closeOnError(err)
	}
	endpoint := amqp.GetMgmtEndpoint(cf)
	username, password := amqp.GetUsernamePassword(cf)
	mgmtClient, err := amqp.NewManagementClient(connCtx, endpoint, username, password, tlsConfig)
	if err != nil {
		return closeOnError(err)
	}

	bd = &BrokerDetails{
		ctx:        connCtx,
		cancel:     cancel,
		provider:   prov,
		mgmtClient: mgmtClient,
		Env:        env,
		Connection: conn,
		CommonBrokerDetails: amqp.CommonBrokerDetails{
			ClientIdentifier: clientIdentifier,
			ActiveMessages:   util.NewConcurrentMap(),
			ConnectionConfig: cf,
			LastPubSubEvent:  time.Now(),
		},
		tlsConfig:               tlsConfig,
		tlsSkipVerify:           tlsSkipVerify,
		shutdownChan:            make(chan struct{}),
		stateChannel:            connCh,
		consumerSessionManagers: util.NewConcurrentMap(),
	}
	bd.setConnectionState(initialState)
	go bd.watchConnection()
	util.Logger.Debugf("adding client %s", clientIdentifier)
	prov.connections.Add(clientIdentifier, bd)
	connected = true
	return nil
}

// initialProviderState reports the state of a just-created connection. A
// connection that is already closed must not be registered as usable.
func initialProviderState(conn rabbitMQAMQP10ConnectionShim) (uint32, error) {
	switch state := conn.State(); state {
	case provider.CONNECTED, provider.CONNECTING:
		return uint32(state), nil
	default:
		return 0, errors.New("broker connection is not open")
	}
}

func (prov *rabbitMQAMQP10Provider) ClientExists(clientIdentifier string) bool {
	value, ok := prov.connections.Get(clientIdentifier)
	util.Logger.Debugf("checking if client %s exists: ok=%v", clientIdentifier, ok)
	if !ok {
		return false
	}

	bd, ok := value.(*BrokerDetails)
	if !ok {
		util.Logger.Debugf("client %s exists but value is not of type *BrokerDetails", clientIdentifier)
		return false
	}

	switch bd.State.Load() {
	case provider.CONNECTED, provider.CONNECTING:
		return true
	default:
		util.Logger.Debugf("client %s exists but is in state %v", clientIdentifier, bd.State.Load())
		return false
	}
}

func (prov *rabbitMQAMQP10Provider) Publish(context.Context, <-chan *pb.Message, chan<- *pb.Error) *pb.Error {
	return nil
}

func (prov *rabbitMQAMQP10Provider) PublishOne(context.Context, *pb.Message) *pb.Error {
	return nil
}

func (prov *rabbitMQAMQP10Provider) Subscribe(ctx context.Context, source *pb.Source, mc chan<- *pb.Message) *pb.Error {
	if source.GetAddress().GetName() == "" {
		return &pb.Error{Message: "address name not defined"}
	}

	bd, err := prov.getBrokerDetails(ctx)
	if err != nil {
		return &pb.Error{Message: err.Error()}
	}
	bd.UpdateLastPubSubEvent()
	if source.GetType() == pb.Source_STREAM {
		return prov.streamSubscribe(ctx, bd, source, mc)
	}
	if err := prov.declareExchange(source.GetAddress(), bd); err != nil {
		return &pb.Error{Message: err.Error()}
	}
	if err := prov.declareQueue(source, bd); err != nil {
		return &pb.Error{Message: err.Error()}
	}
	if err := prov.declareBindings(source, bd); err != nil {
		return &pb.Error{Message: err.Error()}
	}
	if source.GetDeclareOnly() {
		return nil
	}

	err = bd.subscribe(ctx, source, mc)
	if err != nil {
		return &pb.Error{Message: err.Error()}
	}
	return nil
}

func (prov *rabbitMQAMQP10Provider) Ack(ctx context.Context, msgid string) *pb.Error {
	bd, err := prov.getBrokerDetails(ctx)
	if err != nil {
		return &pb.Error{Message: err.Error()}
	}

	value, ok := bd.ActiveMessages.Get(msgid)
	if !ok {
		return &pb.Error{Message: fmt.Sprintf("No message with uuid %s", msgid)}
	}
	switch delivery := value.(type) {
	case activeDelivery:
		if delivery.delivery == nil {
			return &pb.Error{Message: fmt.Sprintf("Invalid active delivery for message uuid %s", msgid)}
		}
		if err := delivery.delivery.Accept(ctx); err != nil {
			util.Logger.Warn(i18n.ClientAckError, err.Error(), bd.ClientIdentifier)
			deleteTrackedActiveDelivery(bd, msgid, delivery)
			return &pb.Error{Message: fmt.Sprintf("Ack failed for message uuid %s: %v", msgid, err)}
		}
		deleteTrackedActiveDelivery(bd, msgid, delivery)
	case stream.ActiveMessage:
		if delivery.Ack == nil {
			return &pb.Error{Message: fmt.Sprintf("Invalid active delivery for message uuid %s", msgid)}
		}
		delivery.Ack()
	default:
		return &pb.Error{Message: fmt.Sprintf("Invalid active delivery for message uuid %s", msgid)}
	}
	return nil
}

func (prov *rabbitMQAMQP10Provider) Nack(ctx context.Context, msgid string) *pb.Error {
	bd, err := prov.getBrokerDetails(ctx)
	if err != nil {
		return &pb.Error{Message: err.Error()}
	}

	value, ok := bd.ActiveMessages.Get(msgid)
	if !ok {
		util.Logger.Debug(i18n.NackNoMessage, bd.ClientIdentifier, msgid)
		return &pb.Error{Message: fmt.Sprintf("No message with uuid %s", msgid)}
	}

	switch delivery := value.(type) {
	case stream.ActiveMessage:
		if delivery.Nack == nil {
			return &pb.Error{Message: fmt.Sprintf("Active stream message for uuid %s has no Nack callback", msgid)}
		}
		// Stream Nack releases the local delivery without committing its offset.
		delivery.Nack()
	case activeDelivery:
		if delivery.delivery == nil {
			deleteTrackedActiveDelivery(bd, msgid, delivery)
			return &pb.Error{Message: fmt.Sprintf("Active delivery for message uuid %s has no delivery context", msgid)}
		}

		// Return the failed delivery to the broker for redelivery.
		err := delivery.delivery.RequeueWithAnnotationsAndDeliveryFailed(ctx, nil, true)
		if errors.Is(err, errSettlementInProgress) {
			return &pb.Error{Message: fmt.Sprintf("Settlement already in progress for message uuid %s", msgid)}
		}
		deleteTrackedActiveDelivery(bd, msgid, delivery)
		if err != nil {
			util.Logger.Warn(i18n.ClientNackError, err.Error(), bd.ClientIdentifier)
			return &pb.Error{Message: fmt.Sprintf("Nack failed for message uuid %s: %v", msgid, err)}
		}
	default:
		return &pb.Error{Message: fmt.Sprintf("Invalid active delivery entry for message uuid %s", msgid)}
	}

	util.Logger.Debug(i18n.NackMessage, bd.ClientIdentifier, msgid)
	return nil
}

func (prov *rabbitMQAMQP10Provider) Retry(ctx context.Context, _ *pb.Source, msgid string, requeueDelay int32) *pb.Error {
	bd, err := prov.getBrokerDetails(ctx)
	if err != nil {
		return &pb.Error{Message: err.Error()}
	}

	value, ok := bd.ActiveMessages.Get(msgid)
	if !ok {
		util.Logger.Debug(i18n.RetryNoMessage, bd.ClientIdentifier, msgid)
		return &pb.Error{Message: fmt.Sprintf("No message with uuid %s", msgid)}
	}

	switch delivery := value.(type) {
	case stream.ActiveMessage:
		// Stream delayed Retry remains unsupported in this PR. The adapter only
		// exposes offset storage and local Ack/Nack callbacks; retry needs an
		// agreed policy for replaying later in-flight offsets.
		return &pb.Error{Message: fmt.Sprintf("Delayed retry is not supported for stream message uuid %s", msgid)}
	case activeDelivery:
		if delivery.delivery == nil {
			return &pb.Error{Message: fmt.Sprintf("Active delivery for message uuid %s has no delivery context", msgid)}
		}
		// RabbitMQ only applies the per-message delivery time when delayed retry
		// is enabled on the quorum queue (RabbitMQ 4.3+). Existing queues and
		// older brokers retain immediate requeue behavior.
		var retryErr error
		if delivery.delayedRetryEnabled {
			retryErr = delivery.delivery.DelayRetry(ctx, time.Duration(requeueDelay)*time.Second, true)
		} else {
			retryErr = errors.New("delayed retry is unavailable for this queue or broker version")
			util.Logger.Warn(fmt.Sprintf("Delayed retry unavailable for message %s; requeueing immediately", msgid))
		}
		if errors.Is(retryErr, errSettlementInProgress) {
			return &pb.Error{Message: fmt.Sprintf("Settlement already in progress for message uuid %s", msgid)}
		}
		if retryErr != nil {
			if delivery.delayedRetryEnabled {
				util.Logger.Debugf("Failed to schedule delayed retry for message [%s], requeueing instead: %v", msgid, retryErr)
			}
			requeueErr := delivery.delivery.RequeueWithAnnotationsAndDeliveryFailed(ctx, nil, true)
			if requeueErr != nil {
				if errors.Is(requeueErr, errSettlementInProgress) {
					return &pb.Error{Message: fmt.Sprintf("Settlement already in progress for message uuid %s", msgid)}
				}
				return &pb.Error{Message: fmt.Sprintf("Retry failed for message uuid %s: delayed retry: %v; requeue fallback: %v", msgid, retryErr, requeueErr)}
			}
			deleteTrackedActiveDelivery(bd, msgid, delivery)
			util.Logger.Debugf("Requeued message [%s] after delayed retry failed", msgid)
			return nil
		}

		deleteTrackedActiveDelivery(bd, msgid, delivery)
		util.Logger.Debug(i18n.RetryMessage, bd.ClientIdentifier, msgid, requeueDelay)
		return nil
	default:
		return &pb.Error{Message: fmt.Sprintf("Invalid active delivery entry for message uuid %s", msgid)}
	}
}

func (prov *rabbitMQAMQP10Provider) DeadLetter(context.Context, *pb.Source, string) *pb.Error {
	return nil
}

func (prov *rabbitMQAMQP10Provider) Disconnect(ctx context.Context) {
	bd, err := prov.getBrokerDetails(ctx)
	if err != nil {
		return
	}
	util.Logger.Info(i18n.ClientDisconnect, bd.ClientIdentifier)
	bd.disconnect()

	prov.connections.DeleteIfEqual(bd.ClientIdentifier, bd)
}

func (prov *rabbitMQAMQP10Provider) WaitForConnect(ctx context.Context) bool {
	bd, err := prov.getBrokerDetails(ctx)
	if err != nil {
		return false
	}
	clientIdentifier := bd.ClientIdentifier

	// to prevent unwanted disconnects for a client with a single stream
	// we need to increment the stream count if we are waiting for provider connect
	bd.IncrementStreamCount()
	defer bd.DecrementStreamCount()

	for start := time.Now(); time.Since(start) < provider.CONNECTTIMEOUT*time.Second; {
		select {
		case <-ctx.Done():
			return false
		default:
		}

		if bd.State.Load() == provider.CONNECTED {
			util.Logger.Info(i18n.ClientConnected, bd.ClientIdentifier)
			return true
		}
		bd, err = prov.getBrokerDetails(ctx)
		if err != nil {
			util.Logger.Info(i18n.ClientDetailsGone, clientIdentifier)
			return false
		}
		if bd.State.Load() == provider.CLOSED || bd.State.Load() == provider.DISCONNECTED {
			util.Logger.Info(i18n.ClientDisconnect, clientIdentifier)
			return false
		}

		provider.SleepRandomReconnect()
	}
	return false
}

func (prov *rabbitMQAMQP10Provider) Stats() *provider.Stats {
	return provider.CollectClientStats(prov.connections.GetList(), func(clientIdentifier string) *provider.ClientStats {
		bd := prov.getBrokerDetailsByIdentifier(clientIdentifier)
		if bd == nil {
			return nil
		}

		return provider.ClientStatsFromProvider(bd.ClientIdentifier, bd)
	})
}

func (bd *BrokerDetails) GetActiveMessagesCount() int {
	return bd.ActiveMessages.Length()
}

func (bd *BrokerDetails) GetActiveStreams() int {
	return int(bd.ActiveStreams.Load())
}

func (bd *BrokerDetails) GetMessagesProduced() int {
	return int(bd.produced.Load())
}

func (bd *BrokerDetails) GetMessagesConsumed() int {
	return int(bd.consumed.Load())
}

func (prov *rabbitMQAMQP10Provider) SourceStats(ctx context.Context, source *pb.Source) *pb.SourceStats {
	sourceStats := &pb.SourceStats{}
	if source.GetAddress().GetName() == "" {
		sourceStats.Error = &pb.Error{Message: "address name not defined"}
		return sourceStats
	}

	bd, err := prov.getBrokerDetails(ctx)
	if err != nil {
		sourceStats.Error = &pb.Error{Message: err.Error()}
		return sourceStats
	}
	return bd.getStreamOrQueueStats(source)
}

// SupportedSourceOptions returns the source options supported by AMQP 1.0.
func (prov *rabbitMQAMQP10Provider) SupportedSourceOptions() map[string]bool {
	return supportedSourceOptions
}

func addressToExchangeSpecification(address *pb.Address) (rabbitmqamqp.IExchangeSpecification, error) {
	switch address.GetType() {
	case pb.Address_TOPIC:
		return &rabbitmqamqp.TopicExchangeSpecification{Name: address.GetName(), IsAutoDelete: address.GetAutoDelete(), Arguments: nil}, nil
	case pb.Address_FILTER:
		return &rabbitmqamqp.HeadersExchangeSpecification{Name: address.GetName(), IsAutoDelete: address.GetAutoDelete(), Arguments: nil}, nil
	case pb.Address_QUEUE:
		return &rabbitmqamqp.DirectExchangeSpecification{Name: address.GetName(), IsAutoDelete: address.GetAutoDelete(), Arguments: nil}, nil
	case pb.Address_STREAM:
		return &rabbitmqamqp.CustomExchangeSpecification{Name: address.GetName(), IsAutoDelete: address.GetAutoDelete(), ExchangeTypeName: "stream", Arguments: nil}, nil
	default:
		return nil, fmt.Errorf("%s is not a valid address type", address.GetType())
	}
}

func (prov *rabbitMQAMQP10Provider) declareExchange(address *pb.Address, bd *BrokerDetails) error {
	name := address.GetName()
	if strings.Contains(name, "amq.") || bd.exchangeExists(name) {
		return nil
	}

	specification, err := addressToExchangeSpecification(address)
	if err != nil {
		return err
	}
	conn := bd.connection()
	if conn == nil {
		return errConnectionUnavailable
	}
	_, err = conn.DeclareExchange(bd.ctx, specification)
	if err != nil {
		if errors.Is(err, rabbitmqamqp.ErrPreconditionFailed) {
			bd.EntityTracker().AddExchange(name)
			return nil
		}
		if bd.exchangeExists(name) {
			return nil
		}
		return err
	}

	bd.EntityTracker().AddExchange(name)
	return nil
}

func queueSpecification(source *pb.Source, enableDelayedRetry bool) (rabbitmqamqp.IQueueSpecification, error) {
	if source.GetType() == pb.Source_STREAM {
		return nil, errors.New("stream sources are not supported for queue declaration")
	}
	if source.GetType() != pb.Source_QUEUE && source.GetType() != pb.Source_TEMPORARY {
		return nil, fmt.Errorf("source type %s is not supported for queue declaration", source.GetType())
	}

	name := amqp.SourceName(source)
	isQuorum := amqp.IsQuorum(source)
	var messageTTL, expires int64
	var hasExpires bool
	var deadLetterExchange, deadLetterRoutingKey string
	for option, value := range source.GetOptions() {
		switch option {
		case "MessageTTL":
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return nil, errors.New("value for MessageTTL option must be a quoted integer")
			}
			messageTTL = parsed
		case "Expires":
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return nil, errors.New("value for Expires option must be a quoted integer")
			}
			expires = parsed
			hasExpires = true
		case "DeadLetterAddress":
			deadLetterExchange = value
		case "DeadLetterSubject":
			deadLetterRoutingKey = value
		default:
			return nil, fmt.Errorf("%s is an unsupported source option", option)
		}
	}

	if (source.GetAutoDelete() || source.GetExclusive()) && !hasExpires {
		expires = (5 * time.Minute).Milliseconds()
	}

	// Match AMQP 0.9.1 by expressing auto-delete/exclusive behavior through expiry.
	// DLX exchanges and bindings are configured separately.
	if isQuorum {
		specification := &rabbitmqamqp.QuorumQueueSpecification{
			Name:                 name,
			AutoExpire:           expires,
			MessageTTL:           messageTTL,
			SingleActiveConsumer: source.GetSingleActiveConsumer(),
			DeadLetterExchange:   deadLetterExchange,
			DeadLetterRoutingKey: deadLetterRoutingKey,
		}
		if enableDelayedRetry {
			specification.DelayedRetryType = rabbitmqamqp.QuorumQueueDelayedRetryFailed
		}
		return specification, nil
	}
	return &rabbitmqamqp.ClassicQueueSpecification{
		Name:                 name,
		AutoExpire:           expires,
		MessageTTL:           messageTTL,
		SingleActiveConsumer: source.GetSingleActiveConsumer(),
		DeadLetterExchange:   deadLetterExchange,
		DeadLetterRoutingKey: deadLetterRoutingKey,
	}, nil
}

func (prov *rabbitMQAMQP10Provider) declareQueue(source *pb.Source, bd *BrokerDetails) error {
	name := amqp.SourceName(source)
	conn := bd.connection()
	if conn == nil {
		return errConnectionUnavailable
	}
	delayedRetryEnabled := amqp.IsQuorum(source) && supportsQuorumDelayedRetry(conn.Properties())
	specification, err := queueSpecification(source, delayedRetryEnabled)
	if err != nil {
		return err
	}
	_, declarationErr := conn.DeclareQueue(bd.ctx, specification)
	if declarationErr != nil && !errors.Is(declarationErr, rabbitmqamqp.ErrPreconditionFailed) {
		util.Logger.Warn(i18n.ClientQueueDeclareError, declarationErr.Error(), bd.ClientIdentifier)
		return declarationErr
	}
	if declarationErr != nil && delayedRetryEnabled {
		util.Logger.Warn(fmt.Sprintf("Queue %s rejected the delayed-retry settings; retries will requeue immediately", name))
		delayedRetryEnabled = false
	}
	bd.setDelayedRetryEnabled(name, delayedRetryEnabled)
	bd.EntityTracker().AddQueue(name)
	return nil
}

func supportsQuorumDelayedRetry(properties map[string]any) bool {
	product, productOK := properties["product"].(string)
	version, versionOK := properties["version"].(string)
	if !productOK || !strings.EqualFold(product, "RabbitMQ") || !versionOK {
		return false
	}

	versionParts := strings.SplitN(strings.TrimPrefix(version, "v"), ".", 3)
	if len(versionParts) < 2 {
		return false
	}
	major, majorErr := strconv.Atoi(versionParts[0])
	minor, minorErr := strconv.Atoi(versionParts[1])
	if majorErr != nil || minorErr != nil {
		return false
	}
	return major > 4 || (major == 4 && minor >= 3)
}

func (prov *rabbitMQAMQP10Provider) declareBindings(source *pb.Source, bd *BrokerDetails) error {
	address := source.GetAddress()
	if source.GetType() == pb.Source_STREAM && address.GetType() == pb.Address_STREAM {
		return nil
	}

	if err := prov.declareParentAddressBindings(address, bd); err != nil {
		return err
	}
	return prov.bindAddressSubjects(source, address, bd)
}

func (prov *rabbitMQAMQP10Provider) bindAddressSubjects(source *pb.Source, address *pb.Address, bd *BrokerDetails) error {
	matchHeadersList := bindingArguments(source, address)
	subjects := append([]string(nil), address.GetSubjects()...)
	if len(subjects) == 0 && len(matchHeadersList) > 0 {
		subjects = append(subjects, "")
	}

	for _, subject := range subjects {
		if len(matchHeadersList) == 0 {
			prov.bindQueueOrStream(source, address, subject, nil, bd)
			continue
		}
		for _, matchHeaders := range matchHeadersList {
			prov.bindQueueOrStream(source, address, subject, matchHeaders, bd)
		}
	}
	prov.cleanupQueueBindings(source, address, subjects, bd)
	return nil
}

func (prov *rabbitMQAMQP10Provider) cleanupQueueBindings(source *pb.Source, address *pb.Address, subjects []string, bd *BrokerDetails) {
	vhost := amqp.GetVhost(bd.ConnectionConfig)
	queueName := amqp.SourceName(source)
	if bd.mgmtClient == nil {
		util.Logger.Debugf("Error listing bindings for %s: management client is unavailable", queueName)
		return
	}
	bindingPath := fmt.Sprintf("/api/bindings/%s/e/%s/q/%s",
		url.PathEscape(vhost), url.PathEscape(address.GetName()), url.PathEscape(queueName))

	body, statusCode, err := bd.mgmtClient.Request(bd.ctx, http.MethodGet, bindingPath)
	if err != nil {
		util.Logger.Debugf("Error listing bindings for %s: %s", queueName, err.Error())
		return
	}
	if statusCode != http.StatusOK {
		util.Logger.Debugf("Error listing bindings for %s: management request returned %d", queueName, statusCode)
		return
	}

	var bindings []struct {
		RoutingKey    string `json:"routing_key"`
		PropertiesKey string `json:"properties_key"`
	}
	if err := json.Unmarshal(body, &bindings); err != nil {
		util.Logger.Debugf("Error decoding bindings for %s: %s", queueName, err.Error())
		return
	}

	for _, binding := range bindings {
		if amqp.IsBindingExpected(binding.RoutingKey, subjects) {
			continue
		}

		deletePath := bindingPath + "/" + url.PathEscape(binding.PropertiesKey)
		_, statusCode, err := bd.mgmtClient.Request(bd.ctx, http.MethodDelete, deletePath)
		if err != nil {
			util.Logger.Debugf("Error deleting binding %s from %s: %s", binding.PropertiesKey, queueName, err.Error())
			continue
		}
		if statusCode != http.StatusNoContent {
			util.Logger.Debugf("Error deleting binding %s from %s: management request returned %d", binding.PropertiesKey, queueName, statusCode)
		}
	}
}

func bindingArguments(source *pb.Source, address *pb.Address) []map[string]any {
	if address.GetType() != pb.Address_FILTER {
		return nil
	}

	matchHeadersList := make([]map[string]any, 0, len(source.GetFilters()))
	for _, filter := range source.GetFilters() {
		matchHeaders := make(map[string]any)
		for _, match := range filter.GetMatches() {
			matchHeaders[match.GetName()] = match.GetValue()
		}
		if len(matchHeaders) > 0 {
			matchHeaders[amqp.BindingMatchHeader] = "all"
			if filter.GetType() == pb.Filter_ANY {
				matchHeaders[amqp.BindingMatchHeader] = "any"
			}
		}
		matchHeadersList = append(matchHeadersList, matchHeaders)
	}
	return matchHeadersList
}

func (prov *rabbitMQAMQP10Provider) bindQueueOrStream(source *pb.Source, address *pb.Address, subject string, arguments map[string]any, bd *BrokerDetails) {
	conn := bd.connection()
	if conn == nil {
		util.Logger.Warn(i18n.ClientQueueBindError, errConnectionUnavailable.Error(), bd.ClientIdentifier)
		return
	}
	_, err := conn.DeclareBind(bd.ctx, &rabbitmqamqp.ExchangeToQueueBindingSpecification{
		SourceExchange:   address.GetName(),
		DestinationQueue: amqp.SourceName(source),
		BindingKey:       subject,
		Arguments:        arguments,
	})
	if err != nil {
		// Queue binding failures are intentionally non-fatal, matching AMQP 0.9.1.
		util.Logger.Warn(i18n.ClientQueueBindError, err.Error(), bd.ClientIdentifier)
	}
}

func (prov *rabbitMQAMQP10Provider) declareParentAddressBindings(address *pb.Address, bd *BrokerDetails) error {
	parent := address.GetParentAddress()
	if parent == nil {
		return nil
	}
	if err := prov.declareParentAddressBindings(parent, bd); err != nil {
		return err
	}
	if err := prov.declareExchange(parent, bd); err != nil {
		return err
	}
	if err := prov.declareExchange(address, bd); err != nil {
		return err
	}
	for _, subject := range address.GetSubjects() {
		conn := bd.connection()
		if conn == nil {
			return errConnectionUnavailable
		}
		_, err := conn.DeclareBind(bd.ctx, &rabbitmqamqp.ExchangeToExchangeBindingSpecification{
			SourceExchange:      parent.GetName(),
			DestinationExchange: address.GetName(),
			BindingKey:          subject,
		})
		if err != nil {
			return err
		}
	}
	return nil
}
